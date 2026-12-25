use std::collections::VecDeque;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use nacson_proto::PTY_RING_BUFFER_BYTES;
use portable_pty::{Child, CommandBuilder, MasterPty, PtySize, native_pty_system};
use thiserror::Error;
use tokio::sync::Notify;

const READER_CHUNK_BYTES: usize = 8 * 1024;

#[derive(Debug, Error)]
pub enum PtyError {
    #[error("failed to spawn PTY: {0}")]
    Spawn(String),
    #[error("failed to write to PTY: {0}")]
    Write(String),
    #[error("failed to resize PTY: {0}")]
    Resize(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("PTY session is closed")]
    Closed,
}

pub struct PtyRingBuffer {
    capacity: usize,
    buf: VecDeque<u8>,
}

impl PtyRingBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            buf: VecDeque::with_capacity(capacity.min(READER_CHUNK_BYTES)),
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        if self.capacity == 0 || chunk.is_empty() {
            return;
        }
        if chunk.len() >= self.capacity {
            self.buf.clear();
            self.buf.extend(&chunk[chunk.len() - self.capacity..]);
            return;
        }
        let overflow = (self.buf.len() + chunk.len()).saturating_sub(self.capacity);
        if overflow > 0 {
            self.buf.drain(..overflow);
        }
        self.buf.extend(chunk);
    }

    pub fn snapshot(&self) -> Vec<u8> {
        self.buf.iter().copied().collect()
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

struct PtyBufferState {
    ring: PtyRingBuffer,
    pending: PtyRingBuffer,
    closed: bool,
}

struct PtyShared {
    state: Mutex<PtyBufferState>,
    credits: AtomicU32,
    closed: AtomicBool,
    notify: Notify,
}

pub struct PtySessionHandle {
    shared: Arc<PtyShared>,
    master: Mutex<Option<Box<dyn MasterPty + Send>>>,
    writer: Mutex<Option<Box<dyn Write + Send>>>,
    child: Mutex<Option<Box<dyn Child + Send + Sync>>>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
}

impl PtySessionHandle {
    pub fn write_input(&self, data: &[u8]) -> Result<(), PtyError> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(PtyError::Closed);
        }
        let mut guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let writer = guard.as_mut().ok_or(PtyError::Closed)?;
        writer
            .write_all(data)
            .map_err(|err| PtyError::Write(err.to_string()))?;
        writer
            .flush()
            .map_err(|err| PtyError::Write(err.to_string()))
    }

    pub fn resize(&self, cols: u16, rows: u16) -> Result<(), PtyError> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(PtyError::Closed);
        }
        let guard = self.master.lock().unwrap_or_else(|e| e.into_inner());
        let master = guard.as_ref().ok_or(PtyError::Closed)?;
        master
            .resize(PtySize {
                rows: rows.max(1),
                cols: cols.max(1),
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|err| PtyError::Resize(err.to_string()))
    }

    pub fn grant_credits(&self, bytes: u32) {
        let _ = self
            .shared
            .credits
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_add(bytes))
            });
        self.shared.notify.notify_waiters();
    }

    pub fn available_credits(&self) -> u32 {
        self.shared.credits.load(Ordering::Acquire)
    }

    pub fn read_paced_chunk(&self) -> Option<Vec<u8>> {
        if self.shared.credits.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let pending_len = state.pending.len();
        if pending_len == 0 {
            return None;
        }
        let mut taken = 0usize;
        let _ = self
            .shared
            .credits
            .try_update(Ordering::AcqRel, Ordering::Acquire, |avail| {
                let n = (avail as usize).min(pending_len);
                taken = n;
                Some(avail - n as u32)
            });
        if taken == 0 {
            return None;
        }
        Some(state.pending.buf.drain(..taken).collect())
    }

    pub fn ring_snapshot(&self) -> Vec<u8> {
        let state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.ring.snapshot()
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.shared.notify.notified()
    }

    pub async fn next_paced_chunk(&self) -> Option<Vec<u8>> {
        loop {
            let mut notified = std::pin::pin!(self.notified());
            // Register before inspecting state so notify_waiters() between check and await is never lost.
            notified.as_mut().enable();
            if let Some(chunk) = self.read_paced_chunk() {
                return Some(chunk);
            }
            if self.is_closed() {
                return self.read_paced_chunk();
            }
            notified.await;
        }
    }

    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    pub fn close(&self) {
        self.shared.closed.store(true, Ordering::Release);
        {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
        }
        self.shared.notify.notify_waiters();
        {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(proc) = child.take() {
                reap_child_process(proc);
            }
        }
        {
            let mut master = self.master.lock().unwrap_or_else(|e| e.into_inner());
            master.take();
        }
        {
            let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            writer.take();
        }
        let _ = self
            .reader_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

fn reap_child_process(mut proc: Box<dyn Child + Send + Sync>) {
    let _ = proc.kill();
    let _ = proc.wait();
}

impl Drop for PtySessionHandle {
    fn drop(&mut self) {
        self.close();
    }
}

struct ChildReapGuard(Option<Box<dyn Child + Send + Sync>>);

impl ChildReapGuard {
    fn new(child: Box<dyn Child + Send + Sync>) -> Self {
        Self(Some(child))
    }

    fn take(&mut self) -> Box<dyn Child + Send + Sync> {
        self.0.take().expect("child already taken")
    }
}

impl Drop for ChildReapGuard {
    fn drop(&mut self) {
        if let Some(child) = self.0.take() {
            reap_child_process(child);
        }
    }
}

pub struct PtySupervisor;

impl PtySupervisor {
    pub fn spawn_shell(cwd: &Path, cols: u16, rows: u16) -> Result<PtySessionHandle, PtyError> {
        let pty_system = native_pty_system();
        let pair = pty_system
            .openpty(PtySize {
                rows: rows.max(1),
                cols: cols.max(1),
                pixel_width: 0,
                pixel_height: 0,
            })
            .map_err(|err| PtyError::Spawn(err.to_string()))?;

        let shell = std::env::var_os("SHELL")
            .filter(|s| !s.is_empty() && Path::new(s).exists())
            .unwrap_or_else(|| "/bin/sh".into());
        let mut cmd = CommandBuilder::new(shell);
        cmd.cwd(cwd);
        if std::env::var_os("TERM").is_none() {
            cmd.env("TERM", "xterm-256color");
        }

        let mut child_guard = ChildReapGuard::new(
            pair.slave
                .spawn_command(cmd)
                .map_err(|err| PtyError::Spawn(err.to_string()))?,
        );
        drop(pair.slave);

        let mut reader = pair
            .master
            .try_clone_reader()
            .map_err(|err| PtyError::Spawn(err.to_string()))?;
        let writer = pair
            .master
            .take_writer()
            .map_err(|err| PtyError::Spawn(err.to_string()))?;

        let shared = Arc::new(PtyShared {
            state: Mutex::new(PtyBufferState {
                ring: PtyRingBuffer::new(PTY_RING_BUFFER_BYTES),
                pending: PtyRingBuffer::new(PTY_RING_BUFFER_BYTES),
                closed: false,
            }),
            credits: AtomicU32::new(0),
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        });

        let reader_shared = Arc::clone(&shared);
        let reader_thread = std::thread::Builder::new()
            .name("nacson-pty-reader".into())
            .spawn(move || {
                let mut buf = [0u8; READER_CHUNK_BYTES];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            let mut state =
                                reader_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                            state.ring.push(&buf[..n]);
                            state.pending.push(&buf[..n]);
                            drop(state);
                            reader_shared.notify.notify_waiters();
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
                let mut state = reader_shared.state.lock().unwrap_or_else(|e| e.into_inner());
                state.closed = true;
                reader_shared.closed.store(true, Ordering::Release);
                drop(state);
                reader_shared.notify.notify_waiters();
            })
            .map_err(|err| PtyError::Spawn(err.to_string()))?;

        Ok(PtySessionHandle {
            shared,
            master: Mutex::new(Some(pair.master)),
            writer: Mutex::new(Some(writer)),
            child: Mutex::new(Some(child_guard.take())),
            reader_thread: Mutex::new(Some(reader_thread)),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;
    use tempfile::tempdir;

    #[test]
    fn pty_ring_buffer_never_exceeds_1_mib() {
        let mut ring = PtyRingBuffer::new(PTY_RING_BUFFER_BYTES);
        ring.push(&vec![b'a'; 700 * 1024]);
        ring.push(&vec![b'b'; 700 * 1024]);
        let snap = ring.snapshot();
        assert_eq!(snap.len(), PTY_RING_BUFFER_BYTES);
        assert_eq!(snap[0], b'a');
        assert_eq!(*snap.last().unwrap(), b'b');
    }

    #[test]
    fn pty_ring_buffer_keeps_tail_when_chunk_exceeds_capacity() {
        let mut ring = PtyRingBuffer::new(4);
        ring.push(b"abcdef");
        assert_eq!(ring.snapshot(), b"cdef");
        ring.push(b"xy");
        assert_eq!(ring.snapshot(), b"efxy");
    }

    #[test]
    fn pty_supervisor_paces_shell_output_by_credits_and_absorbs_when_paused() {
        let dir = tempdir().unwrap();
        let session = PtySupervisor::spawn_shell(dir.path(), 80, 24).unwrap();
        session.resize(100, 30).unwrap();

        session.write_input(b"printf 'NACSON_PTY_OK\\n'\n").unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while !String::from_utf8_lossy(&session.ring_snapshot()).contains("NACSON_PTY_OK") {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for shell output in ring"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        assert!(
            session.read_paced_chunk().is_none(),
            "zero credits must not emit live chunks"
        );

        session.grant_credits(8);
        let chunk = session.read_paced_chunk().expect("expected paced chunk");
        assert_eq!(chunk.len(), 8);
        assert!(session.read_paced_chunk().is_none());

        session.grant_credits(u32::MAX);
        session.grant_credits(16);
        assert_eq!(session.available_credits(), u32::MAX);

        let mut collected = chunk;
        while let Some(next) = session.read_paced_chunk() {
            collected.extend_from_slice(&next);
        }
        assert!(
            String::from_utf8_lossy(&collected).contains("NACSON_PTY_OK"),
            "drained paced chunks must contain sentinel"
        );

        session.write_input(b"exit\n").unwrap();
        session.close();
        assert!(session.is_closed());
    }

    #[derive(Debug)]
    struct MockChild {
        kills: Arc<std::sync::atomic::AtomicUsize>,
        waits: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl portable_pty::ChildKiller for MockChild {
        fn kill(&mut self) -> std::io::Result<()> {
            self.kills.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn clone_killer(&self) -> Box<dyn portable_pty::ChildKiller + Send + Sync> {
            Box::new(Self {
                kills: Arc::clone(&self.kills),
                waits: Arc::clone(&self.waits),
            })
        }
    }

    impl Child for MockChild {
        fn try_wait(&mut self) -> std::io::Result<Option<portable_pty::ExitStatus>> {
            Ok(Some(portable_pty::ExitStatus::with_exit_code(0)))
        }

        fn wait(&mut self) -> std::io::Result<portable_pty::ExitStatus> {
            self.waits.fetch_add(1, Ordering::Relaxed);
            Ok(portable_pty::ExitStatus::with_exit_code(0))
        }

        fn process_id(&self) -> Option<u32> {
            None
        }
    }

    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn test_handle() -> PtySessionHandle {
        let shared = Arc::new(PtyShared {
            state: Mutex::new(PtyBufferState {
                ring: PtyRingBuffer::new(PTY_RING_BUFFER_BYTES),
                pending: PtyRingBuffer::new(PTY_RING_BUFFER_BYTES),
                closed: false,
            }),
            credits: AtomicU32::new(0),
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        });
        let mock = MockChild {
            kills: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            waits: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        };
        PtySessionHandle {
            shared,
            master: Mutex::new(None),
            writer: Mutex::new(None),
            child: Mutex::new(Some(Box::new(mock))),
            reader_thread: Mutex::new(None),
        }
    }

    #[test]
    fn child_reap_guard_kills_and_reaps_only_when_not_taken() {
        let kills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let _guard = ChildReapGuard::new(Box::new(MockChild {
                kills: Arc::clone(&kills),
                waits: Arc::clone(&waits),
            }));
        }
        assert_eq!(kills.load(Ordering::Relaxed), 1);
        assert_eq!(waits.load(Ordering::Relaxed), 1);

        let taken_kills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let taken_waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let child = {
            let mut guard = ChildReapGuard::new(Box::new(MockChild {
                kills: Arc::clone(&taken_kills),
                waits: Arc::clone(&taken_waits),
            }));
            guard.take()
        };
        assert_eq!(taken_kills.load(Ordering::Relaxed), 0);
        assert_eq!(taken_waits.load(Ordering::Relaxed), 0);
        drop(child);
        assert_eq!(taken_kills.load(Ordering::Relaxed), 0);
        assert_eq!(taken_waits.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pty_notified_enable_prevents_lost_wakeup_and_next_paced_chunk_drains_on_close() {
        let session = test_handle();
        let waker_state = Arc::new(CountingWaker(std::sync::atomic::AtomicUsize::new(0)));
        let waker = std::task::Waker::from(Arc::clone(&waker_state));
        let mut cx = std::task::Context::from_waker(&waker);

        let mut notified = std::pin::pin!(session.notified());
        notified.as_mut().enable();
        assert!(session.read_paced_chunk().is_none());
        session.grant_credits(8);
        assert!(
            matches!(std::future::Future::poll(notified, &mut cx), std::task::Poll::Ready(())),
            "notify_waiters() after enable() must not lose wakeup"
        );

        let mut next = std::pin::pin!(session.next_paced_chunk());
        assert!(matches!(
            std::future::Future::poll(next.as_mut(), &mut cx),
            std::task::Poll::Pending
        ));
        {
            let mut state = session.shared.state.lock().unwrap();
            state.pending.push(b"hello");
        }
        session.shared.notify.notify_waiters();
        assert!(waker_state.0.load(Ordering::Relaxed) >= 1);
        assert_eq!(
            std::future::Future::poll(next.as_mut(), &mut cx),
            std::task::Poll::Ready(Some(b"hello".to_vec()))
        );

        session.grant_credits(8);
        {
            let mut state = session.shared.state.lock().unwrap();
            state.pending.push(b"eof!");
            state.closed = true;
            session.shared.closed.store(true, Ordering::Release);
        }
        let mut final_chunk = std::pin::pin!(session.next_paced_chunk());
        assert_eq!(
            std::future::Future::poll(final_chunk.as_mut(), &mut cx),
            std::task::Poll::Ready(Some(b"eof!".to_vec()))
        );
        let mut done = std::pin::pin!(session.next_paced_chunk());
        assert_eq!(
            std::future::Future::poll(done.as_mut(), &mut cx),
            std::task::Poll::Ready(None)
        );
    }

    #[test]
    fn close_reaps_child_without_waiting_for_blocked_writer_lock() {
        struct SignallingKillChild {
            kills: Arc<std::sync::atomic::AtomicUsize>,
            waits: Arc<std::sync::atomic::AtomicUsize>,
            release_writer: Arc<std::sync::atomic::AtomicBool>,
        }

        impl std::fmt::Debug for SignallingKillChild {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("SignallingKillChild").finish()
            }
        }

        impl portable_pty::ChildKiller for SignallingKillChild {
            fn kill(&mut self) -> std::io::Result<()> {
                self.kills.fetch_add(1, Ordering::Relaxed);
                self.release_writer.store(true, Ordering::Release);
                Ok(())
            }

            fn clone_killer(&self) -> Box<dyn portable_pty::ChildKiller + Send + Sync> {
                Box::new(Self {
                    kills: Arc::clone(&self.kills),
                    waits: Arc::clone(&self.waits),
                    release_writer: Arc::clone(&self.release_writer),
                })
            }
        }

        impl Child for SignallingKillChild {
            fn try_wait(&mut self) -> std::io::Result<Option<portable_pty::ExitStatus>> {
                Ok(Some(portable_pty::ExitStatus::with_exit_code(0)))
            }

            fn wait(&mut self) -> std::io::Result<portable_pty::ExitStatus> {
                self.waits.fetch_add(1, Ordering::Relaxed);
                Ok(portable_pty::ExitStatus::with_exit_code(0))
            }

            fn process_id(&self) -> Option<u32> {
                None
            }
        }

        let kills = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let release_writer = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let shared = Arc::new(PtyShared {
            state: Mutex::new(PtyBufferState {
                ring: PtyRingBuffer::new(PTY_RING_BUFFER_BYTES),
                pending: PtyRingBuffer::new(PTY_RING_BUFFER_BYTES),
                closed: false,
            }),
            credits: AtomicU32::new(0),
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        });
        let session = Arc::new(PtySessionHandle {
            shared,
            master: Mutex::new(None),
            writer: Mutex::new(Some(Box::new(std::io::sink()))),
            child: Mutex::new(Some(Box::new(SignallingKillChild {
                kills: Arc::clone(&kills),
                waits: Arc::clone(&waits),
                release_writer: Arc::clone(&release_writer),
            }))),
            reader_thread: Mutex::new(None),
        });

        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let writer_holder = Arc::clone(&session);
        let release_flag = Arc::clone(&release_writer);
        let holder_thread = std::thread::spawn(move || {
            let _guard = writer_holder.writer.lock().unwrap();
            locked_tx.send(()).unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            while !release_flag.load(Ordering::Acquire) && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        locked_rx.recv().unwrap();

        session.close();
        holder_thread.join().unwrap();

        assert!(session.is_closed());
        assert_eq!(kills.load(Ordering::Relaxed), 1);
        assert_eq!(waits.load(Ordering::Relaxed), 1);
        assert!(release_writer.load(Ordering::Acquire));
    }
}
