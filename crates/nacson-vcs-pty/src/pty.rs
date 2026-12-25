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

    pub async fn notified(&self) {
        self.shared.notify.notified().await;
    }

    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    pub fn close(&self) {
        // Always reap child even if the reader thread already marked closed on EOF.
        self.shared.closed.store(true, Ordering::Release);
        {
            let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            writer.take();
        }
        {
            let mut child = self.child.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(mut proc) = child.take() {
                let _ = proc.kill();
                let _ = proc.wait();
            }
        }
        {
            let mut master = self.master.lock().unwrap_or_else(|e| e.into_inner());
            master.take();
        }
        {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
        }
        self.shared.notify.notify_waiters();
        let _ = self
            .reader_thread
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

impl Drop for PtySessionHandle {
    fn drop(&mut self) {
        self.close();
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

        let child = pair
            .slave
            .spawn_command(cmd)
            .map_err(|err| PtyError::Spawn(err.to_string()))?;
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
            child: Mutex::new(Some(child)),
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
}
