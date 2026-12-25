use std::net::SocketAddr;
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::ssh_config::{preserve_stderr_tail, validate_ssh_alias};
use crate::SshError;

pub const READINESS_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
pub const SSH_TUNNEL_READY_PROBE_TIMEOUT: Duration = Duration::from_millis(5_000);
pub const SSH_TUNNEL_FORWARD_PROBE_INTERVAL: Duration = Duration::from_millis(100);
pub const TUNNEL_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(2_000);
pub const STDERR_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
pub const TUNNEL_STDERR_TAIL_CHARS: usize = 16_384;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TunnelState {
    Stopped,
    Probing,
    Online,
    Unverified,
}

#[async_trait]
pub trait TunnelProcess: Send + Sync {
    async fn kill_and_reap(&self);
    fn is_alive(&self) -> bool;
    fn stderr_tail(&self) -> String {
        String::new()
    }
}

#[async_trait]
pub trait TunnelSpawner: Send + Sync {
    async fn spawn(
        &self,
        local_port: u16,
        remote_port: u16,
        host: &str,
    ) -> Result<Box<dyn TunnelProcess>, SshError>;
}

pub struct OpenSshTunnelSpawner;

struct OpenSshChildProcess {
    child: Mutex<Option<Child>>,
    stderr_tail: Arc<StdMutex<String>>,
    stderr_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl OpenSshChildProcess {
    fn spawn_command(mut cmd: Command) -> Result<Box<dyn TunnelProcess>, SshError> {
        let mut child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| SshError::TunnelSpawnFailed(err.to_string()))?;

        let stderr_tail = Arc::new(StdMutex::new(String::new()));
        let stderr_task = child.stderr.take().map(|mut stderr| {
            let sink = Arc::clone(&stderr_tail);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                while let Ok(n) = stderr.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let chunk = String::from_utf8_lossy(&buf[..n]);
                    if let Ok(mut guard) = sink.lock() {
                        guard.push_str(&chunk);
                        if guard.chars().count() > TUNNEL_STDERR_TAIL_CHARS {
                            *guard = preserve_stderr_tail(&guard, TUNNEL_STDERR_TAIL_CHARS);
                        }
                    }
                }
            })
        });

        Ok(Box::new(Self {
            child: Mutex::new(Some(child)),
            stderr_tail,
            stderr_task: Mutex::new(stderr_task),
        }))
    }
}

#[async_trait]
impl TunnelProcess for OpenSshChildProcess {
    async fn kill_and_reap(&self) {
        let child_opt = self.child.lock().await.take();
        if let Some(mut child) = child_opt {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(TUNNEL_SHUTDOWN_TIMEOUT, child.wait()).await;
        }
        let task_opt = self.stderr_task.lock().await.take();
        if let Some(handle) = task_opt {
            let _ = tokio::time::timeout(STDERR_DRAIN_TIMEOUT, handle).await;
        }
    }

    fn is_alive(&self) -> bool {
        let Ok(mut guard) = self.child.try_lock() else {
            return true;
        };
        match guard.as_mut() {
            Some(child) => matches!(child.try_wait(), Ok(None)),
            None => false,
        }
    }

    fn stderr_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }
}

#[async_trait]
impl TunnelSpawner for OpenSshTunnelSpawner {
    async fn spawn(
        &self,
        local_port: u16,
        remote_port: u16,
        host: &str,
    ) -> Result<Box<dyn TunnelProcess>, SshError> {
        let args = SshTunnelSupervisor::build_forward_args_checked(local_port, remote_port, host)?;
        let mut cmd = Command::new("ssh");
        cmd.args(&args);
        OpenSshChildProcess::spawn_command(cmd)
    }
}

struct SupervisorInner {
    state: TunnelState,
    process: Option<Box<dyn TunnelProcess>>,
    generation: u64,
}

pub struct SshTunnelSupervisor {
    local_port: u16,
    remote_port: u16,
    host: String,
    probe_path: String,
    probe_timeout: Duration,
    ready_timeout: Duration,
    probe_interval: Duration,
    spawner: Arc<dyn TunnelSpawner>,
    inner: Mutex<SupervisorInner>,
}

impl SshTunnelSupervisor {
    pub fn new(
        local_port: u16,
        remote_port: u16,
        host: String,
        spawner: Arc<dyn TunnelSpawner>,
    ) -> Result<Self, SshError> {
        validate_ssh_alias(&host)?;
        Ok(Self {
            local_port,
            remote_port,
            host,
            probe_path: "/api/health".to_owned(),
            probe_timeout: READINESS_PROBE_TIMEOUT,
            ready_timeout: SSH_TUNNEL_READY_PROBE_TIMEOUT,
            probe_interval: SSH_TUNNEL_FORWARD_PROBE_INTERVAL,
            spawner,
            inner: Mutex::new(SupervisorInner {
                state: TunnelState::Stopped,
                process: None,
                generation: 0,
            }),
        })
    }

    pub fn build_forward_args(local_port: u16, remote_port: u16, host: &str) -> Vec<String> {
        Self::build_forward_args_checked(local_port, remote_port, host)
            .expect("invalid ssh tunnel host")
    }

    pub fn build_forward_args_checked(
        local_port: u16,
        remote_port: u16,
        host: &str,
    ) -> Result<Vec<String>, SshError> {
        validate_ssh_alias(host)?;
        Ok(vec![
            "-o".into(),
            "ExitOnForwardFailure=yes".into(),
            "-o".into(),
            "ServerAliveInterval=15".into(),
            "-o".into(),
            "ServerAliveCountMax=3".into(),
            "-n".into(),
            "-N".into(),
            "-L".into(),
            format!("127.0.0.1:{local_port}:127.0.0.1:{remote_port}"),
            "--".into(),
            host.into(),
        ])
    }

    pub async fn start(&self) -> Result<(), SshError> {
        let mut inner = self.inner.lock().await;
        if let Some(prev) = inner.process.take() {
            prev.kill_and_reap().await;
        }
        inner.state = TunnelState::Probing;
        match self.spawn_and_wait_ready().await {
            Ok(proc) => {
                inner.process = Some(proc);
                inner.state = TunnelState::Online;
                inner.generation += 1;
                Ok(())
            }
            Err(err) => {
                inner.state = TunnelState::Stopped;
                Err(err)
            }
        }
    }

    pub async fn mark_unverified_and_probe(&self) -> Result<(), SshError> {
        let mut inner = self.inner.lock().await;
        inner.state = TunnelState::Unverified;

        // Post-suspend ssh -L children can stay alive while their forward hangs or drops traffic.
        let alive = inner.process.as_ref().is_some_and(|p| p.is_alive());
        if alive
            && probe_loopback_health(self.local_port, &self.probe_path, self.probe_timeout)
                .await
                .is_ok()
        {
            inner.state = TunnelState::Online;
            return Ok(());
        }

        if let Some(dead) = inner.process.take() {
            dead.kill_and_reap().await;
        }
        inner.state = TunnelState::Probing;
        match self.spawn_and_wait_ready().await {
            Ok(proc) => {
                inner.process = Some(proc);
                inner.state = TunnelState::Online;
                inner.generation += 1;
                Ok(())
            }
            Err(err) => {
                inner.state = TunnelState::Stopped;
                Err(err)
            }
        }
    }

    pub async fn stop(&self) {
        let mut inner = self.inner.lock().await;
        if let Some(proc) = inner.process.take() {
            proc.kill_and_reap().await;
        }
        inner.state = TunnelState::Stopped;
    }

    pub async fn state(&self) -> TunnelState {
        self.inner.lock().await.state
    }

    pub async fn generation(&self) -> u64 {
        self.inner.lock().await.generation
    }

    async fn spawn_and_wait_ready(&self) -> Result<Box<dyn TunnelProcess>, SshError> {
        let proc = self
            .spawner
            .spawn(self.local_port, self.remote_port, &self.host)
            .await?;
        let deadline = Instant::now() + self.ready_timeout;
        loop {
            if !proc.is_alive() {
                proc.kill_and_reap().await;
                let tail = proc.stderr_tail();
                let reason = if tail.is_empty() {
                    "tunnel process exited before readiness probe succeeded".into()
                } else {
                    format!("tunnel process exited before readiness probe succeeded: {tail}")
                };
                return Err(SshError::ProbeFailed {
                    port: self.local_port,
                    reason,
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            let attempt_timeout = remaining.min(self.probe_timeout);
            if !attempt_timeout.is_zero() {
                match probe_loopback_health(self.local_port, &self.probe_path, attempt_timeout).await
                {
                    Ok(()) => return Ok(proc),
                    Err(err) if Instant::now() >= deadline => {
                        proc.kill_and_reap().await;
                        return Err(err);
                    }
                    Err(_) => {}
                }
            }
            if Instant::now() >= deadline {
                proc.kill_and_reap().await;
                return Err(SshError::ProbeFailed {
                    port: self.local_port,
                    reason: "timed out waiting for tunnel readiness".into(),
                });
            }
            tokio::time::sleep(self.probe_interval.min(deadline.saturating_duration_since(Instant::now()))).await;
        }
    }

    #[cfg(test)]
    async fn install_process_for_test(&self, proc: Box<dyn TunnelProcess>) {
        let mut inner = self.inner.lock().await;
        inner.process = Some(proc);
        inner.state = TunnelState::Online;
    }
}

pub async fn probe_loopback_health(
    local_port: u16,
    probe_path: &str,
    timeout: Duration,
) -> Result<(), SshError> {
    if !probe_path.starts_with('/') || probe_path.contains(['\r', '\n', ' ']) {
        return Err(SshError::InvalidConfig(format!(
            "invalid probe path: {probe_path}"
        )));
    }
    let addr = SocketAddr::from(([127, 0, 0, 1], local_port));
    tokio::time::timeout(timeout, async {
        let mut stream = TcpStream::connect(addr).await.map_err(|err| SshError::ProbeFailed {
            port: local_port,
            reason: err.to_string(),
        })?;
        let req = format!(
            "GET {probe_path} HTTP/1.1\r\nHost: 127.0.0.1:{local_port}\r\nConnection: close\r\n\r\n"
        );
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|err| SshError::ProbeFailed {
                port: local_port,
                reason: err.to_string(),
            })?;
        let mut buf = [0u8; 256];
        let mut filled = 0;
        loop {
            let n = stream
                .read(&mut buf[filled..])
                .await
                .map_err(|err| SshError::ProbeFailed {
                    port: local_port,
                    reason: err.to_string(),
                })?;
            if n == 0 {
                break;
            }
            filled += n;
            if buf[..filled].windows(2).any(|w| w == b"\r\n") || filled == buf.len() {
                break;
            }
        }
        let header = std::str::from_utf8(&buf[..filled]).map_err(|_| SshError::ProbeFailed {
            port: local_port,
            reason: "non-utf8 response from loopback probe".into(),
        })?;
        let status_line = header.split("\r\n").next().unwrap_or("");
        let mut parts = status_line.split_ascii_whitespace();
        let version = parts.next().unwrap_or("");
        let status_code = parts
            .next()
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        if (version == "HTTP/1.1" || version == "HTTP/1.0") && (200..300).contains(&status_code) {
            Ok(())
        } else {
            Err(SshError::ProbeFailed {
                port: local_port,
                reason: format!("unexpected probe response: {status_line:?}"),
            })
        }
    })
    .await
    .map_err(|_| SshError::ProbeFailed {
        port: local_port,
        reason: format!("probe timed out after {}ms", timeout.as_millis()),
    })?
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use tokio::net::TcpListener;

    use super::*;

    struct FakeProcess {
        alive: AtomicBool,
        killed: Arc<AtomicBool>,
        stop_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        server_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    }

    #[async_trait]
    impl TunnelProcess for FakeProcess {
        async fn kill_and_reap(&self) {
            self.alive.store(false, Ordering::SeqCst);
            self.killed.store(true, Ordering::SeqCst);
            if let Some(tx) = self.stop_tx.lock().await.take() {
                let _ = tx.send(());
            }
            if let Some(handle) = self.server_task.lock().await.take() {
                let _ = handle.await;
            }
        }

        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
    }

    struct DeadThenHealthySpawner {
        attempts: AtomicUsize,
        first_killed: Arc<AtomicBool>,
    }

    #[async_trait]
    impl TunnelSpawner for DeadThenHealthySpawner {
        async fn spawn(
            &self,
            local_port: u16,
            _remote_port: u16,
            _host: &str,
        ) -> Result<Box<dyn TunnelProcess>, SshError> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
            let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
            let listener = TcpListener::bind(("127.0.0.1", local_port)).await?;
            let task = tokio::spawn(async move {
                let mut conns = Vec::new();
                loop {
                    tokio::select! {
                        _ = &mut stop_rx => break,
                        accept = listener.accept() => {
                            let Ok((mut stream, _)) = accept else { break };
                            let conn = tokio::spawn(async move {
                                if attempt == 0 {
                                    tokio::time::sleep(Duration::from_secs(10)).await;
                                } else {
                                    let mut buf = [0u8; 512];
                                    let _ = stream.read(&mut buf).await;
                                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").await;
                                }
                            });
                            conns.push(conn);
                        }
                    }
                }
                for conn in conns {
                    conn.abort();
                }
            });
            let killed = if attempt == 0 {
                Arc::clone(&self.first_killed)
            } else {
                Arc::new(AtomicBool::new(false))
            };
            Ok(Box::new(FakeProcess {
                alive: AtomicBool::new(true),
                killed,
                stop_tx: Mutex::new(Some(stop_tx)),
                server_task: Mutex::new(Some(task)),
            }))
        }
    }

    async fn verify_unverified_tunnel_probe_respawns_dead_listener() {
        let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_port = probe_listener.local_addr().unwrap().port();
        drop(probe_listener);

        let first_killed = Arc::new(AtomicBool::new(false));
        let spawner = Arc::new(DeadThenHealthySpawner {
            attempts: AtomicUsize::new(0),
            first_killed: Arc::clone(&first_killed),
        });
        let supervisor =
            SshTunnelSupervisor::new(local_port, 3773, "zotDebian".into(), spawner.clone())
                .unwrap();

        let first = spawner.spawn(local_port, 3773, "zotDebian").await.unwrap();
        supervisor.install_process_for_test(first).await;

        supervisor.mark_unverified_and_probe().await.unwrap();
        assert!(first_killed.load(Ordering::SeqCst));
        assert_eq!(spawner.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(supervisor.state().await, TunnelState::Online);
        assert_eq!(supervisor.generation().await, 1);

        // Second probe while healthy reuses the live forward without respawning.
        supervisor.mark_unverified_and_probe().await.unwrap();
        assert_eq!(spawner.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(supervisor.generation().await, 1);
        supervisor.stop().await;
    }

    #[test]
    fn build_forward_args_matches_t3code_flags_and_separates_host() {
        let args = SshTunnelSupervisor::build_forward_args(41234, 3773, "zotDebian");
        assert_eq!(
            args,
            vec![
                "-o",
                "ExitOnForwardFailure=yes",
                "-o",
                "ServerAliveInterval=15",
                "-o",
                "ServerAliveCountMax=3",
                "-n",
                "-N",
                "-L",
                "127.0.0.1:41234:127.0.0.1:3773",
                "--",
                "zotDebian",
            ]
        );
        assert!(matches!(
            SshTunnelSupervisor::build_forward_args_checked(41234, 3773, "-oProxyCommand=id"),
            Err(SshError::InvalidAlias(_))
        ));
    }

    #[tokio::test]
    async fn post_sleep_unverified_tunnel_kills_dead_forward_and_respawns() {
        verify_unverified_tunnel_probe_respawns_dead_listener().await;
    }

    #[tokio::test]
    async fn early_exit_child_surfaces_stderr_deterministically() {
        struct FastFailSpawner;

        #[async_trait]
        impl TunnelSpawner for FastFailSpawner {
            async fn spawn(
                &self,
                _local_port: u16,
                _remote_port: u16,
                _host: &str,
            ) -> Result<Box<dyn TunnelProcess>, SshError> {
                let mut cmd = Command::new("sh");
                cmd.args(["-c", "echo 'boom from ssh' >&2; exit 255"]);
                let proc = OpenSshChildProcess::spawn_command(cmd)?;
                while proc.is_alive() {
                    std::thread::yield_now();
                }
                Ok(proc)
            }
        }

        let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_port = probe_listener.local_addr().unwrap().port();
        drop(probe_listener);

        let supervisor = SshTunnelSupervisor::new(
            local_port,
            3773,
            "zotDebian".into(),
            Arc::new(FastFailSpawner),
        )
        .unwrap();

        for iter in 0..30 {
            let err = supervisor.start().await.unwrap_err();
            match err {
                SshError::ProbeFailed { reason, .. } => {
                    assert!(
                        reason.contains("boom from ssh"),
                        "iter {iter}: missing stderr text in reason: {reason:?}"
                    );
                }
                other => panic!("iter {iter}: expected ProbeFailed, got {other:?}"),
            }
        }
    }
}
