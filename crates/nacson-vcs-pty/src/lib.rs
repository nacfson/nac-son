pub mod drivers;
pub mod guard;
pub mod pty;
pub mod worktree;

pub use drivers::{
    AcpStdioDriver, ActiveDriverTurn, AgentProviderDriver, ClaudeStreamJsonDriver,
    CodexAppServerDriver, DriverError, DriverEvent, build_driver, resolve_native_codex_binary,
};
pub use guard::{
    DEFAULT_READ_ONLY_TIMEOUT, GuardError, MAX_READ_ONLY_OUTPUT_BYTES, ReadOnlyCommandGuard,
};
pub use pty::{PtyError, PtyRingBuffer, PtySessionHandle, PtySupervisor};
pub use worktree::{VcsError, WorktreeManager};

pub(crate) fn kill_process_group(pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pid
        && pid > 0
        && let Ok(pgid) = i32::try_from(pid)
    {
        unsafe {
            libc::kill(-pgid, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}

pub(crate) async fn kill_and_reap_child(
    child: &mut tokio::process::Child,
) -> Option<std::process::ExitStatus> {
    // Signal the process group before wait() reaps the leader so PGID cannot be reused.
    kill_process_group(child.id());
    let _ = child.kill().await;
    child.wait().await.ok()
}
