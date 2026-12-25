pub mod bootstrap;
pub mod catalog;
pub mod ssh_config;
pub mod tunnel;

use thiserror::Error;

pub use bootstrap::{
    DEFAULT_REMOTE_PORT, LaunchLockRecord, LockAcquireOutcome, REMOTE_PID_EXIT_WAIT,
    REMOTE_PORT_SCAN_WINDOW, REMOTE_REUSE_READY_TIMEOUT, RemoteStagingPlan, SSH_READY_PROBE_TIMEOUT,
    SSH_READY_TIMEOUT, ServerRuntimeRecord, acquire_launch_lock, acquire_launch_lock_with_probe,
    build_remote_stage_command, build_remote_staging_plan, find_reusable_runtime_for_node,
    is_dangling_symlink, parse_proc_stat_starttime, read_server_runtime, stage_binary_atomic,
    stage_current_exe_atomic, verify_remote_arch_linux_x86_64, write_server_runtime_atomic,
};
pub use catalog::{
    DEFAULT_PAIRING_TOKEN_TTL, EnvironmentCatalog, EnvironmentEntry, LIST_PROBE_TIMEOUT,
    LOOPBACK_PROBE_TIMEOUT, LoopbackHttpTransport, MAX_CACHED_HISTORY_PAGES,
    MAX_PENDING_PAIRING_TOKENS, PeerLinkRegistry, REMOTE_PROBE_TIMEOUT, RemoteTransport,
    load_environments, save_environments,
};
pub use ssh_config::{
    DEFAULT_SSH_COMMAND_TIMEOUT, DiscoveredSshHost, MAX_INCLUDE_DEPTH, MAX_SSH_STDERR_CHARS,
    ResolvedSshHost, SshHostSource, discover_default_ssh_hosts, discover_ssh_hosts,
    parse_known_hosts_line, parse_ssh_g_output, preserve_stderr_tail, resolve_ssh_host,
    resolve_ssh_host_with_config, split_ssh_config_tokens, validate_ssh_alias,
};
pub use tunnel::{
    OpenSshTunnelSpawner, READINESS_PROBE_TIMEOUT, SSH_TUNNEL_FORWARD_PROBE_INTERVAL,
    SSH_TUNNEL_READY_PROBE_TIMEOUT, SshTunnelSupervisor, TUNNEL_SHUTDOWN_TIMEOUT,
    TUNNEL_STDERR_TAIL_CHARS, TunnelProcess, TunnelSpawner, TunnelState, probe_loopback_health,
};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SshError {
    #[error("invalid ssh alias: {0}")]
    InvalidAlias(String),
    #[error("invalid config: {0}")]
    InvalidConfig(String),
    #[error("command {program} failed (status={status:?}): {stderr_tail}")]
    CommandFailed {
        program: String,
        status: Option<i32>,
        stderr_tail: String,
    },
    #[error("command {program} timed out after {timeout_ms}ms: {stderr_tail}")]
    CommandTimedOut {
        program: String,
        timeout_ms: u64,
        stderr_tail: String,
    },
    #[error("unsupported remote architecture: {0}")]
    UnsupportedRemoteArch(String),
    #[error("pairing token is invalid or already redeemed")]
    InvalidPairingToken,
    #[error("pairing token has expired")]
    PairingTokenExpired,
    #[error("loopback probe on port {port} failed: {reason}")]
    ProbeFailed { port: u16, reason: String },
    #[error("tunnel spawn failed: {0}")]
    TunnelSpawnFailed(String),
    #[error("io error: {0}")]
    Io(String),
    #[error("serialization error: {0}")]
    Serialization(String),
}

impl From<std::io::Error> for SshError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.to_string())
    }
}

impl From<serde_json::Error> for SshError {
    fn from(value: serde_json::Error) -> Self {
        Self::Serialization(value.to_string())
    }
}
