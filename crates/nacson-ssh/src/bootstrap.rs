use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nacson_proto::NodeId;
use serde::{Deserialize, Serialize};

use crate::SshError;

pub const DEFAULT_REMOTE_PORT: u16 = 3773;
pub const REMOTE_PORT_SCAN_WINDOW: u16 = 200;
pub const SSH_READY_TIMEOUT: Duration = Duration::from_millis(20_000);
pub const SSH_READY_PROBE_TIMEOUT: Duration = Duration::from_millis(1_000);
pub const REMOTE_REUSE_READY_TIMEOUT: Duration = Duration::from_millis(2_000);
pub const REMOTE_PID_EXIT_WAIT: Duration = Duration::from_millis(2_000);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchLockRecord {
    pub pid: u32,
    pub boot_id: String,
    pub proc_start_ticks: u64,
    pub port: u16,
}

impl LaunchLockRecord {
    pub fn matches_live_process(
        &self,
        live_pid: u32,
        live_boot_id: &str,
        live_start_ticks: u64,
    ) -> bool {
        self.pid == live_pid
            && self.boot_id == live_boot_id
            && self.proc_start_ticks == live_start_ticks
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerRuntimeRecord {
    pub node_id: NodeId,
    pub port: u16,
    pub boot_id: String,
    pub pid: u32,
    pub proc_start_ticks: u64,
}

impl ServerRuntimeRecord {
    pub fn matches_live_process(
        &self,
        live_pid: u32,
        live_boot_id: &str,
        live_start_ticks: u64,
    ) -> bool {
        self.pid == live_pid
            && self.boot_id == live_boot_id
            && self.proc_start_ticks == live_start_ticks
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockAcquireOutcome {
    Acquired,
    ReuseExisting(LaunchLockRecord),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteStagingPlan {
    pub digest_hex: String,
    pub cache_dir: String,
    pub temp_path: String,
    pub target_path: String,
}

pub fn parse_proc_stat_starttime(stat_contents: &str) -> Option<u64> {
    // comm (field 2) can contain spaces and nested parentheses; slice after the last ')'.
    let close = stat_contents.rfind(')')?;
    stat_contents[close + 1..]
        .split_ascii_whitespace()
        .nth(19)?
        .parse::<u64>()
        .ok()
}

pub fn verify_remote_arch_linux_x86_64(uname_sm: &str) -> Result<(), SshError> {
    let trimmed = uname_sm.trim();
    if trimmed == "Linux x86_64" {
        Ok(())
    } else {
        Err(SshError::UnsupportedRemoteArch(trimmed.to_owned()))
    }
}

pub fn is_dangling_symlink(path: &Path) -> bool {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            matches!(fs::metadata(path), Err(err) if err.kind() == std::io::ErrorKind::NotFound)
        }
        _ => false,
    }
}

pub fn acquire_launch_lock(
    lock_path: &Path,
    candidate: &LaunchLockRecord,
) -> Result<LockAcquireOutcome, SshError> {
    acquire_launch_lock_with_probe(lock_path, candidate, probe_local_process)
}

pub fn acquire_launch_lock_with_probe<F>(
    lock_path: &Path,
    candidate: &LaunchLockRecord,
    live_probe: F,
) -> Result<LockAcquireOutcome, SshError>
where
    F: Fn(u32) -> Option<(String, u64)>,
{
    if let Some(parent) = lock_path.parent()
        && !parent.as_os_str().is_empty()
    {
        ensure_dir_0700(parent)?;
    }

    let payload = serde_json::to_vec(candidate)?;
    let _guard = acquire_guard_lock(&guard_lock_path(lock_path))?;

    match fs::symlink_metadata(lock_path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            if is_dangling_symlink(lock_path) {
                fs::remove_file(lock_path)?;
            } else {
                return Err(SshError::InvalidConfig(format!(
                    "launch lock path {} is a symlink",
                    lock_path.display()
                )));
            }
        }
        Ok(_) => {
            let raw = fs::read(lock_path)?;
            if let Ok(existing) = serde_json::from_slice::<LaunchLockRecord>(&raw)
                && let Some((boot_id, start_ticks)) = live_probe(existing.pid)
                && existing.matches_live_process(existing.pid, &boot_id, start_ticks)
            {
                return Ok(LockAcquireOutcome::ReuseExisting(existing));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
    }

    write_file_atomic_mode(lock_path, &payload, 0o600)?;
    Ok(LockAcquireOutcome::Acquired)
}

fn guard_lock_path(lock_path: &Path) -> PathBuf {
    let mut os = lock_path.as_os_str().to_os_string();
    os.push(".guard");
    PathBuf::from(os)
}

fn acquire_guard_lock(guard_path: &Path) -> Result<fs::File, SshError> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(guard_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    file.lock()?;
    Ok(file)
}

pub fn read_server_runtime(path: &Path) -> Result<Option<ServerRuntimeRecord>, SshError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub fn write_server_runtime_atomic(
    path: &Path,
    record: &ServerRuntimeRecord,
) -> Result<(), SshError> {
    let bytes = serde_json::to_vec_pretty(record)?;
    write_file_atomic_mode(path, &bytes, 0o600)
}

pub fn find_reusable_runtime_for_node(
    runtimes: &[ServerRuntimeRecord],
    target_node: &NodeId,
    live_probe: impl Fn(u32) -> Option<(String, u64)>,
) -> Option<ServerRuntimeRecord> {
    for rt in runtimes {
        if &rt.node_id != target_node {
            continue;
        }
        if let Some((boot_id, start_ticks)) = live_probe(rt.pid)
            && rt.matches_live_process(rt.pid, &boot_id, start_ticks)
        {
            return Some(rt.clone());
        }
    }
    None
}

pub fn build_remote_staging_plan(
    cache_dir: &str,
    binary_bytes: &[u8],
    unique_suffix: &str,
) -> Result<RemoteStagingPlan, SshError> {
    validate_unique_suffix(unique_suffix)?;
    if cache_dir.is_empty() || cache_dir.contains('\0') {
        return Err(SshError::InvalidConfig("invalid remote cache directory".into()));
    }
    let dir = cache_dir.trim_end_matches('/');
    let digest_hex = blake3::hash(binary_bytes).to_hex().to_string();
    Ok(RemoteStagingPlan {
        cache_dir: dir.to_owned(),
        temp_path: format!("{dir}/.tmp-{unique_suffix}"),
        target_path: format!("{dir}/nacsond-linux-x86_64-{digest_hex}"),
        digest_hex,
    })
}

pub fn stage_binary_atomic(
    cache_dir: &Path,
    binary_bytes: &[u8],
    unique_suffix: &str,
) -> Result<(PathBuf, bool), SshError> {
    validate_unique_suffix(unique_suffix)?;
    ensure_dir_0700(cache_dir)?;

    let digest_hex = blake3::hash(binary_bytes).to_hex().to_string();
    let target = cache_dir.join(format!("nacsond-linux-x86_64-{digest_hex}"));
    if target.is_file() {
        return Ok((target, false));
    }

    let temp_path = cache_dir.join(format!(".tmp-{unique_suffix}"));
    let mut file = open_exclusive_mode(&temp_path, 0o700)?;
    if let Err(err) = file.write_all(binary_bytes).and_then(|()| file.sync_all()) {
        let _ = fs::remove_file(&temp_path);
        return Err(err.into());
    }
    drop(file);

    if let Err(err) = set_file_mode(&temp_path, 0o755) {
        let _ = fs::remove_file(&temp_path);
        return Err(err);
    }
    if let Err(err) = fs::rename(&temp_path, &target) {
        let _ = fs::remove_file(&temp_path);
        return Err(err.into());
    }
    Ok((target, true))
}

pub fn stage_current_exe_atomic(
    cache_dir: &Path,
    unique_suffix: &str,
) -> Result<(PathBuf, String, bool), SshError> {
    let exe = std::env::current_exe()?;
    let bytes = fs::read(&exe)?;
    let digest = blake3::hash(&bytes).to_hex().to_string();
    let (target, uploaded) = stage_binary_atomic(cache_dir, &bytes, unique_suffix)?;
    Ok((target, digest, uploaded))
}

pub fn build_remote_stage_command(plan: &RemoteStagingPlan) -> String {
    let dir = posix_shell_quote_path(&plan.cache_dir);
    let tmp = posix_shell_quote_path(&plan.temp_path);
    let target = posix_shell_quote_path(&plan.target_path);
    format!(
        "mkdir -p -m 700 {dir} && umask 077 && rm -f {tmp} && (cat > {tmp} && chmod 0755 {tmp} && mv -f {tmp} {target}) || {{ rm -f {tmp}; exit 1; }}"
    )
}

fn posix_shell_quote_path(value: &str) -> String {
    if value == "~" {
        return "~".to_owned();
    }
    if let Some(rest) = value.strip_prefix("~/") {
        format!("~/{}", posix_shell_quote(rest))
    } else {
        posix_shell_quote(value)
    }
}

pub(crate) fn ensure_dir_0700(dir: &Path) -> Result<(), SshError> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)?;
    set_file_mode(dir, 0o700)
}

pub(crate) fn write_file_atomic_mode(
    path: &Path,
    bytes: &[u8],
    mode: u32,
) -> Result<(), SshError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    ensure_dir_0700(parent)?;

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_name = format!(".tmp-{}-{nanos}-{seq}", std::process::id());
    let temp_path = parent.join(temp_name);

    let mut file = open_exclusive_mode(&temp_path, mode)?;
    if let Err(err) = file.write_all(bytes).and_then(|()| file.sync_all()) {
        let _ = fs::remove_file(&temp_path);
        return Err(err.into());
    }
    drop(file);
    if let Err(err) = set_file_mode(&temp_path, mode) {
        let _ = fs::remove_file(&temp_path);
        return Err(err);
    }
    if let Err(err) = fs::rename(&temp_path, path) {
        let _ = fs::remove_file(&temp_path);
        return Err(err.into());
    }
    Ok(())
}

fn open_exclusive_mode(path: &Path, mode: u32) -> std::io::Result<fs::File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = mode;
    opts.open(path)
}

fn set_file_mode(path: &Path, mode: u32) -> Result<(), SshError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
    }
    Ok(())
}

fn probe_local_process(pid: u32) -> Option<(String, u64)> {
    if pid == 0 {
        return None;
    }
    #[cfg(unix)]
    {
        let Ok(raw_pid) = i32::try_from(pid) else {
            return None;
        };
        let rc = unsafe { libc::kill(raw_pid, 0) };
        if rc != 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EPERM) {
            return None;
        }
    }
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let start_ticks = parse_proc_stat_starttime(&stat)?;
    Some((boot_id.trim().to_owned(), start_ticks))
}

fn validate_unique_suffix(suffix: &str) -> Result<(), SshError> {
    if suffix.is_empty()
        || !suffix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(SshError::InvalidConfig(format!(
            "invalid staging unique suffix: {suffix}"
        )));
    }
    Ok(())
}

fn posix_shell_quote(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('\'');
    for ch in value.chars() {
        if ch == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(ch);
        }
    }
    quoted.push('\'');
    quoted
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn launch_lock_detects_recycled_pid_when_boot_id_or_start_ticks_differ() {
        let recorded = LaunchLockRecord {
            pid: 4242,
            boot_id: "boot-a".into(),
            proc_start_ticks: 9001,
            port: 41111,
        };
        assert!(!recorded.matches_live_process(4242, "boot-b", 9001));
        assert!(!recorded.matches_live_process(4242, "boot-a", 15022));
        assert!(recorded.matches_live_process(4242, "boot-a", 9001));
    }

    #[test]
    fn phase1_bootstrap_accepts_only_linux_x86_64() {
        assert!(verify_remote_arch_linux_x86_64("Linux x86_64\n").is_ok());
        assert!(matches!(
            verify_remote_arch_linux_x86_64("Linux aarch64\n"),
            Err(SshError::UnsupportedRemoteArch(_))
        ));
    }

    #[test]
    fn parse_proc_stat_starttime_handles_spaces_and_nested_parens_in_comm() {
        let stat = "1234 (nac (son) worker) S 1 1234 1234 0 -1 4194304 100 0 0 0 10 20 0 0 20 0 4 0 987654 1024 50";
        assert_eq!(parse_proc_stat_starttime(stat), Some(987654));
        assert_eq!(parse_proc_stat_starttime("1234 broken"), None);
    }

    #[test]
    fn acquire_launch_lock_recovers_stale_pid_and_dangling_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let lock_path = tmp.path().join("state/.launch.lock");
        let stale = LaunchLockRecord {
            pid: 4242,
            boot_id: "boot-a".into(),
            proc_start_ticks: 9001,
            port: 3773,
        };
        let fresh = LaunchLockRecord {
            pid: 5555,
            boot_id: "boot-b".into(),
            proc_start_ticks: 100,
            port: 3774,
        };

        assert_eq!(
            acquire_launch_lock_with_probe(&lock_path, &stale, |_| None).unwrap(),
            LockAcquireOutcome::Acquired
        );
        assert_eq!(
            acquire_launch_lock_with_probe(&lock_path, &fresh, |pid| {
                (pid == 4242).then(|| ("boot-a".to_owned(), 9001))
            })
            .unwrap(),
            LockAcquireOutcome::ReuseExisting(stale.clone())
        );
        assert_eq!(
            acquire_launch_lock_with_probe(&lock_path, &fresh, |pid| {
                (pid == 4242).then(|| ("boot-a".to_owned(), 99999))
            })
            .unwrap(),
            LockAcquireOutcome::Acquired
        );

        #[cfg(unix)]
        {
            std::fs::remove_file(&lock_path).unwrap();
            std::os::unix::fs::symlink(tmp.path().join("does-not-exist"), &lock_path).unwrap();
            assert!(is_dangling_symlink(&lock_path));
            assert_eq!(
                acquire_launch_lock_with_probe(&lock_path, &fresh, |_| None).unwrap(),
                LockAcquireOutcome::Acquired
            );
            assert!(!is_dangling_symlink(&lock_path));
        }
    }

    #[test]
    fn stage_binary_atomic_is_idempotent_and_marks_executable() {
        let tmp = tempfile::tempdir().unwrap();
        let cache_dir = tmp.path().join("cache");
        let payload = b"fake-nacsond-elf-payload";
        let (path1, uploaded1) = stage_binary_atomic(&cache_dir, payload, "abc-123").unwrap();
        assert!(uploaded1);
        let expected_hex = blake3::hash(payload).to_hex().to_string();
        assert_eq!(
            path1.file_name().unwrap().to_str().unwrap(),
            format!("nacsond-linux-x86_64-{expected_hex}")
        );
        assert_eq!(std::fs::read(&path1).unwrap(), payload);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path1).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o755);
        }

        let (path2, uploaded2) = stage_binary_atomic(&cache_dir, payload, "def-456").unwrap();
        assert!(!uploaded2);
        assert_eq!(path1, path2);
        assert!(!cache_dir.join(".tmp-abc-123").exists());
        assert!(!cache_dir.join(".tmp-def-456").exists());
    }

    #[test]
    fn server_runtime_reuse_matches_node_id_and_live_identity() {
        let rt = ServerRuntimeRecord {
            node_id: NodeId::from("node-zot"),
            port: 3775,
            boot_id: "boot-z".into(),
            pid: 700,
            proc_start_ticks: 42,
        };
        let list = [rt.clone()];
        assert!(
            find_reusable_runtime_for_node(&list, &NodeId::from("node-other"), |_| {
                Some(("boot-z".into(), 42))
            })
            .is_none()
        );
        assert!(
            find_reusable_runtime_for_node(&list, &NodeId::from("node-zot"), |_| {
                Some(("boot-z".into(), 99))
            })
            .is_none()
        );
        assert_eq!(
            find_reusable_runtime_for_node(&list, &NodeId::from("node-zot"), |_| {
                Some(("boot-z".into(), 42))
            }),
            Some(rt)
        );
    }

    #[test]
    fn remote_staging_plan_quotes_paths_and_rejects_bad_suffix() {
        let plan = build_remote_staging_plan("/home/o'neil/.cache/nacson", b"bin", "run_1").unwrap();
        let cmd = build_remote_stage_command(&plan);
        assert!(cmd.contains("'/home/o'\\''neil/.cache/nacson'"));
        assert!(cmd.contains("mv -f"));
        assert!(build_remote_staging_plan("/cache", b"bin", "../evil").is_err());
    }

    #[test]
    fn server_runtime_roundtrips_with_0600_mode() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state/server-runtime.json");
        let rec = ServerRuntimeRecord {
            node_id: NodeId::from("node-1"),
            port: 3773,
            boot_id: "boot-1".into(),
            pid: 123,
            proc_start_ticks: 456,
        };
        write_server_runtime_atomic(&path, &rec).unwrap();
        assert_eq!(read_server_runtime(&path).unwrap(), Some(rec));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn acquire_launch_lock_concurrent_contenders_select_single_winner() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let contenders = 8usize;
        for round in 0..20u32 {
            let tmp = tempfile::tempdir().unwrap();
            let lock_path = tmp.path().join("state/.launch.lock");
            if round % 2 == 1 {
                let stale = LaunchLockRecord {
                    pid: 9999,
                    boot_id: "boot-old".into(),
                    proc_start_ticks: 1,
                    port: 3770,
                };
                write_file_atomic_mode(&lock_path, &serde_json::to_vec(&stale).unwrap(), 0o600)
                    .unwrap();
            }

            let barrier = Arc::new(Barrier::new(contenders));
            let handles: Vec<_> = (0..contenders)
                .map(|idx| {
                    let barrier = Arc::clone(&barrier);
                    let lock_path = lock_path.clone();
                    let candidate = LaunchLockRecord {
                        pid: 1000 + idx as u32,
                        boot_id: "boot-live".into(),
                        proc_start_ticks: 500 + idx as u64,
                        port: 3800 + idx as u16,
                    };
                    thread::spawn(move || {
                        barrier.wait();
                        acquire_launch_lock_with_probe(&lock_path, &candidate, |pid| {
                            (1000..1000 + contenders as u32)
                                .contains(&pid)
                                .then(|| ("boot-live".to_owned(), 500 + (pid - 1000) as u64))
                        })
                        .unwrap()
                    })
                })
                .collect();

            let mut acquired = 0usize;
            let mut reused = 0usize;
            for handle in handles {
                match handle.join().unwrap() {
                    LockAcquireOutcome::Acquired => acquired += 1,
                    LockAcquireOutcome::ReuseExisting(rec) => {
                        assert_eq!(rec.boot_id, "boot-live");
                        reused += 1;
                    }
                }
            }
            assert_eq!(acquired, 1, "round {round}: expected exactly 1 Acquired");
            assert_eq!(
                reused,
                contenders - 1,
                "round {round}: expected {} ReuseExisting",
                contenders - 1
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn acquire_launch_lock_rejects_live_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let target = tmp.path().join("victim.json");
        std::fs::write(&target, b"preserve-me").unwrap();
        let lock_path = tmp.path().join(".launch.lock");
        std::os::unix::fs::symlink(&target, &lock_path).unwrap();

        let rec = LaunchLockRecord {
            pid: 1234,
            boot_id: "boot-a".into(),
            proc_start_ticks: 10,
            port: 3773,
        };
        assert!(acquire_launch_lock_with_probe(&lock_path, &rec, |_| None).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"preserve-me");
    }

    #[test]
    fn remote_staging_plan_expands_tilde_prefix_without_breaking_quoting() {
        let plan = build_remote_staging_plan("~/.cache/o'neil", b"bin", "run_2").unwrap();
        let cmd = build_remote_stage_command(&plan);
        let expected = r#"~/'.cache/o'\''neil'"#;
        assert!(
            cmd.contains(expected),
            "expected {expected} in command: {cmd}"
        );
    }
}
