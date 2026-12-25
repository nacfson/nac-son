use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use gix::bstr::ByteSlice;
use nacson_proto::{DiffFileEntry, MAX_INLINE_PATCH_BYTES};
use thiserror::Error;

const MAX_STDERR_CAPTURE_BYTES: usize = 64 * 1024;
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug, Error)]
pub enum VcsError {
    #[error("invalid branch name: {0}")]
    InvalidBranch(String),
    #[error("invalid path: {0}")]
    InvalidPath(String),
    #[error("invalid remote name: {0}")]
    InvalidRemote(String),
    #[error("commit message must not be empty")]
    EmptyCommitMessage,
    #[error("pull request title must not be empty")]
    EmptyPullRequestTitle,
    #[error("binary or non-UTF-8 file cannot be expanded as text patch: {0}")]
    BinaryFile(String),
    #[error("failed to open repository at {0}")]
    RepoOpen(String),
    #[error("file not found in worktree or HEAD: {0}")]
    NotFound(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("command `{program}` failed (status {status:?}): {stderr}")]
    CommandFailed {
        program: String,
        status: Option<i32>,
        stderr: String,
    },
    #[error("invalid UTF-8 output: {0}")]
    InvalidUtf8(String),
}

pub struct WorktreeManager;

impl WorktreeManager {
    pub fn create_worktree(
        repo_root: &Path,
        worktrees_root: &Path,
        branch: &str,
    ) -> Result<PathBuf, VcsError> {
        validate_branch_name(branch)?;
        let repo = gix::discover(repo_root)
            .map_err(|err| VcsError::RepoOpen(format!("{}: {err}", repo_root.display())))?;

        std::fs::create_dir_all(worktrees_root)?;
        let dest = worktrees_root.join(worktree_slug(branch));

        if dest.exists() {
            let existing = gix::open(&dest)
                .map_err(|err| VcsError::RepoOpen(format!("{}: {err}", dest.display())))?;
            if current_branch_name(&existing).as_deref() == Some(branch) {
                return Ok(dest);
            }
            return Err(VcsError::InvalidPath(format!(
                "worktree destination {} already exists for a different branch",
                dest.display()
            )));
        }

        let branch_ref = format!("refs/heads/{branch}");
        let branch_exists = repo.try_find_reference(&branch_ref).ok().flatten().is_some();

        let dest_str = dest
            .to_str()
            .ok_or_else(|| VcsError::InvalidPath(dest.display().to_string()))?;
        let mut cmd = Command::new("git");
        cmd.arg("-C").arg(repo_root).arg("worktree").arg("add");
        if branch_exists {
            cmd.arg(dest_str).arg(branch);
        } else {
            cmd.arg("-b").arg(branch).arg(dest_str);
        }
        run_checked_command(cmd, "git", &[0])?;
        Ok(dest)
    }

    pub fn diff_snapshot(worktree_path: &Path) -> Result<Vec<DiffFileEntry>, VcsError> {
        let repo = open_repo(worktree_path)?;
        let canon_wt = std::fs::canonicalize(worktree_path)?;
        let has_head = repo.head_id().is_ok();
        let head_tree = if has_head {
            repo.head_tree().ok()
        } else {
            None
        };

        let changed = collect_changed_paths(&repo)?;
        let mut entries = Vec::with_capacity(changed.len());
        for (rel_path, is_untracked) in changed {
            entries.push(build_diff_entry(
                worktree_path,
                &canon_wt,
                head_tree.as_ref(),
                has_head,
                &rel_path,
                is_untracked,
            )?);
        }
        Ok(entries)
    }

    pub fn expand_file_patch(worktree_path: &Path, rel_path: &str) -> Result<String, VcsError> {
        let repo = open_repo(worktree_path)?;
        let canon_wt = std::fs::canonicalize(worktree_path)?;
        validate_rel_path(&canon_wt, rel_path)?;

        let has_head = repo.head_id().is_ok();
        let head_tree = if has_head {
            repo.head_tree().ok()
        } else {
            None
        };

        let disk_path = canon_wt.join(rel_path);
        let disk_exists = std::fs::symlink_metadata(&disk_path).is_ok();
        let head_entry = head_tree
            .as_ref()
            .and_then(|tree| tree.lookup_entry_by_path(Path::new(rel_path)).ok().flatten());

        if !disk_exists && head_entry.is_none() {
            return Err(VcsError::NotFound(rel_path.to_string()));
        }

        let is_untracked = head_entry.is_none() && disk_exists && !is_path_in_index(&repo, rel_path);
        if file_or_blob_is_binary(&disk_path, disk_exists, head_entry)? {
            return Err(VcsError::BinaryFile(rel_path.to_string()));
        }

        let output = run_git_diff_command(worktree_path, rel_path, is_untracked || !has_head)?;
        if output.contains(&0) {
            return Err(VcsError::BinaryFile(rel_path.to_string()));
        }
        String::from_utf8(output).map_err(|_| VcsError::BinaryFile(rel_path.to_string()))
    }

    pub fn commit_all(worktree_path: &Path, message: &str) -> Result<String, VcsError> {
        if message.trim().is_empty() {
            return Err(VcsError::EmptyCommitMessage);
        }
        open_repo(worktree_path)?;

        let mut add = Command::new("git");
        add.arg("-C").arg(worktree_path).args(["add", "-A"]);
        run_checked_command(add, "git", &[0])?;

        // Pass the commit message on stdin so messages starting with '-' cannot be parsed as flags.
        let mut child = Command::new("git")
            .arg("-C")
            .arg(worktree_path)
            .args(["commit", "-F", "-"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin.write_all(message.as_bytes())?;
        }
        let output = child.wait_with_output()?;
        if !output.status.success() {
            return Err(VcsError::CommandFailed {
                program: "git".into(),
                status: output.status.code(),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
            });
        }

        let repo = open_repo(worktree_path)?;
        let head = repo
            .head_id()
            .map_err(|err| VcsError::RepoOpen(format!("missing HEAD after commit: {err}")))?;
        Ok(head.to_string())
    }

    pub fn push_branch(
        worktree_path: &Path,
        remote: &str,
        branch: &str,
    ) -> Result<(), VcsError> {
        validate_remote_name(remote)?;
        validate_branch_name(branch)?;
        open_repo(worktree_path)?;

        let mut cmd = Command::new("git");
        cmd.arg("-C")
            .arg(worktree_path)
            .args(["push", "-u", "--", remote, branch]);
        run_checked_command(cmd, "git", &[0])?;
        Ok(())
    }

    pub fn create_pull_request(
        worktree_path: &Path,
        title: &str,
        body: &str,
        base: Option<&str>,
    ) -> Result<String, VcsError> {
        if title.trim().is_empty() {
            return Err(VcsError::EmptyPullRequestTitle);
        }
        if let Some(base_branch) = base {
            validate_branch_name(base_branch)?;
        }
        open_repo(worktree_path)?;

        let mut cmd = Command::new("gh");
        cmd.current_dir(worktree_path)
            .args(["pr", "create", "--title", title, "--body", body]);
        if let Some(base_branch) = base {
            cmd.args(["--base", base_branch]);
        }
        let stdout = run_checked_command(cmd, "gh", &[0])?;
        String::from_utf8(stdout)
            .map(|s| s.trim().to_string())
            .map_err(|err| VcsError::InvalidUtf8(err.to_string()))
    }
}

fn open_repo(path: &Path) -> Result<gix::Repository, VcsError> {
    gix::open(path).map_err(|err| VcsError::RepoOpen(format!("{}: {err}", path.display())))
}

fn current_branch_name(repo: &gix::Repository) -> Option<String> {
    let head_name = repo.head_name().ok().flatten()?;
    Some(head_name.shorten().to_str().ok()?.to_string())
}

fn validate_remote_name(remote: &str) -> Result<(), VcsError> {
    if remote.is_empty()
        || remote.starts_with('-')
        || remote
            .chars()
            .any(|c| c.is_ascii_control() || c.is_whitespace() || matches!(c, '/' | '\\'))
    {
        return Err(VcsError::InvalidRemote(remote.to_string()));
    }
    Ok(())
}

fn validate_branch_name(branch: &str) -> Result<(), VcsError> {
    if branch.is_empty()
        || branch.starts_with('-')
        || branch.starts_with('/')
        || branch.ends_with('/')
        || branch.starts_with('.')
        || branch.ends_with('.')
        || branch.contains("..")
        || branch.contains("//")
        || branch.contains("@{")
        || branch.chars().any(|c| {
            c.is_ascii_control()
                || c.is_whitespace()
                || matches!(c, '~' | '^' | ':' | '?' | '*' | '[' | '\\')
        })
    {
        return Err(VcsError::InvalidBranch(branch.to_string()));
    }
    for segment in branch.split('/') {
        if segment.is_empty() || segment.starts_with('.') || segment.ends_with(".lock") {
            return Err(VcsError::InvalidBranch(branch.to_string()));
        }
    }
    Ok(())
}

fn worktree_slug(branch: &str) -> String {
    let mut slug = String::new();
    for ch in branch.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            slug.push(ch);
        } else {
            slug.push('-');
        }
    }
    let trimmed = slug.trim_matches(|c| c == '-' || c == '.');
    let prefix: String = if trimmed.is_empty() {
        "wt".into()
    } else {
        trimmed.chars().take(48).collect()
    };
    let hash = blake3::hash(branch.as_bytes());
    let short_hex = &hash.to_hex()[..8];
    format!("{prefix}-{short_hex}")
}

fn validate_rel_path(canon_wt: &Path, rel_path: &str) -> Result<(), VcsError> {
    if rel_path.is_empty() || rel_path.starts_with('-') || rel_path.contains('\0') {
        return Err(VcsError::InvalidPath(rel_path.to_string()));
    }
    let rel = Path::new(rel_path);
    let mut components = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(part) => components.push(part),
            _ => return Err(VcsError::InvalidPath(rel_path.to_string())),
        }
    }
    if components.is_empty() {
        return Err(VcsError::InvalidPath(rel_path.to_string()));
    }

    let mut cur = canon_wt.to_path_buf();
    for (idx, part) in components.iter().enumerate() {
        cur.push(part);
        let is_last = idx + 1 == components.len();
        let meta = match std::fs::symlink_metadata(&cur) {
            Ok(meta) => meta,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => break,
            Err(err) => return Err(VcsError::Io(err)),
        };
        if meta.file_type().is_symlink() {
            if !is_last {
                return Err(VcsError::InvalidPath(format!(
                    "symlink ancestor rejected: {rel_path}"
                )));
            }
            let target = std::fs::canonicalize(&cur)
                .map_err(|_| VcsError::InvalidPath(rel_path.to_string()))?;
            if !target.starts_with(canon_wt) {
                return Err(VcsError::InvalidPath(format!(
                    "symlink escapes worktree: {rel_path}"
                )));
            }
        }
    }
    Ok(())
}

fn collect_changed_paths(repo: &gix::Repository) -> Result<BTreeMap<String, bool>, VcsError> {
    let mut tracked = BTreeSet::new();
    let mut untracked = BTreeSet::new();

    let platform = repo
        .status(gix::progress::Discard)
        .map_err(|err| VcsError::RepoOpen(format!("status init failed: {err}")))?
        .untracked_files(gix::status::UntrackedFiles::Files);
    let iter = platform
        .into_iter(Vec::new())
        .map_err(|err| VcsError::RepoOpen(format!("status walk failed: {err}")))?;

    for item in iter {
        let item = item.map_err(|err| VcsError::RepoOpen(format!("status entry failed: {err}")))?;
        match item {
            gix::status::Item::IndexWorktree(iw) => match iw {
                gix::status::index_worktree::Item::Modification { rela_path, .. } => {
                    tracked.insert(bstr_to_utf8(rela_path.as_bstr())?);
                }
                gix::status::index_worktree::Item::DirectoryContents { entry, .. } => {
                    if entry.status == gix::dir::entry::Status::Untracked
                        && entry.disk_kind != Some(gix::dir::entry::Kind::Directory)
                    {
                        untracked.insert(bstr_to_utf8(entry.rela_path.as_bstr())?);
                    }
                }
                gix::status::index_worktree::Item::Rewrite {
                    source,
                    dirwalk_entry,
                    ..
                } => {
                    tracked.insert(bstr_to_utf8(source.rela_path())?);
                    tracked.insert(bstr_to_utf8(dirwalk_entry.rela_path.as_bstr())?);
                }
            },
            gix::status::Item::TreeIndex(change) => {
                tracked.insert(bstr_to_utf8(change.location())?);
                if let gix::diff::index::Change::Rewrite {
                    source_location, ..
                } = change
                {
                    tracked.insert(bstr_to_utf8(source_location.as_bstr())?);
                }
            }
        }
    }

    let mut merged = BTreeMap::new();
    for path in untracked {
        merged.insert(path, true);
    }
    for path in tracked {
        merged.insert(path, false);
    }
    Ok(merged)
}

fn bstr_to_utf8(bytes: &gix::bstr::BStr) -> Result<String, VcsError> {
    std::str::from_utf8(bytes.as_ref())
        .map(str::to_string)
        .map_err(|err| VcsError::InvalidUtf8(err.to_string()))
}

fn is_path_in_index(repo: &gix::Repository, rel_path: &str) -> bool {
    repo.index()
        .ok()
        .and_then(|idx| idx.entry_by_path(rel_path.into()).map(|_| ()))
        .is_some()
}

fn build_diff_entry(
    worktree_path: &Path,
    canon_wt: &Path,
    head_tree: Option<&gix::Tree<'_>>,
    has_head: bool,
    rel_path: &str,
    is_untracked: bool,
) -> Result<DiffFileEntry, VcsError> {
    validate_rel_path(canon_wt, rel_path)?;
    let disk_path = canon_wt.join(rel_path);
    let disk_meta = std::fs::symlink_metadata(&disk_path).ok();
    let head_entry = head_tree
        .and_then(|tree| tree.lookup_entry_by_path(Path::new(rel_path)).ok().flatten());

    let disk_len = disk_meta.as_ref().map(|m| m.len());
    let head_len = head_entry
        .as_ref()
        .and_then(|e| e.object().ok())
        .map(|obj| obj.data.len() as u64);

    if file_or_blob_is_binary(&disk_path, disk_meta.is_some(), head_entry)? {
        return Ok(DiffFileEntry {
            path: rel_path.to_string(),
            added: 0,
            removed: 0,
            capped: true,
            binary: true,
            byte_len: disk_len.or(head_len).unwrap_or(0),
            patch: None,
        });
    }

    let stats = stream_git_diff_stats(worktree_path, rel_path, is_untracked || !has_head)?;
    if stats.binary {
        return Ok(DiffFileEntry {
            path: rel_path.to_string(),
            added: 0,
            removed: 0,
            capped: true,
            binary: true,
            byte_len: disk_len.or(head_len).unwrap_or(stats.byte_len),
            patch: None,
        });
    }

    let patch = if stats.capped {
        None
    } else {
        Some(
            String::from_utf8(stats.inline_bytes)
                .map_err(|_| VcsError::InvalidUtf8(rel_path.to_string()))?,
        )
    };
    Ok(DiffFileEntry {
        path: rel_path.to_string(),
        added: stats.added,
        removed: stats.removed,
        capped: stats.capped,
        binary: false,
        byte_len: stats.byte_len,
        patch,
    })
}

fn file_or_blob_is_binary(
    disk_path: &Path,
    disk_exists: bool,
    head_entry: Option<gix::object::tree::Entry<'_>>,
) -> Result<bool, VcsError> {
    if disk_exists {
        let meta = std::fs::symlink_metadata(disk_path)?;
        if meta.file_type().is_file() && stream_file_is_binary(disk_path)? {
            return Ok(true);
        }
    }
    if let Some(entry) = head_entry
        && let Ok(obj) = entry.object()
        && obj.kind == gix::object::Kind::Blob
        && bytes_are_binary(&obj.data)
    {
        return Ok(true);
    }
    Ok(false)
}

fn bytes_are_binary(data: &[u8]) -> bool {
    data.contains(&0) || std::str::from_utf8(data).is_err()
}

struct StreamUtf8Checker {
    pending: [u8; 4],
    pending_len: usize,
    invalid: bool,
}

impl StreamUtf8Checker {
    fn new() -> Self {
        Self {
            pending: [0; 4],
            pending_len: 0,
            invalid: false,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        if self.invalid {
            return;
        }
        if chunk.contains(&0) {
            self.invalid = true;
            return;
        }
        let mut combined;
        let slice = if self.pending_len > 0 {
            combined = Vec::with_capacity(self.pending_len + chunk.len());
            combined.extend_from_slice(&self.pending[..self.pending_len]);
            combined.extend_from_slice(chunk);
            self.pending_len = 0;
            combined.as_slice()
        } else {
            chunk
        };
        match std::str::from_utf8(slice) {
            Ok(_) => {}
            Err(err) => match err.error_len() {
                Some(_) => self.invalid = true,
                None => {
                    let rem = &slice[err.valid_up_to()..];
                    self.pending[..rem.len()].copy_from_slice(rem);
                    self.pending_len = rem.len();
                }
            },
        }
    }

    fn finish(&self) -> bool {
        self.invalid || self.pending_len != 0
    }
}

fn stream_file_is_binary(path: &Path) -> Result<bool, VcsError> {
    let mut file = File::open(path)?;
    let mut buf = [0u8; STREAM_CHUNK_BYTES];
    let mut checker = StreamUtf8Checker::new();
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        checker.push(&buf[..n]);
        if checker.invalid {
            return Ok(true);
        }
    }
    Ok(checker.finish())
}

struct DiffStreamStats {
    added: u32,
    removed: u32,
    byte_len: u64,
    capped: bool,
    binary: bool,
    inline_bytes: Vec<u8>,
}

fn git_diff_command(worktree_path: &Path, rel_path: &str, no_index: bool) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(worktree_path)
        .args(["-c", "core.quotepath=false", "diff", "--no-color", "--no-ext-diff", "--no-textconv"]);
    if no_index {
        cmd.args(["--no-index", "--", "/dev/null", rel_path]);
    } else {
        cmd.args(["HEAD", "--", rel_path]);
    }
    cmd
}

fn stream_git_diff_stats(
    worktree_path: &Path,
    rel_path: &str,
    no_index: bool,
) -> Result<DiffStreamStats, VcsError> {
    let mut child = git_diff_command(worktree_path, rel_path, no_index)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdout = child.stdout.take().expect("stdout piped");
    let stderr = child.stderr.take().expect("stderr piped");

    let mut stats = DiffStreamStats {
        added: 0,
        removed: 0,
        byte_len: 0,
        capped: false,
        binary: false,
        inline_bytes: Vec::new(),
    };
    let mut utf8 = StreamUtf8Checker::new();
    let mut in_hunk = false;
    let mut at_line_start = true;
    let mut line_prefix = [0u8; 3];
    let mut line_prefix_len = 0usize;

    let stderr_buf = std::thread::scope(|scope| -> Result<Vec<u8>, std::io::Error> {
        let stderr_handle = scope.spawn(move || read_capped_stderr(stderr));
        let mut buf = [0u8; STREAM_CHUNK_BYTES];
        loop {
            let n = stdout.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let chunk = &buf[..n];
            utf8.push(chunk);
            stats.byte_len += n as u64;
            if stats.byte_len > MAX_INLINE_PATCH_BYTES as u64 {
                if !stats.capped {
                    stats.capped = true;
                    stats.inline_bytes.clear();
                }
            } else if !stats.capped {
                stats.inline_bytes.extend_from_slice(chunk);
            }

            // Count +/- only after the first @@ header so file headers never skew stats.
            for &b in chunk {
                if at_line_start {
                    if in_hunk {
                        match b {
                            b'+' => stats.added = stats.added.saturating_add(1),
                            b'-' => stats.removed = stats.removed.saturating_add(1),
                            _ => {}
                        }
                        at_line_start = b == b'\n';
                    } else {
                        if line_prefix_len < 3 && b != b'\n' {
                            line_prefix[line_prefix_len] = b;
                            line_prefix_len += 1;
                        }
                        if line_prefix_len == 3 || b == b'\n' {
                            if line_prefix[..line_prefix_len] == *b"@@ " {
                                in_hunk = true;
                            }
                            at_line_start = b == b'\n';
                            line_prefix_len = 0;
                        }
                    }
                } else if b == b'\n' {
                    at_line_start = true;
                    line_prefix_len = 0;
                }
            }
        }
        stderr_handle.join().unwrap_or_else(|_| Ok(Vec::new()))
    })?;

    let status = child.wait()?;
    let code = status.code();
    let allowed = if no_index {
        matches!(code, Some(0 | 1))
    } else {
        code == Some(0)
    };
    if !allowed {
        return Err(VcsError::CommandFailed {
            program: "git".into(),
            status: code,
            stderr: String::from_utf8_lossy(&stderr_buf).trim().to_string(),
        });
    }

    stats.binary = utf8.finish();
    Ok(stats)
}

fn run_git_diff_command(
    worktree_path: &Path,
    rel_path: &str,
    no_index: bool,
) -> Result<Vec<u8>, VcsError> {
    let cmd = git_diff_command(worktree_path, rel_path, no_index);
    let allowed: &[i32] = if no_index { &[0, 1] } else { &[0] };
    run_checked_command(cmd, "git", allowed)
}

fn read_capped_stderr(mut stderr: impl Read) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = stderr.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let room = MAX_STDERR_CAPTURE_BYTES.saturating_sub(out.len());
        if room > 0 {
            out.extend_from_slice(&buf[..n.min(room)]);
        }
    }
    Ok(out)
}

fn run_checked_command(
    mut cmd: Command,
    program: &str,
    allowed_codes: &[i32],
) -> Result<Vec<u8>, VcsError> {
    let output = cmd.output()?;
    let code = output.status.code();
    if code.is_some_and(|c| allowed_codes.contains(&c)) {
        Ok(output.stdout)
    } else {
        Err(VcsError::CommandFailed {
            program: program.into(),
            status: code,
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn run_git(dir: &Path, args: &[&str]) {
        let output = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            output.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn init_seed_repo(dir: &Path) {
        run_git(dir, &["init", "-b", "main"]);
        run_git(dir, &["config", "user.name", "Test User"]);
        run_git(dir, &["config", "user.email", "test@example.com"]);
        std::fs::write(dir.join("README.md"), "seed\n").unwrap();
        std::fs::write(dir.join("tracked.rs"), "pub fn old() -> u32 { 0 }\n").unwrap();
        std::fs::write(dir.join("deleted.txt"), "remove me\n").unwrap();
        run_git(dir, &["add", "."]);
        run_git(dir, &["commit", "-m", "initial commit"]);
    }

    #[test]
    fn diff_snapshot_caps_files_over_256_kib_and_handles_binary_blobs() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());
        let wt =
            WorktreeManager::create_worktree(dir.path(), &dir.path().join(".wt"), "feat/cap")
                .unwrap();
        std::fs::write(wt.join("small.rs"), "pub fn ok() -> u32 { 1 }\n").unwrap();
        std::fs::write(wt.join("Cargo.lock"), "x".repeat(312 * 1024)).unwrap();
        std::fs::write(wt.join("icon.bin"), [0xff, 0x00, 0xfe, 0x80]).unwrap();

        let diffs = WorktreeManager::diff_snapshot(&wt).unwrap();
        let small = diffs.iter().find(|d| d.path == "small.rs").unwrap();
        assert!(
            !small.capped
                && !small.binary
                && small.patch.as_deref().unwrap().contains("+pub fn ok()")
        );
        assert_eq!(small.added, 1);
        assert_eq!(small.removed, 0);

        let huge = diffs.iter().find(|d| d.path == "Cargo.lock").unwrap();
        assert!(huge.capped && !huge.binary && huge.patch.is_none());
        assert!(huge.byte_len > MAX_INLINE_PATCH_BYTES as u64);
        assert_eq!(huge.added, 1);
        let expanded = WorktreeManager::expand_file_patch(&wt, "Cargo.lock").unwrap();
        assert!(expanded.len() > MAX_INLINE_PATCH_BYTES);

        let bin = diffs.iter().find(|d| d.path == "icon.bin").unwrap();
        assert!(bin.capped && bin.binary && bin.patch.is_none());
        assert!(matches!(
            WorktreeManager::expand_file_patch(&wt, "icon.bin"),
            Err(VcsError::BinaryFile(_))
        ));
    }

    #[test]
    fn diff_snapshot_includes_tracked_modifications_and_deletions_sorted_by_path() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());
        let wt =
            WorktreeManager::create_worktree(dir.path(), &dir.path().join(".wt"), "feat/tracked")
                .unwrap();
        std::fs::write(wt.join("tracked.rs"), "pub fn new_fn() -> u32 { 2 }\n").unwrap();
        std::fs::remove_file(wt.join("deleted.txt")).unwrap();
        std::fs::write(wt.join("alpha.txt"), "++not-a-header\n").unwrap();

        let diffs = WorktreeManager::diff_snapshot(&wt).unwrap();
        let paths: Vec<&str> = diffs.iter().map(|d| d.path.as_str()).collect();
        assert_eq!(paths, vec!["alpha.txt", "deleted.txt", "tracked.rs"]);

        let alpha = diffs.iter().find(|d| d.path == "alpha.txt").unwrap();
        assert_eq!(alpha.added, 1);
        assert_eq!(alpha.removed, 0);

        let tracked = diffs.iter().find(|d| d.path == "tracked.rs").unwrap();
        assert_eq!(tracked.added, 1);
        assert_eq!(tracked.removed, 1);
        assert!(tracked.patch.as_deref().unwrap().contains("+pub fn new_fn()"));

        let deleted = diffs.iter().find(|d| d.path == "deleted.txt").unwrap();
        assert_eq!(deleted.added, 0);
        assert_eq!(deleted.removed, 1);
        assert!(deleted.patch.as_deref().unwrap().contains("-remove me"));
        assert!(
            WorktreeManager::expand_file_patch(&wt, "deleted.txt")
                .unwrap()
                .contains("-remove me")
        );
    }

    #[test]
    fn create_worktree_validates_branch_and_handles_existing_branch() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());
        let wt_root = dir.path().join(".wt");

        for bad in [
            "",
            "-b",
            "--exec=id",
            "feat/../main",
            "a b",
            "bad\nname",
            "foo.lock",
            "a..b",
        ] {
            assert!(
                matches!(
                    WorktreeManager::create_worktree(dir.path(), &wt_root, bad),
                    Err(VcsError::InvalidBranch(_))
                ),
                "expected InvalidBranch for {bad:?}"
            );
        }

        let wt1 = WorktreeManager::create_worktree(dir.path(), &wt_root, "feat/one").unwrap();
        let wt1_again = WorktreeManager::create_worktree(dir.path(), &wt_root, "feat/one").unwrap();
        assert_eq!(wt1, wt1_again);

        run_git(dir.path(), &["branch", "feat/existing"]);
        let wt2 = WorktreeManager::create_worktree(dir.path(), &wt_root, "feat/existing").unwrap();
        assert!(wt2.exists());
        assert_ne!(wt1, wt2);

        let wt3 = WorktreeManager::create_worktree(dir.path(), &wt_root, "feat-one").unwrap();
        assert_ne!(wt1, wt3);
    }

    #[test]
    fn expand_file_patch_rejects_traversal_flags_and_escaping_symlinks() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());
        let outside = tempdir().unwrap();
        let secret = outside.path().join("secret.txt");
        std::fs::write(&secret, "top secret\n").unwrap();

        let wt =
            WorktreeManager::create_worktree(dir.path(), &dir.path().join(".wt"), "feat/sec")
                .unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&secret, wt.join("escape.txt")).unwrap();
            std::os::unix::fs::symlink(outside.path(), wt.join("escape_dir")).unwrap();
        }

        for bad in [
            "",
            "-u",
            "--no-index",
            "/etc/passwd",
            "../secret.txt",
            "a/../b",
            "a\0b",
        ] {
            assert!(
                matches!(
                    WorktreeManager::expand_file_patch(&wt, bad),
                    Err(VcsError::InvalidPath(_))
                ),
                "expected InvalidPath for {bad:?}"
            );
        }

        #[cfg(unix)]
        {
            assert!(matches!(
                WorktreeManager::expand_file_patch(&wt, "escape.txt"),
                Err(VcsError::InvalidPath(_))
            ));
            assert!(matches!(
                WorktreeManager::expand_file_patch(&wt, "escape_dir/secret.txt"),
                Err(VcsError::InvalidPath(_))
            ));
        }
    }

    #[test]
    fn commit_all_commits_changes_and_rejects_empty_message() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());
        let wt =
            WorktreeManager::create_worktree(dir.path(), &dir.path().join(".wt"), "feat/commit")
                .unwrap();
        std::fs::write(wt.join("new.rs"), "pub const X: u8 = 7;\n").unwrap();

        assert!(matches!(
            WorktreeManager::commit_all(&wt, "   "),
            Err(VcsError::EmptyCommitMessage)
        ));

        let sha = WorktreeManager::commit_all(&wt, "-not-a-flag commit").unwrap();
        assert_eq!(sha.len(), 40);
        assert!(sha.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(WorktreeManager::diff_snapshot(&wt).unwrap().is_empty());
    }

    #[test]
    fn push_and_pr_helpers_validate_arguments() {
        let dir = tempdir().unwrap();
        init_seed_repo(dir.path());

        assert!(matches!(
            WorktreeManager::push_branch(dir.path(), "-origin", "main"),
            Err(VcsError::InvalidRemote(_))
        ));
        assert!(matches!(
            WorktreeManager::push_branch(dir.path(), "origin", "--all"),
            Err(VcsError::InvalidBranch(_))
        ));
        assert!(matches!(
            WorktreeManager::create_pull_request(dir.path(), "  ", "body", None),
            Err(VcsError::EmptyPullRequestTitle)
        ));
        assert!(matches!(
            WorktreeManager::create_pull_request(dir.path(), "title", "body", Some("--base")),
            Err(VcsError::InvalidBranch(_))
        ));
    }
}
