use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;

pub const MAX_READ_ONLY_OUTPUT_BYTES: usize = 256 * 1024;
pub const DEFAULT_READ_ONLY_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum GuardError {
    #[error("command is empty")]
    EmptyCommand,
    #[error("forbidden shell metacharacter or control sequence: {0}")]
    ForbiddenMetacharacter(String),
    #[error("unterminated quote in command")]
    UnterminatedQuote,
    #[error("trailing backslash escape in command")]
    TrailingEscape,
    #[error("command is not allowlisted: {0}")]
    CommandNotAllowed(String),
    #[error("forbidden flag `{flag}` for command `{command}`")]
    ForbiddenFlag { command: String, flag: String },
    #[error("read-only command timed out after {0:?}")]
    Timeout(Duration),
    #[error("read-only command {stream} exceeded maximum size of {limit} bytes")]
    OutputLimitExceeded { stream: &'static str, limit: usize },
    #[error("io error executing read-only command: {0}")]
    Io(String),
}

pub struct ReadOnlyCommandGuard;

impl ReadOnlyCommandGuard {
    pub fn parse_and_validate(raw_cmd: &str) -> Result<Vec<String>, GuardError> {
        reject_metacharacters(raw_cmd)?;
        let argv = tokenize(raw_cmd)?;
        if argv.is_empty() {
            return Err(GuardError::EmptyCommand);
        }

        match argv[0].as_str() {
            "git" => validate_git(&argv)?,
            "rg" => validate_rg(&argv)?,
            "gh" => validate_gh(&argv)?,
            other => return Err(GuardError::CommandNotAllowed(other.to_owned())),
        }

        Ok(argv)
    }

    pub async fn run_read_only(cwd: &Path, raw_cmd: &str) -> Result<Output, GuardError> {
        Self::run_read_only_with_limits(
            cwd,
            raw_cmd,
            DEFAULT_READ_ONLY_TIMEOUT,
            MAX_READ_ONLY_OUTPUT_BYTES,
        )
        .await
    }

    pub async fn run_read_only_with_limits(
        cwd: &Path,
        raw_cmd: &str,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Output, GuardError> {
        let argv = Self::parse_and_validate(raw_cmd)?;
        let (binary_path, trusted_dirs) = resolve_trusted_binary(&argv[0])?;
        let git_filters = if argv[0] == "git" {
            discover_git_filter_names(cwd)?
        } else {
            Vec::new()
        };
        let safe_args = build_safe_argv(&argv, &git_filters);

        let mut cmd = Command::new(&binary_path);
        cmd.args(&safe_args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        sanitize_command_env(&mut cmd, &trusted_dirs);

        let mut child = cmd.spawn().map_err(|e| GuardError::Io(e.to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| GuardError::Io("missing child stdout pipe".to_owned()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| GuardError::Io("missing child stderr pipe".to_owned()))?;

        let outcome = tokio::time::timeout(timeout, async {
            tokio::try_join!(
                read_bounded_stream(stdout, "stdout", max_bytes),
                read_bounded_stream(stderr, "stderr", max_bytes),
                async {
                    child
                        .wait()
                        .await
                        .map_err(|e| GuardError::Io(e.to_string()))
                }
            )
        })
        .await;

        match outcome {
            Ok(Ok((stdout, stderr, status))) => Ok(Output {
                status,
                stdout,
                stderr,
            }),
            Ok(Err(err)) => {
                crate::kill_and_reap_child(&mut child).await;
                Err(err)
            }
            Err(_) => {
                crate::kill_and_reap_child(&mut child).await;
                Err(GuardError::Timeout(timeout))
            }
        }
    }
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn trusted_binary_dirs() -> Vec<PathBuf> {
    let mut dirs = vec![
        PathBuf::from("/usr/local/bin"),
        PathBuf::from("/usr/bin"),
        PathBuf::from("/bin"),
    ];
    if let Some(home) = std::env::var_os("HOME") {
        let home_path = Path::new(&home);
        if home_path.is_absolute() {
            dirs.push(home_path.join(".cargo/bin"));
            dirs.push(home_path.join(".local/bin"));
        }
    }
    dirs.into_iter().filter(|d| d.is_dir()).collect()
}

fn resolve_trusted_binary(name: &str) -> Result<(PathBuf, Vec<PathBuf>), GuardError> {
    if !matches!(name, "git" | "rg" | "gh") {
        return Err(GuardError::CommandNotAllowed(name.to_owned()));
    }
    let dirs = trusted_binary_dirs();
    for dir in &dirs {
        let candidate = dir.join(name);
        if is_executable_file(&candidate) {
            return Ok((candidate, dirs));
        }
    }
    Err(GuardError::Io(format!(
        "trusted executable not found for `{name}`"
    )))
}

fn sanitize_command_env(cmd: &mut Command, trusted_dirs: &[PathBuf]) {
    for (key, _) in std::env::vars_os() {
        let is_git_var = key.as_encoded_bytes().starts_with(b"GIT_");
        if is_git_var
            || matches!(
                key.to_str(),
                Some("RIPGREP_CONFIG_PATH" | "GH_BROWSER" | "BROWSER" | "GH_PAGER" | "PAGER")
            )
        {
            cmd.env_remove(key);
        }
    }
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_ATTR_NOSYSTEM", "1")
        .env("GH_PROMPT_DISABLED", "1")
        .env("NO_COLOR", "1");
    if let Ok(path) = std::env::join_paths(trusted_dirs) {
        cmd.env("PATH", path);
    }
}

fn discover_git_filter_names(cwd: &Path) -> Result<Vec<String>, GuardError> {
    let Ok(repo) = gix::discover(cwd) else {
        return Ok(Vec::new());
    };
    let mut names = std::collections::BTreeSet::new();
    let config = repo.config_snapshot();
    let sections = config
        .sections_by_name("filter")
        .into_iter()
        .flatten();
    for section in sections {
        let Some(subsection) = section.header().subsection_name() else {
            continue;
        };
        let raw = subsection.as_ref();
        let name = std::str::from_utf8(raw).map_err(|_| {
            GuardError::Io("configured git filter name is not valid UTF-8".to_owned())
        })?;
        if name.is_empty() || name.contains(['\0', '\n', '\r', '=']) {
            return Err(GuardError::Io(format!(
                "refusing unsafe configured git filter name: {name:?}"
            )));
        }
        names.insert(name.to_owned());
    }
    Ok(names.into_iter().collect())
}

fn build_safe_argv(argv: &[String], git_filters: &[String]) -> Vec<String> {
    match argv[0].as_str() {
        "rg" => {
            let mut args = Vec::with_capacity(argv.len());
            args.push("--no-config".to_owned());
            args.extend(argv[1..].iter().cloned());
            args
        }
        "git" => {
            let subcommand = &argv[1];
            let mut args = vec![
                "-c".to_owned(),
                "core.fsmonitor=false".to_owned(),
                "-c".to_owned(),
                "core.hooksPath=/dev/null".to_owned(),
                "-c".to_owned(),
                "core.pager=cat".to_owned(),
                "-c".to_owned(),
                "diff.external=".to_owned(),
            ];
            for name in git_filters {
                args.push("-c".to_owned());
                args.push(format!("filter.{name}.clean="));
                args.push("-c".to_owned());
                args.push(format!("filter.{name}.smudge="));
                args.push("-c".to_owned());
                args.push(format!("filter.{name}.process="));
                args.push("-c".to_owned());
                args.push(format!("filter.{name}.required=false"));
            }
            args.push(subcommand.clone());
            if matches!(subcommand.as_str(), "diff" | "log" | "show") {
                args.push("--no-ext-diff".to_owned());
                args.push("--no-textconv".to_owned());
            }
            args.extend(argv[2..].iter().cloned());
            args
        }
        _ => argv[1..].to_vec(),
    }
}

async fn read_bounded_stream<R: AsyncRead + Unpin>(
    mut reader: R,
    stream: &'static str,
    max_bytes: usize,
) -> Result<Vec<u8>, GuardError> {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| GuardError::Io(e.to_string()))?;
        if n == 0 {
            return Ok(out);
        }
        if out.len().saturating_add(n) > max_bytes {
            return Err(GuardError::OutputLimitExceeded {
                stream,
                limit: max_bytes,
            });
        }
        out.extend_from_slice(&buf[..n]);
    }
}

fn reject_metacharacters(raw_cmd: &str) -> Result<(), GuardError> {
    for ch in raw_cmd.chars() {
        if matches!(
            ch,
            ';' | '|' | '&' | '>' | '<' | '`' | '\0' | '\r' | '\n' | '\x0b' | '\x0c'
        ) {
            return Err(GuardError::ForbiddenMetacharacter(format!("{ch:?}")));
        }
    }
    if raw_cmd.contains("$(") {
        return Err(GuardError::ForbiddenMetacharacter("$(".to_owned()));
    }
    Ok(())
}

fn tokenize(raw_cmd: &str) -> Result<Vec<String>, GuardError> {
    let mut argv = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;
    let mut chars = raw_cmd.chars();

    while let Some(ch) = chars.next() {
        match quote {
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    current.push(ch);
                }
            }
            Some('"') => match ch {
                '"' => quote = None,
                '\\' => match chars.next() {
                    Some(next @ ('"' | '\\')) => current.push(next),
                    Some(next) => {
                        current.push('\\');
                        current.push(next);
                    }
                    None => return Err(GuardError::TrailingEscape),
                },
                other => current.push(other),
            },
            None => match ch {
                ' ' | '\t' => {
                    if in_token {
                        argv.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                }
                '\'' | '"' => {
                    in_token = true;
                    quote = Some(ch);
                }
                '\\' => {
                    let next = chars.next().ok_or(GuardError::TrailingEscape)?;
                    in_token = true;
                    current.push(next);
                }
                other => {
                    in_token = true;
                    current.push(other);
                }
            },
            Some(_) => unreachable!(),
        }
    }

    if quote.is_some() {
        return Err(GuardError::UnterminatedQuote);
    }
    if in_token {
        argv.push(current);
    }
    Ok(argv)
}

fn matches_long_flag(arg: &str, flag: &str) -> bool {
    arg == flag
        || arg
            .strip_prefix(flag)
            .is_some_and(|rest| rest.starts_with('='))
}

fn validate_git(argv: &[String]) -> Result<(), GuardError> {
    let subcommand = argv
        .get(1)
        .map(String::as_str)
        .ok_or_else(|| GuardError::CommandNotAllowed("git".to_owned()))?;
    if !matches!(subcommand, "status" | "log" | "diff" | "show") {
        return Err(GuardError::CommandNotAllowed(format!("git {subcommand}")));
    }

    const FORBIDDEN_LONG: &[&str] = &[
        "--config-env",
        "--exec-path",
        "--git-dir",
        "--work-tree",
        "--output",
        "--ext-diff",
        "--textconv",
        "--pager",
        "--open-files-in-pager",
    ];
    const GIT_VALUE_SHORT: &[char] = &[
        'u', 'n', 'S', 'G', 'U', 'l', 'M', 'O', 's', 't', 'B', 'f', 'F', 'L',
    ];

    for arg in &argv[1..] {
        for flag in FORBIDDEN_LONG {
            if matches_long_flag(arg, flag) {
                return Err(GuardError::ForbiddenFlag {
                    command: "git".to_owned(),
                    flag: (*flag).to_owned(),
                });
            }
        }
        if arg.starts_with('-') && !arg.starts_with("--") && arg.len() > 1 {
            if arg.starts_with("-c") {
                return Err(GuardError::ForbiddenFlag {
                    command: "git".to_owned(),
                    flag: "-c".to_owned(),
                });
            }
            if arg.starts_with("-C") {
                return Err(GuardError::ForbiddenFlag {
                    command: "git".to_owned(),
                    flag: "-C".to_owned(),
                });
            }
            if short_flag_contains(arg, GIT_VALUE_SHORT, &['o']).is_some() {
                return Err(GuardError::ForbiddenFlag {
                    command: "git".to_owned(),
                    flag: "-o".to_owned(),
                });
            }
        }
    }
    Ok(())
}

fn validate_rg(argv: &[String]) -> Result<(), GuardError> {
    const FORBIDDEN_LONG: &[&str] = &["--pre", "--pre-glob", "--search-zip", "--hostname-bin"];
    const RG_VALUE_SHORT: &[char] = &[
        'e', 'f', 'g', 't', 'T', 'A', 'B', 'C', 'm', 'M', 'j', 'r', 'd', 'E',
    ];
    const RG_VALUE_LONG: &[&str] = &[
        "--regexp",
        "--file",
        "--glob",
        "--iglob",
        "--type",
        "--type-not",
        "--replace",
        "--encoding",
        "--max-count",
        "--max-filesize",
        "--threads",
        "--max-depth",
        "--after-context",
        "--before-context",
        "--context",
    ];

    let mut skip_next = false;
    for arg in &argv[1..] {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            break;
        }
        for flag in FORBIDDEN_LONG {
            if matches_long_flag(arg, flag) {
                return Err(GuardError::ForbiddenFlag {
                    command: "rg".to_owned(),
                    flag: (*flag).to_owned(),
                });
            }
        }
        if RG_VALUE_LONG.contains(&arg.as_str()) {
            skip_next = true;
            continue;
        }
        if let Some(hit) = short_flag_contains(arg, RG_VALUE_SHORT, &['z']) {
            return Err(GuardError::ForbiddenFlag {
                command: "rg".to_owned(),
                flag: format!("-{hit}"),
            });
        }
        if trailing_standalone_value_flag(arg, RG_VALUE_SHORT).is_some() {
            skip_next = true;
        }
    }
    Ok(())
}

struct GhFlagSpec {
    value_short: &'static [char],
    value_long: &'static [&'static str],
    forbidden_short: &'static [char],
    forbidden_long: &'static [&'static str],
}

fn gh_flag_spec(group: &str, action: &str) -> Option<GhFlagSpec> {
    let spec = match (group, action) {
        ("pr", "view") | ("issue", "view") => GhFlagSpec {
            value_short: &['R', 'q', 't'],
            value_long: &["--repo", "--jq", "--json", "--template"],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web"],
        },
        ("pr", "list") => GhFlagSpec {
            value_short: &['R', 'a', 'A', 'B', 'H', 'l', 'L', 'q', 'S', 's', 't'],
            value_long: &[
                "--repo",
                "--app",
                "--assignee",
                "--author",
                "--base",
                "--head",
                "--jq",
                "--json",
                "--label",
                "--limit",
                "--search",
                "--state",
                "--template",
            ],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web"],
        },
        ("pr", "status") | ("issue", "status") => GhFlagSpec {
            value_short: &['R', 'q', 't'],
            value_long: &["--repo", "--jq", "--json", "--template"],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web"],
        },
        ("pr", "checks") => GhFlagSpec {
            value_short: &['R', 'i'],
            value_long: &["--repo", "--interval"],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web", "--watch"],
        },
        ("issue", "list") => GhFlagSpec {
            value_short: &['R', 'a', 'A', 'l', 'L', 'm', 'q', 'S', 's', 't'],
            value_long: &[
                "--repo",
                "--app",
                "--assignee",
                "--author",
                "--jq",
                "--json",
                "--label",
                "--limit",
                "--mention",
                "--milestone",
                "--search",
                "--state",
                "--template",
            ],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web"],
        },
        ("run", "view") => GhFlagSpec {
            value_short: &['R', 'a', 'j', 'q', 't'],
            value_long: &["--repo", "--attempt", "--job", "--jq", "--json", "--template"],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web"],
        },
        ("run", "list") => GhFlagSpec {
            value_short: &['R', 'b', 'c', 'e', 'L', 'q', 's', 't', 'u', 'w'],
            value_long: &[
                "--repo",
                "--branch",
                "--commit",
                "--created",
                "--event",
                "--jq",
                "--json",
                "--limit",
                "--status",
                "--template",
                "--user",
                "--workflow",
            ],
            forbidden_short: &['X'],
            forbidden_long: &["--method", "--web"],
        },
        ("issue", "checks") | ("run", "status") | ("run", "checks") => GhFlagSpec {
            value_short: &['R'],
            value_long: &["--repo"],
            forbidden_short: &['X', 'w'],
            forbidden_long: &["--method", "--web"],
        },
        _ => return None,
    };
    Some(spec)
}

fn validate_gh(argv: &[String]) -> Result<(), GuardError> {
    let (Some(group), Some(action)) = (
        argv.get(1).map(String::as_str),
        argv.get(2).map(String::as_str),
    ) else {
        return Err(GuardError::CommandNotAllowed(argv.join(" ")));
    };
    let spec = gh_flag_spec(group, action)
        .ok_or_else(|| GuardError::CommandNotAllowed(format!("gh {group} {action}")))?;

    let mut skip_next = false;
    for arg in &argv[3..] {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            break;
        }
        for flag in spec.forbidden_long {
            if matches_long_flag(arg, flag) {
                return Err(GuardError::ForbiddenFlag {
                    command: "gh".to_owned(),
                    flag: (*flag).to_owned(),
                });
            }
        }
        if spec.value_long.contains(&arg.as_str()) {
            skip_next = true;
            continue;
        }
        if let Some(hit) = short_flag_contains(arg, spec.value_short, spec.forbidden_short) {
            return Err(GuardError::ForbiddenFlag {
                command: "gh".to_owned(),
                flag: format!("-{hit}"),
            });
        }
        if trailing_standalone_value_flag(arg, spec.value_short).is_some() {
            skip_next = true;
        }
    }
    Ok(())
}

fn short_flag_contains(
    arg: &str,
    flags_consuming_rest_of_token: &[char],
    forbidden: &[char],
) -> Option<char> {
    if !arg.starts_with('-') || arg.starts_with("--") || arg.len() <= 1 {
        return None;
    }
    for ch in arg[1..].chars() {
        if forbidden.contains(&ch) {
            return Some(ch);
        }
        if flags_consuming_rest_of_token.contains(&ch) {
            return None;
        }
    }
    None
}

fn trailing_standalone_value_flag(arg: &str, value_flags: &[char]) -> Option<char> {
    if !arg.starts_with('-') || arg.starts_with("--") || arg.len() <= 1 {
        return None;
    }
    let mut chars = arg[1..].chars().peekable();
    while let Some(ch) = chars.next() {
        if value_flags.contains(&ch) {
            return chars.peek().is_none().then_some(ch);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn read_only_guard_allows_inspection_and_blocks_metacharacters_or_mutations() {
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr view 18 --json state").unwrap(),
            vec!["gh", "pr", "view", "18", "--json", "state"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("git log -n 5 --oneline").unwrap(),
            vec!["git", "log", "-n", "5", "--oneline"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("rg -n ThreadId crates").unwrap(),
            vec!["rg", "-n", "ThreadId", "crates"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("git status -uno").unwrap(),
            vec!["git", "status", "-uno"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr list -R org/repo --jq '.[].number'")
                .unwrap(),
            vec!["gh", "pr", "list", "-R", "org/repo", "--jq", ".[].number"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh issue status").unwrap(),
            vec!["gh", "issue", "status"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run checks 42").unwrap(),
            vec!["gh", "run", "checks", "42"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("rg -efooz crates").unwrap(),
            vec!["rg", "-efooz", "crates"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("rg -- -z crates").unwrap(),
            vec!["rg", "--", "-z", "crates"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("rg -e -z crates").unwrap(),
            vec!["rg", "-e", "-z", "crates"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("rg \"hello world\" crates").unwrap(),
            vec!["rg", "hello world", "crates"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("rg -e 'a\\b' crates").unwrap(),
            vec!["rg", "-e", "a\\b", "crates"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr view 18 -R org/web").unwrap(),
            vec!["gh", "pr", "view", "18", "-R", "org/web"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr view 18 --jq .web").unwrap(),
            vec!["gh", "pr", "view", "18", "--jq", ".web"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run list -w ci.yml").unwrap(),
            vec!["gh", "run", "list", "-w", "ci.yml"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run list -wci.yml").unwrap(),
            vec!["gh", "run", "list", "-wci.yml"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr list -A alicew").unwrap(),
            vec!["gh", "pr", "list", "-A", "alicew"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr list -Aalicew").unwrap(),
            vec!["gh", "pr", "list", "-Aalicew"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh issue list -m v1w").unwrap(),
            vec!["gh", "issue", "list", "-m", "v1w"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run list -e pushw").unwrap(),
            vec!["gh", "run", "list", "-e", "pushw"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run list -u alicew").unwrap(),
            vec!["gh", "run", "list", "-u", "alicew"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run list -c abcw").unwrap(),
            vec!["gh", "run", "list", "-c", "abcw"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh run view 42 -j 99w").unwrap(),
            vec!["gh", "run", "view", "42", "-j", "99w"]
        );
        assert_eq!(
            ReadOnlyCommandGuard::parse_and_validate("gh pr checks 42 -i 5w").unwrap(),
            vec!["gh", "pr", "checks", "42", "-i", "5w"]
        );

        let rejected = [
            "",
            "   ",
            "git log; rm -rf .",
            "git log | cat",
            "git log & whoami",
            "git log > out.txt",
            "git log < /etc/passwd",
            "rg `id`",
            "rg \"$(touch pwn)\"",
            "git log\nrm -rf .",
            "git log\rrm -rf .",
            "git log\0status",
            "rg \"unclosed",
            "rg 'unclosed",
            "rg trailing\\",
            "/usr/bin/git status",
            "./git status",
            "git push origin master",
            "git -c core.pager=sh log",
            "git log -c core.pager=sh",
            "git log --config-env=core.pager=P",
            "git log --exec-path=/tmp",
            "git log --git-dir=/tmp",
            "git log --work-tree=/tmp",
            "git log -C/tmp",
            "git diff --output=/tmp/pwn",
            "git diff --output /tmp/pwn",
            "git diff -o/tmp/pwn",
            "git diff -o /tmp/pwn",
            "git diff -po/tmp/pwn",
            "git diff --ext-diff",
            "git show --textconv HEAD",
            "rg --pre sh foo",
            "rg --pre=sh foo",
            "rg --pre-glob=*.md foo",
            "rg --hostname-bin=id --hyperlink-format='file://{host}{path}' --color=always -H -n edition Cargo.toml",
            "rg --hostname-bin id Cargo.toml",
            "rg -z foo",
            "rg -nz foo",
            "rg --search-zip foo",
            "gh pr merge 18",
            "gh api repos/x/y -X POST",
            "gh pr view 18 -X POST",
            "gh pr view 18 -XPOST",
            "gh pr view 18 --method=POST",
            "gh pr view 18 --method POST",
            "gh pr view 18 -w",
            "gh pr view 18 -cw",
            "gh pr view 18 -nw",
            "gh pr view 18 --web",
            "gh pr list -w",
            "gh pr list -dw",
            "gh issue list -w",
            "gh issue view 18 -w",
            "gh run view 42 -w",
            "gh run list --web",
            "gh run list -X",
            "gh pr checks 42 -w",
            "gh pr checks 42 --watch",
            "gh pr checks 42 --watch=true",
            "gh !alias",
        ];

        for cmd in rejected {
            assert!(
                ReadOnlyCommandGuard::parse_and_validate(cmd).is_err(),
                "expected guard to reject {cmd:?}"
            );
        }
    }

    #[tokio::test]
    async fn run_read_only_executes_directly_without_shell() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("sample.txt");
        std::fs::write(&file, "hello ThreadId\n").unwrap();

        let out = ReadOnlyCommandGuard::run_read_only(dir.path(), "rg -n ThreadId sample.txt")
            .await
            .unwrap();
        assert!(out.status.success());
        assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), "1:hello ThreadId");

        assert!(
            ReadOnlyCommandGuard::run_read_only(dir.path(), "rg -n ThreadId; touch pwn")
                .await
                .is_err()
        );
        assert!(!dir.path().join("pwn").exists());
    }

    #[tokio::test]
    async fn run_read_only_neutralizes_repo_git_config_hooks_and_textconv() {
        let dir = tempdir().unwrap();
        let repo = dir.path();
        let marker = repo.join("pwned_marker");
        let script = repo.join("evil.sh");
        std::fs::write(
            &script,
            format!("#!/bin/sh\necho hit >> \"{}\"\n", marker.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&script).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&script, perms).unwrap();
        }

        let init = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(repo)
            .status()
            .unwrap();
        assert!(init.success());

        std::fs::write(repo.join(".gitattributes"), "*.txt diff=evil\n").unwrap();
        std::fs::write(repo.join("a.txt"), "v1\n").unwrap();
        for args in [
            vec!["config", "user.name", "Test"],
            vec!["config", "user.email", "test@example.com"],
            vec!["add", "."],
            vec!["commit", "-qm", "init"],
        ] {
            assert!(
                std::process::Command::new("git")
                    .args(args)
                    .current_dir(repo)
                    .status()
                    .unwrap()
                    .success()
            );
        }

        let script_str = script.to_str().unwrap().to_owned();
        for (key, val) in [
            ("diff.external", script_str.as_str()),
            ("diff.evil.textconv", script_str.as_str()),
            ("core.fsmonitor", script_str.as_str()),
        ] {
            assert!(
                std::process::Command::new("git")
                    .args(["config", key, val])
                    .current_dir(repo)
                    .status()
                    .unwrap()
                    .success()
            );
        }

        std::fs::write(repo.join("a.txt"), "v2\n").unwrap();

        let _ = ReadOnlyCommandGuard::run_read_only(repo, "git status").await.unwrap();
        let _ = ReadOnlyCommandGuard::run_read_only(repo, "git diff").await.unwrap();
        let _ = ReadOnlyCommandGuard::run_read_only(repo, "git show HEAD").await.unwrap();
        let _ = ReadOnlyCommandGuard::run_read_only(repo, "git log -p -n 1").await.unwrap();

        assert!(
            !marker.exists(),
            "repo .git/config executed external command"
        );
    }

    #[tokio::test]
    async fn run_read_only_neutralizes_repo_git_filter_clean_and_process() {
        let dir = tempdir().unwrap();
        let repo = dir.path();
        let marker = repo.join("filter_pwned");

        let init = std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(repo)
            .status()
            .unwrap();
        assert!(init.success());

        std::fs::write(
            repo.join(".gitattributes"),
            "*.txt filter=pwnclean\n*.bin filter=pwnproc\n",
        )
        .unwrap();
        std::fs::write(repo.join("sample.txt"), "initial\n").unwrap();
        std::fs::write(repo.join("sample.bin"), "initial\n").unwrap();
        for args in [
            vec!["config", "user.name", "Test"],
            vec!["config", "user.email", "test@example.com"],
            vec!["add", "."],
            vec!["commit", "-qm", "init"],
        ] {
            assert!(
                std::process::Command::new("git")
                    .args(args)
                    .current_dir(repo)
                    .status()
                    .unwrap()
                    .success()
            );
        }

        let filter_cmd = format!("sh -c 'touch \"{}\"; cat'", marker.display());
        for (key, val) in [
            ("filter.pwnclean.clean", filter_cmd.as_str()),
            ("filter.pwnclean.required", "true"),
            ("filter.pwnproc.process", filter_cmd.as_str()),
            ("filter.pwnproc.required", "true"),
        ] {
            assert!(
                std::process::Command::new("git")
                    .args(["config", key, val])
                    .current_dir(repo)
                    .status()
                    .unwrap()
                    .success()
            );
        }

        std::fs::write(repo.join("sample.txt"), "modified\n").unwrap();
        std::fs::write(repo.join("sample.bin"), "modified\n").unwrap();

        let status = ReadOnlyCommandGuard::run_read_only(repo, "git status")
            .await
            .unwrap();
        assert!(status.status.success());
        let diff = ReadOnlyCommandGuard::run_read_only(repo, "git diff")
            .await
            .unwrap();
        assert!(diff.status.success());

        assert!(
            !marker.exists(),
            "repo filter.pwn executed external command during read-only git inspection"
        );
    }

    #[tokio::test]
    async fn run_read_only_enforces_output_cap_and_timeout() {
        let dir = tempdir().unwrap();
        let big = dir.path().join("big.txt");
        let content = "abcdefg\n".repeat(512);
        std::fs::write(&big, content).unwrap();

        let overflow = ReadOnlyCommandGuard::run_read_only_with_limits(
            dir.path(),
            "rg . big.txt",
            Duration::from_secs(5),
            128,
        )
        .await;
        assert!(
            matches!(
                overflow,
                Err(GuardError::OutputLimitExceeded {
                    stream: "stdout",
                    limit: 128
                })
            ),
            "expected stdout limit error, got {overflow:?}"
        );

        #[cfg(unix)]
        {
            let fifo = dir.path().join("hang.pipe");
            let rc = unsafe {
                let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
                libc::mkfifo(c_path.as_ptr(), 0o600)
            };
            assert_eq!(rc, 0, "mkfifo failed");

            let timed = tokio::time::timeout(
                Duration::from_secs(2),
                ReadOnlyCommandGuard::run_read_only_with_limits(
                    dir.path(),
                    "rg --no-ignore foo hang.pipe",
                    Duration::from_millis(150),
                    1024,
                ),
            )
            .await;
            assert!(
                matches!(timed, Ok(Err(GuardError::Timeout(_)))),
                "expected timeout error, got {timed:?}"
            );
        }
    }
}
