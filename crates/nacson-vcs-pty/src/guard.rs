use std::path::Path;
use std::process::{Output, Stdio};

use thiserror::Error;
use tokio::process::Command;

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
        let argv = Self::parse_and_validate(raw_cmd)?;
        Command::new(&argv[0])
            .args(&argv[1..])
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output()
            .await
            .map_err(|e| GuardError::Io(e.to_string()))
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
    const FORBIDDEN_LONG: &[&str] = &["--pre", "--pre-glob", "--search-zip"];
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

fn validate_gh(argv: &[String]) -> Result<(), GuardError> {
    let (Some(group), Some(action)) = (
        argv.get(1).map(String::as_str),
        argv.get(2).map(String::as_str),
    ) else {
        return Err(GuardError::CommandNotAllowed(argv.join(" ")));
    };
    if !matches!(group, "pr" | "issue" | "run")
        || !matches!(action, "view" | "list" | "status" | "checks")
    {
        return Err(GuardError::CommandNotAllowed(format!("gh {group} {action}")));
    }

    const FORBIDDEN_LONG: &[&str] = &["--method", "--web"];
    const GH_VALUE_SHORT: &[char] = &['R', 'q', 't', 'L', 's', 'a', 'l', 'S', 'B', 'H', 'F', 'f', 'b'];
    const GH_VALUE_LONG: &[&str] = &[
        "--repo",
        "--jq",
        "--template",
        "--limit",
        "--state",
        "--assignee",
        "--label",
        "--search",
        "--base",
        "--head",
        "--json",
    ];

    let mut skip_next = false;
    for arg in &argv[3..] {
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
                    command: "gh".to_owned(),
                    flag: (*flag).to_owned(),
                });
            }
        }
        if GH_VALUE_LONG.contains(&arg.as_str()) {
            skip_next = true;
            continue;
        }
        if let Some(hit) = short_flag_contains(arg, GH_VALUE_SHORT, &['X', 'w']) {
            return Err(GuardError::ForbiddenFlag {
                command: "gh".to_owned(),
                flag: format!("-{hit}"),
            });
        }
        if trailing_standalone_value_flag(arg, GH_VALUE_SHORT).is_some() {
            skip_next = true;
        }
    }
    Ok(())
}

fn short_flag_contains(arg: &str, value_flags: &[char], forbidden: &[char]) -> Option<char> {
    if !arg.starts_with('-') || arg.starts_with("--") || arg.len() <= 1 {
        return None;
    }
    for ch in arg[1..].chars() {
        if forbidden.contains(&ch) {
            return Some(ch);
        }
        // Remaining characters in this token are the flag's argument, not bundled flags.
        if value_flags.contains(&ch) {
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
            "gh pr view 18 -nw",
            "gh pr view 18 --web",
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
}
