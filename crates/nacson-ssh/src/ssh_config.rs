use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::SshError;

pub const DEFAULT_SSH_COMMAND_TIMEOUT: Duration = Duration::from_millis(60_000);
pub const MAX_SSH_STDOUT_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_SSH_STDERR_BYTES: usize = 64 * 1024;
pub const MAX_SSH_STDERR_CHARS: usize = 4_000;
pub const MAX_INCLUDE_DEPTH: usize = 16;
const READER_JOIN_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedSshHost {
    pub alias: String,
    pub hostname: String,
    pub user: Option<String>,
    pub port: u16,
    pub identity_files: Vec<String>,
    pub proxy_jump: Option<String>,
    pub control_path: Option<String>,
    pub raw_fields: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SshHostSource {
    Config,
    KnownHosts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredSshHost {
    pub alias: String,
    pub hostname: Option<String>,
    pub user: Option<String>,
    pub port: Option<u16>,
    pub identity_files: Vec<String>,
    pub source: SshHostSource,
}

struct ConfigSection {
    is_global: bool,
    ignored: bool,
    patterns: Vec<String>,
    hostname: Option<String>,
    user: Option<String>,
    port: Option<u16>,
    identity_files: Vec<String>,
}

impl ConfigSection {
    fn global() -> Self {
        Self {
            is_global: true,
            ignored: false,
            patterns: Vec::new(),
            hostname: None,
            user: None,
            port: None,
            identity_files: Vec::new(),
        }
    }

    fn host(patterns: Vec<String>) -> Self {
        Self {
            is_global: false,
            ignored: false,
            patterns,
            hostname: None,
            user: None,
            port: None,
            identity_files: Vec::new(),
        }
    }

    fn ignored() -> Self {
        Self {
            is_global: false,
            ignored: true,
            patterns: Vec::new(),
            hostname: None,
            user: None,
            port: None,
            identity_files: Vec::new(),
        }
    }
}

pub fn validate_ssh_alias(alias: &str) -> Result<(), SshError> {
    if alias.is_empty()
        || alias.starts_with('-')
        || alias.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(SshError::InvalidAlias(alias.to_owned()));
    }
    Ok(())
}

pub fn preserve_stderr_tail(stderr: &str, max_chars: usize) -> String {
    if max_chars == 0 || stderr.is_empty() {
        return String::new();
    }
    match stderr.char_indices().rev().nth(max_chars - 1) {
        Some((idx, _)) => stderr[idx..].to_owned(),
        None => stderr.to_owned(),
    }
}

pub fn split_ssh_config_tokens(line: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut chars = line.chars().peekable();
    let mut reading_keyword = true;

    loop {
        while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
            chars.next();
        }
        if !reading_keyword && matches!(chars.peek(), Some('=')) && tokens.len() == 1 {
            chars.next();
            while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
                chars.next();
            }
        }
        match chars.peek() {
            None | Some('#') => break,
            Some(_) => {}
        }

        let mut token = String::new();
        let mut quote: Option<char> = None;

        while let Some(ch) = chars.next() {
            match quote {
                None => {
                    if ch.is_whitespace() || (reading_keyword && ch == '=') {
                        if reading_keyword && ch == '=' {
                            while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
                                chars.next();
                            }
                        }
                        break;
                    }
                    match ch {
                        '"' | '\'' => quote = Some(ch),
                        '\\' => {
                            if let Some(escaped) = chars.next() {
                                token.push(escaped);
                            }
                        }
                        _ => token.push(ch),
                    }
                }
                Some(q) => match ch {
                    c if c == q => quote = None,
                    '\\' => match chars.peek().copied() {
                        Some(next @ ('\\' | '"' | '\'')) => {
                            chars.next();
                            token.push(next);
                        }
                        Some(_) | None => token.push('\\'),
                    },
                    _ => token.push(ch),
                },
            }
        }

        tokens.push(token);
        reading_keyword = false;
    }

    tokens
}

pub fn parse_known_hosts_line(line: &str) -> Vec<DiscoveredSshHost> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('@') {
        return Vec::new();
    }
    let Some(host_field) = trimmed.split_whitespace().next() else {
        return Vec::new();
    };
    let mut hosts = Vec::new();
    for entry in host_field.split(',') {
        let entry = entry.trim();
        if entry.is_empty()
            || entry.starts_with('|')
            || entry.starts_with('!')
            || entry.contains('*')
            || entry.contains('?')
        {
            continue;
        }
        let (alias, port) = if let Some(rest) = entry.strip_prefix('[') {
            let Some((host, port_str)) = rest.split_once("]:") else {
                continue;
            };
            let Ok(port) = port_str.parse::<u16>() else {
                continue;
            };
            if host.is_empty() || port == 0 {
                continue;
            }
            (host, Some(port))
        } else {
            (entry, None)
        };
        if alias.chars().any(|c| c.is_whitespace() || c.is_control()) {
            continue;
        }
        hosts.push(DiscoveredSshHost {
            alias: alias.to_owned(),
            hostname: None,
            user: None,
            port,
            identity_files: Vec::new(),
            source: SshHostSource::KnownHosts,
        });
    }
    hosts
}

pub fn parse_ssh_g_output(alias: &str, output: &str) -> Result<ResolvedSshHost, SshError> {
    let mut raw_fields: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some(split_idx) = trimmed.find(|c: char| c.is_ascii_whitespace()) else {
            continue;
        };
        let key = trimmed[..split_idx].to_ascii_lowercase();
        let value = trimmed[split_idx..].trim();
        if value.is_empty() {
            continue;
        }
        raw_fields.entry(key).or_default().push(value.to_owned());
    }

    let first = |k: &str| raw_fields.get(k).and_then(|vals| vals.first()).cloned();
    let first_non_none = |k: &str| first(k).filter(|v| !v.eq_ignore_ascii_case("none"));

    let port = match first("port") {
        Some(raw) => {
            let parsed = raw
                .parse::<u16>()
                .map_err(|_| SshError::InvalidConfig(format!("invalid ssh port: {raw}")))?;
            if parsed == 0 {
                return Err(SshError::InvalidConfig("ssh port cannot be 0".into()));
            }
            parsed
        }
        None => 22,
    };

    let hostname = first("hostname").unwrap_or_else(|| alias.to_owned());
    let identity_files = raw_fields.get("identityfile").cloned().unwrap_or_default();

    Ok(ResolvedSshHost {
        alias: alias.to_owned(),
        hostname,
        user: first("user"),
        port,
        identity_files,
        proxy_jump: first_non_none("proxyjump"),
        control_path: first_non_none("controlpath"),
        raw_fields,
    })
}

pub fn resolve_ssh_host(alias: &str) -> Result<ResolvedSshHost, SshError> {
    resolve_ssh_host_with_config(alias, None)
}

pub fn resolve_ssh_host_with_config(
    alias: &str,
    config_path: Option<&Path>,
) -> Result<ResolvedSshHost, SshError> {
    validate_ssh_alias(alias)?;

    let mut cmd = Command::new("ssh");
    if let Some(path) = config_path {
        cmd.arg("-F").arg(path);
    }
    cmd.arg("-G").arg("--").arg(alias);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let (stdout, stderr) = run_command_with_timeout(cmd, "ssh", DEFAULT_SSH_COMMAND_TIMEOUT)?;
    let _ = stderr;
    parse_ssh_g_output(alias, &stdout)
}

pub fn discover_default_ssh_hosts() -> Result<Vec<DiscoveredSshHost>, SshError> {
    let home = std::env::var_os("HOME")
        .ok_or_else(|| SshError::InvalidConfig("HOME environment variable is unset".into()))?;
    discover_ssh_hosts(&PathBuf::from(home).join(".ssh"))
}

pub fn discover_ssh_hosts(ssh_dir: &Path) -> Result<Vec<DiscoveredSshHost>, SshError> {
    let mut sections = vec![ConfigSection::global()];
    let mut active_stack = HashSet::new();
    let config_path = ssh_dir.join("config");
    parse_config_file(&config_path, ssh_dir, 0, &mut active_stack, &mut sections)?;

    let mut aliases = Vec::new();
    let mut seen = HashSet::new();
    for section in &sections {
        if section.ignored || section.is_global {
            continue;
        }
        for pat in &section.patterns {
            if pat.is_empty()
                || pat.starts_with('!')
                || pat.contains('*')
                || pat.contains('?')
            {
                continue;
            }
            if seen.insert(pat.clone()) {
                aliases.push(pat.clone());
            }
        }
    }

    let mut hosts = Vec::with_capacity(aliases.len());
    for alias in aliases {
        let mut hostname = None;
        let mut user = None;
        let mut port = None;
        let mut identity_files = Vec::new();

        for section in &sections {
            if section.ignored {
                continue;
            }
            let matches = section.is_global || matches_host_list(&section.patterns, &alias);
            if !matches {
                continue;
            }
            if hostname.is_none() {
                hostname = section.hostname.clone();
            }
            if user.is_none() {
                user = section.user.clone();
            }
            if port.is_none() {
                port = section.port;
            }
            identity_files.extend(section.identity_files.iter().cloned());
        }

        hosts.push(DiscoveredSshHost {
            alias,
            hostname,
            user,
            port,
            identity_files,
            source: SshHostSource::Config,
        });
    }

    let known_hosts_path = ssh_dir.join("known_hosts");
    if let Ok(contents) = fs::read_to_string(&known_hosts_path) {
        for line in contents.lines() {
            for host in parse_known_hosts_line(line) {
                if seen.insert(host.alias.clone()) {
                    hosts.push(host);
                }
            }
        }
    }

    Ok(hosts)
}

fn parse_config_file(
    path: &Path,
    ssh_dir: &Path,
    depth: usize,
    active_stack: &mut HashSet<PathBuf>,
    sections: &mut Vec<ConfigSection>,
) -> Result<(), SshError> {
    if depth > MAX_INCLUDE_DEPTH {
        return Ok(());
    }
    let canonical = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if !active_stack.insert(canonical.clone()) {
        return Ok(());
    }
    let contents = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
            ) =>
        {
            active_stack.remove(&canonical);
            return Ok(());
        }
        Err(_) => {
            active_stack.remove(&canonical);
            return Ok(());
        }
    };

    for (line_idx, line) in contents.lines().enumerate() {
        let tokens = split_ssh_config_tokens(line);
        if tokens.is_empty() {
            continue;
        }
        let keyword = tokens[0].to_ascii_lowercase();
        let args = &tokens[1..];
        if args.is_empty() {
            continue;
        }

        match keyword.as_str() {
            "include" => {
                for pattern in args {
                    for included in expand_include_glob(pattern, ssh_dir) {
                        parse_config_file(&included, ssh_dir, depth + 1, active_stack, sections)?;
                    }
                }
            }
            "host" => {
                sections.push(ConfigSection::host(args.to_vec()));
            }
            "match" => {
                sections.push(ConfigSection::ignored());
            }
            // Match OpenSSH readconf.c: single-value directives reject trailing tokens even inside ignored Match blocks.
            "hostname" | "user" | "port" | "identityfile" if args.len() != 1 => {
                active_stack.remove(&canonical);
                return Err(SshError::InvalidConfig(format!(
                    "keyword {keyword} extra arguments at end of line (line {})",
                    line_idx + 1
                )));
            }
            "hostname" => {
                if let Some(sec) = sections.last_mut()
                    && !sec.ignored
                    && sec.hostname.is_none()
                {
                    sec.hostname = Some(args[0].clone());
                }
            }
            "user" => {
                if let Some(sec) = sections.last_mut()
                    && !sec.ignored
                    && sec.user.is_none()
                {
                    sec.user = Some(args[0].clone());
                }
            }
            "port" => {
                if let Some(sec) = sections.last_mut()
                    && !sec.ignored
                    && sec.port.is_none()
                    && let Ok(parsed) = args[0].parse::<u16>()
                    && parsed > 0
                {
                    sec.port = Some(parsed);
                }
            }
            "identityfile" => {
                if let Some(sec) = sections.last_mut()
                    && !sec.ignored
                {
                    sec.identity_files.push(args[0].clone());
                }
            }
            _ => {}
        }
    }

    active_stack.remove(&canonical);
    Ok(())
}

fn expand_include_glob(pattern: &str, ssh_dir: &Path) -> Vec<PathBuf> {
    let expanded = if let Some(rest) = pattern.strip_prefix("~/") {
        match std::env::var_os("HOME") {
            Some(home) => PathBuf::from(home).join(rest),
            None => PathBuf::from(pattern),
        }
    } else {
        let p = Path::new(pattern);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            ssh_dir.join(p)
        }
    };

    let mut current = Vec::new();
    let mut components = expanded.components().peekable();
    let mut prefix = PathBuf::new();

    while let Some(comp) = components.peek() {
        match comp {
            std::path::Component::RootDir | std::path::Component::Prefix(_) => {
                prefix.push(components.next().unwrap().as_os_str());
            }
            _ => break,
        }
    }
    current.push(prefix);

    for comp in components {
        let segment = comp.as_os_str().to_string_lossy();
        let has_glob = segment.contains('*') || segment.contains('?');
        let mut next = Vec::new();

        for base in current {
            if !has_glob {
                next.push(base.join(comp.as_os_str()));
                continue;
            }
            let Ok(entries) = fs::read_dir(&base) else {
                continue;
            };
            let mut matched = Vec::new();
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                if wildcard_match(&segment, &name_str, false) {
                    matched.push(entry.path());
                }
            }
            matched.sort();
            next.extend(matched);
        }
        current = next;
        if current.is_empty() {
            break;
        }
    }

    current.into_iter().filter(|p| p.is_file()).collect()
}

fn matches_host_list(patterns: &[String], alias: &str) -> bool {
    let mut positive_match = false;
    for pat in patterns {
        if let Some(negated) = pat.strip_prefix('!') {
            if !negated.is_empty() && wildcard_match(negated, alias, false) {
                return false;
            }
        } else if wildcard_match(pat, alias, false) {
            positive_match = true;
        }
    }
    positive_match
}

fn wildcard_match(pattern: &str, text: &str, case_insensitive: bool) -> bool {
    let pat: Vec<char> = pattern
        .chars()
        .map(|c| if case_insensitive { c.to_ascii_lowercase() } else { c })
        .collect();
    let txt: Vec<char> = text
        .chars()
        .map(|c| if case_insensitive { c.to_ascii_lowercase() } else { c })
        .collect();

    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < txt.len() {
        if pi < pat.len() && (pat[pi] == '?' || pat[pi] == txt[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pat.len() && pat[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < pat.len() && pat[pi] == '*' {
        pi += 1;
    }
    pi == pat.len()
}

pub fn run_command_with_timeout(
    mut cmd: Command,
    program: &str,
    timeout: Duration,
) -> Result<(String, String), SshError> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = cmd.spawn()?;
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    let (stdout_tx, stdout_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let result = match stdout_pipe {
            Some(pipe) => read_capped_stdout(pipe, MAX_SSH_STDOUT_BYTES),
            None => (String::new(), false),
        };
        let _ = stdout_tx.send(result);
    });
    let (stderr_tx, stderr_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let result = match stderr_pipe {
            Some(pipe) => read_rolling_tail(pipe, MAX_SSH_STDERR_BYTES),
            None => String::new(),
        };
        let _ = stderr_tx.send(result);
    });

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait()? {
            Some(exit) => break exit,
            None if Instant::now() >= deadline => {
                kill_child_process_group(child.id());
                let _ = child.kill();
                let _ = child.wait();
                let _ = stdout_rx.recv_timeout(READER_JOIN_TIMEOUT);
                let stderr = stderr_rx.recv_timeout(READER_JOIN_TIMEOUT).unwrap_or_default();
                return Err(SshError::CommandTimedOut {
                    program: program.to_owned(),
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                    stderr_tail: preserve_stderr_tail(&stderr, MAX_SSH_STDERR_CHARS),
                });
            }
            None => thread::sleep(Duration::from_millis(10)),
        }
    };

    let (stdout, stdout_truncated) = stdout_rx
        .recv_timeout(READER_JOIN_TIMEOUT)
        .unwrap_or_default();
    let stderr = stderr_rx.recv_timeout(READER_JOIN_TIMEOUT).unwrap_or_default();
    if !status.success() {
        return Err(SshError::CommandFailed {
            program: program.to_owned(),
            status: status.code(),
            stderr_tail: preserve_stderr_tail(&stderr, MAX_SSH_STDERR_CHARS),
        });
    }
    if stdout_truncated {
        return Err(SshError::CommandFailed {
            program: program.to_owned(),
            status: status.code(),
            stderr_tail: format!("stdout exceeded {MAX_SSH_STDOUT_BYTES} bytes"),
        });
    }
    Ok((stdout, stderr))
}

fn kill_child_process_group(pid: u32) {
    #[cfg(unix)]
    if pid > 0
        && let Ok(pgid) = i32::try_from(pid)
    {
        unsafe {
            libc::kill(-pgid, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}

fn read_capped_stdout(mut pipe: impl Read, max_bytes: usize) -> (String, bool) {
    let mut out = Vec::new();
    let mut buf = [0u8; 8192];
    let mut truncated = false;
    loop {
        match pipe.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let room = max_bytes.saturating_sub(out.len());
                if room > 0 {
                    out.extend_from_slice(&buf[..n.min(room)]);
                }
                if n > room {
                    truncated = true;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    (String::from_utf8_lossy(&out).into_owned(), truncated)
}

fn read_rolling_tail(mut pipe: impl Read, max_bytes: usize) -> String {
    let mut tail = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match pipe.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if n >= max_bytes {
                    tail.clear();
                    tail.extend_from_slice(&buf[n - max_bytes..n]);
                } else {
                    let overflow = (tail.len() + n).saturating_sub(max_bytes);
                    if overflow > 0 {
                        tail.drain(..overflow);
                    }
                    tail.extend_from_slice(&buf[..n]);
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&tail).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_ssh_alias_rejects_injection_and_whitespace() {
        assert!(validate_ssh_alias("zotDebian").is_ok());
        assert!(validate_ssh_alias("box.example-1").is_ok());
        for bad in ["", "   ", "-oProxyCommand=id", "--help", "a b", "a\nb", "a\0b"] {
            assert!(
                matches!(validate_ssh_alias(bad), Err(SshError::InvalidAlias(_))),
                "expected invalid alias for {bad:?}"
            );
        }
    }

    #[test]
    fn split_ssh_config_tokens_handles_equals_quotes_escapes_and_hash() {
        assert_eq!(
            split_ssh_config_tokens("Host=equalsbox"),
            vec!["Host", "equalsbox"]
        );
        assert_eq!(
            split_ssh_config_tokens("IdentityFile /my\\ dir/id_ed25519"),
            vec!["IdentityFile", "/my dir/id_ed25519"]
        );
        assert_eq!(
            split_ssh_config_tokens("Host foo#bar # trailing comment"),
            vec!["Host", "foo#bar"]
        );
        assert_eq!(
            split_ssh_config_tokens("IdentityFile \"/a b/c\\\"d\\\\e\\'f\""),
            vec!["IdentityFile", "/a b/c\"d\\e'f"]
        );
        assert_eq!(
            split_ssh_config_tokens("SetEnv FOO=bar"),
            vec!["SetEnv", "FOO=bar"]
        );
        assert_eq!(
            split_ssh_config_tokens("User 'single quote'"),
            vec!["User", "single quote"]
        );
    }

    #[test]
    fn parse_ssh_g_preserves_first_key_wins_and_paths_with_spaces() {
        let output = "\
hostname 10.0.0.5
hostname 10.0.0.9
user nacfson
user ignored
port 2222
port 22
identityfile /home/nacfson/My Keys/id ed25519
identityfile /home/nacfson/.ssh/id_rsa
proxyjump none
controlpath /tmp/ssh-%C
";
        let resolved = parse_ssh_g_output("zot", output).unwrap();
        assert_eq!(resolved.alias, "zot");
        assert_eq!(resolved.hostname, "10.0.0.5");
        assert_eq!(resolved.user.as_deref(), Some("nacfson"));
        assert_eq!(resolved.port, 2222);
        assert_eq!(
            resolved.identity_files,
            vec![
                "/home/nacfson/My Keys/id ed25519".to_owned(),
                "/home/nacfson/.ssh/id_rsa".to_owned(),
            ]
        );
        assert_eq!(resolved.proxy_jump, None);
        assert_eq!(resolved.control_path.as_deref(), Some("/tmp/ssh-%C"));
    }

    #[test]
    fn discover_ssh_hosts_handles_equals_quotes_includes_unreadable_dir_and_known_hosts() {
        let tmp = tempfile::tempdir().unwrap();
        let ssh_dir = tmp.path();
        let config_d = ssh_dir.join("config.d");
        fs::create_dir_all(&config_d).unwrap();
        let blocked = ssh_dir.join("blocked");
        fs::create_dir_all(&blocked).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&blocked, fs::Permissions::from_mode(0o000)).unwrap();
        }

        fs::write(
            ssh_dir.join("config"),
            "\
# top comment
Include config.d/*.conf
Include blocked/*.conf
Include missing/*.conf
Host=equalsbox
    HostName=192.0.2.10
    User alice # trailing comment
    Port 2202
    IdentityFile \"/path with space/key\\\"1\"
Host wild-* !skipme exactbox
    HostName 192.0.2.20
Match host ignored-match
    HostName 192.0.2.99
",
        )
        .unwrap();
        fs::write(
            config_d.join("01-dev.conf"),
            "Host devbox secondbox\n  User devuser\n  HostName dev.internal\n",
        )
        .unwrap();
        fs::write(
            ssh_dir.join("known_hosts"),
            "\
|1|hashed=|salt= ssh-ed25519 AAAAC3
[bastion.example.com]:2222,plain.example.com ssh-ed25519 AAAAC3
*.wildcard.example.com ssh-ed25519 AAAAC3
",
        )
        .unwrap();

        let discovered = discover_ssh_hosts(ssh_dir).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&blocked, fs::Permissions::from_mode(0o700));
        }

        let aliases: Vec<&str> = discovered.iter().map(|h| h.alias.as_str()).collect();
        assert_eq!(
            aliases,
            vec![
                "devbox",
                "secondbox",
                "equalsbox",
                "exactbox",
                "bastion.example.com",
                "plain.example.com",
            ]
        );
        let eq = discovered.iter().find(|h| h.alias == "equalsbox").unwrap();
        assert_eq!(eq.hostname.as_deref(), Some("192.0.2.10"));
        assert_eq!(eq.port, Some(2202));
        assert_eq!(eq.user.as_deref(), Some("alice"));
        assert_eq!(eq.identity_files, vec!["/path with space/key\"1".to_owned()]);
        let bastion = discovered
            .iter()
            .find(|h| h.alias == "bastion.example.com")
            .unwrap();
        assert_eq!(bastion.port, Some(2222));
        assert_eq!(bastion.source, SshHostSource::KnownHosts);
    }

    #[test]
    fn preserve_stderr_tail_keeps_last_4000_unicode_chars() {
        let mut s = "x".repeat(500);
        s.push_str(&"é".repeat(4_000));
        let tail = preserve_stderr_tail(&s, MAX_SSH_STDERR_CHARS);
        assert_eq!(tail.chars().count(), MAX_SSH_STDERR_CHARS);
        assert!(tail.chars().all(|c| c == 'é'));
        assert_eq!(preserve_stderr_tail("short", MAX_SSH_STDERR_CHARS), "short");
    }

    #[test]
    fn resolve_ssh_host_with_config_uses_real_ssh_g_and_preserves_spaces() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = tmp.path().join("config");
        fs::write(
            &cfg,
            "Host testbox\n  HostName 127.0.0.9\n  User tester\n  Port 2244\n  IdentityFile \"/tmp/my key/id_ed25519\"\n",
        )
        .unwrap();
        let resolved = resolve_ssh_host_with_config("testbox", Some(&cfg)).unwrap();
        assert_eq!(resolved.hostname, "127.0.0.9");
        assert_eq!(resolved.user.as_deref(), Some("tester"));
        assert_eq!(resolved.port, 2244);
        assert!(
            resolved
                .identity_files
                .iter()
                .any(|p| p == "/tmp/my key/id_ed25519"),
            "unexpected identity_files: {:?}",
            resolved.identity_files
        );
    }

    #[test]
    fn discover_ssh_hosts_rejects_trailing_args_on_single_value_directives() {
        for (keyword, value) in [
            ("HostName", "secret.one secret.two"),
            ("User", "alice bob"),
            ("Port", "2222 2223"),
            ("IdentityFile", "/tmp/dir with space/id_ed25519"),
        ] {
            for prefix in ["Host box\n", "Match host skipped\n"] {
                let tmp = tempfile::tempdir().unwrap();
                fs::write(tmp.path().join("config"), format!("{prefix}  {keyword} {value}\n"))
                    .unwrap();
                let err = discover_ssh_hosts(tmp.path()).unwrap_err();
                assert!(
                    matches!(err, SshError::InvalidConfig(ref msg) if !msg.contains("secret.one") && !msg.contains("alice") && !msg.contains("2222") && !msg.contains("id_ed25519")),
                    "expected redacted InvalidConfig for {keyword} under {prefix:?}, got {err:?}"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn run_command_with_timeout_kills_process_group_and_bounds_output() {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "(sleep 30) & echo partial >&2; sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let start = Instant::now();
        let err = run_command_with_timeout(cmd, "sh", Duration::from_millis(150)).unwrap_err();
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "timeout must not block waiting on descendant pipe holders"
        );
        assert!(
            matches!(err, SshError::CommandTimedOut { ref stderr_tail, .. } if stderr_tail.contains("partial")),
            "expected CommandTimedOut with stderr tail, got {err:?}"
        );

        let mut big_cmd = Command::new("sh");
        big_cmd
            .args([
                "-c",
                "dd if=/dev/zero bs=65536 count=70 2>/dev/null | tr '\\0' 'a'",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let big_err = run_command_with_timeout(big_cmd, "sh", Duration::from_secs(5)).unwrap_err();
        assert!(
            matches!(big_err, SshError::CommandFailed { ref stderr_tail, .. } if stderr_tail.contains("exceeded")),
            "expected stdout cap rejection, got {big_err:?}"
        );
    }
}
