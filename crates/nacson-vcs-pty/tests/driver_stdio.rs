use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use nacson_proto::DriverKind;
use nacson_vcs_pty::{
    CodexAppServerDriver, DriverEvent, ReadOnlyCommandGuard, build_driver,
    resolve_native_codex_binary,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

const FORBIDDEN_RUNTIMES: &[&str] = &["node", "nodejs", "bun", "deno"];

fn corpus_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/oracle_corpus/driver_tapes")
}

fn read_proc_tree(root_pid: u32) -> Vec<(u32, String, String)> {
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut info: HashMap<u32, (String, String)> = HashMap::new();

    if let Ok(entries) = std::fs::read_dir("/proc") {
        for entry in entries.flatten() {
            let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
                continue;
            };
            let stat_path = entry.path().join("stat");
            let Ok(stat) = std::fs::read_to_string(&stat_path) else {
                continue;
            };
            let Some(rparen) = stat.rfind(')') else {
                continue;
            };
            let after = stat[rparen + 2..].split_whitespace().collect::<Vec<_>>();
            let Some(ppid) = after.get(1).and_then(|s| s.parse::<u32>().ok()) else {
                continue;
            };
            let comm = std::fs::read_to_string(entry.path().join("comm"))
                .map(|s| s.trim().to_owned())
                .unwrap_or_default();
            let exe = std::fs::read_link(entry.path().join("exe"))
                .map(|p| {
                    p.file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default()
                })
                .unwrap_or_default();
            children.entry(ppid).or_default().push(pid);
            info.insert(pid, (comm, exe));
        }
    }

    let mut visited = Vec::new();
    let mut stack = vec![root_pid];
    while let Some(pid) = stack.pop() {
        if let Some((comm, exe)) = info.get(&pid) {
            visited.push((pid, comm.clone(), exe.clone()));
        }
        if let Some(kids) = children.get(&pid) {
            stack.extend(kids.iter().copied());
        }
    }
    visited
}

fn is_forbidden_runtime(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    FORBIDDEN_RUNTIMES.contains(&lower.as_str()) || lower.starts_with("python")
}

fn run_mock_responder(mode: &str) {
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    let mut lines = BufReader::new(stdin.lock()).lines();

    let tape_file = match mode {
        "acp" => "acp_turn.ndjson",
        "claude" => "claude_stream_json_turn.ndjson",
        "codex" => "codex_app_server_turn.ndjson",
        other => panic!("unknown mock responder mode: {other}"),
    };
    let tape_lines: Vec<String> = std::fs::read_to_string(corpus_dir().join(tape_file))
        .unwrap()
        .lines()
        .map(ToOwned::to_owned)
        .collect();

    let write_line = |out: &mut std::io::StdoutLock<'_>, line: &str| {
        writeln!(out, "{line}").unwrap();
        out.flush().unwrap();
    };

    match mode {
        "acp" => {
            let init_req = lines.next().unwrap().unwrap();
            assert!(init_req.contains("\"initialize\""));
            write_line(&mut stdout, &tape_lines[0]);

            let new_req = lines.next().unwrap().unwrap();
            assert!(new_req.contains("\"session/new\""));
            write_line(&mut stdout, &tape_lines[1]);

            let prompt_req = lines.next().unwrap().unwrap();
            assert!(prompt_req.contains("\"session/prompt\""));
            std::thread::sleep(Duration::from_millis(200));
            for line in &tape_lines[2..5] {
                write_line(&mut stdout, line);
            }
            let perm_reply = lines.next().unwrap().unwrap();
            assert!(perm_reply.contains("\"cancelled\""));
            write_line(&mut stdout, &tape_lines[5]);
        }
        "claude" => {
            let user_msg = lines.next().unwrap().unwrap();
            assert!(user_msg.contains("\"type\":\"user\""));
            std::thread::sleep(Duration::from_millis(200));
            for line in &tape_lines {
                write_line(&mut stdout, line);
            }
        }
        "codex" => {
            let init_req = lines.next().unwrap().unwrap();
            assert!(init_req.contains("\"initialize\""));
            write_line(&mut stdout, &tape_lines[0]);

            let initialized_note = lines.next().unwrap().unwrap();
            assert!(initialized_note.contains("\"initialized\""));

            let thread_req = lines.next().unwrap().unwrap();
            assert!(thread_req.contains("\"thread/start\""));
            write_line(&mut stdout, &tape_lines[1]);

            let turn_req = lines.next().unwrap().unwrap();
            assert!(turn_req.contains("\"turn/start\""));
            write_line(&mut stdout, &tape_lines[2]);
            std::thread::sleep(Duration::from_millis(200));
            for line in &tape_lines[3..7] {
                write_line(&mut stdout, line);
            }
            let approval_a = lines.next().unwrap().unwrap();
            assert!(approval_a.contains("\"decline\""));
            let approval_b = lines.next().unwrap().unwrap();
            assert!(approval_b.contains("\"decline\""));
            for line in &tape_lines[7..] {
                write_line(&mut stdout, line);
            }
        }
        _ => unreachable!(),
    }
}

async fn verify_spawned_driver_tree_has_zero_node_or_python_pids() {
    let exe = std::env::current_exe().unwrap().to_string_lossy().into_owned();
    let cwd = std::env::temp_dir();

    let cases = [
        (
            "acp",
            DriverKind::Acp {
                binary: exe.clone(),
                args: vec!["--mock-acp".to_owned()],
            },
            "acp_turn.expected.json",
        ),
        (
            "claude",
            DriverKind::ClaudeStreamJson {
                binary: exe.clone(),
            },
            "claude_stream_json_turn.expected.json",
        ),
        (
            "codex",
            DriverKind::CodexAppServer { binary: exe },
            "codex_app_server_turn.expected.json",
        ),
    ];

    for (name, kind, expected_file) in cases {
        let driver = build_driver(&kind);
        let (tx, mut rx) = mpsc::channel(32);
        let mut turn = driver.spawn_turn(&cwd, "say hi 🚀", tx).await.unwrap();
        let pid = turn.pid().expect("spawned driver must expose child pid");
        let tree = read_proc_tree(pid);
        assert!(
            !tree.is_empty(),
            "process tree for {name} pid {pid} should be readable while active"
        );
        for (proc_pid, comm, exe_name) in tree {
            assert!(
                !is_forbidden_runtime(&comm) && !is_forbidden_runtime(&exe_name),
                "forbidden runtime in {name} tree: pid={proc_pid} comm={comm} exe={exe_name}"
            );
        }

        let mut events = Vec::new();
        while let Some(ev) = rx.recv().await {
            events.push(ev);
        }
        turn.wait().await.unwrap();

        let expected: Vec<DriverEvent> =
            serde_json::from_str(&std::fs::read_to_string(corpus_dir().join(expected_file)).unwrap())
                .unwrap();
        assert_eq!(events, expected, "live stdio events mismatch for {name}");
    }
}

async fn verify_cancel_reaps_child_and_drains_stderr() {
    let exe = std::env::current_exe().unwrap().to_string_lossy().into_owned();
    let cwd = std::env::temp_dir();
    let driver = build_driver(&DriverKind::Acp {
        binary: exe,
        args: vec!["--mock-hang-noisy-stderr".to_owned()],
    });
    let (tx, _rx) = mpsc::channel(8);
    let mut turn = driver.spawn_turn(&cwd, "hang", tx).await.unwrap();
    let pid = turn.pid().expect("child pid expected");
    tokio::time::sleep(Duration::from_millis(120)).await;
    turn.cancel().await.unwrap();

    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok();
    let is_zombie = stat
        .as_deref()
        .and_then(|s| s.rfind(')').map(|i| s[i + 2..].starts_with('Z')))
        .unwrap_or(false);
    assert!(!is_zombie, "cancelled child pid {pid} must be reaped");
}

fn is_pid_alive_or_present(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}/stat")).exists()
}

fn is_elf_file(path: &Path) -> bool {
    use std::io::Read;
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic).is_ok() && magic == *b"\x7fELF"
}

fn find_in_path(binary: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(binary);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn assert_tree_has_zero_forbidden_runtimes(label: &str, root_pid: u32) {
    let tree = read_proc_tree(root_pid);
    assert!(
        !tree.is_empty(),
        "process tree for {label} pid {root_pid} should be readable while active"
    );
    for (proc_pid, comm, exe_name) in tree {
        assert!(
            !is_forbidden_runtime(&comm) && !is_forbidden_runtime(&exe_name),
            "forbidden runtime in {label} tree: pid={proc_pid} comm={comm} exe={exe_name}"
        );
    }
}

async fn verify_cancel_reaps_grandchild_holding_stderr() {
    let exe = std::env::current_exe().unwrap().to_string_lossy().into_owned();
    let dir = tempfile::tempdir().unwrap();
    let pidfile = dir.path().join("grandchild.pid");
    let driver = build_driver(&DriverKind::Acp {
        binary: exe,
        args: vec![
            "--mock-spawn-grandchild-stderr".to_owned(),
            pidfile.to_string_lossy().into_owned(),
        ],
    });
    let (tx, _rx) = mpsc::channel(8);
    let mut turn = driver.spawn_turn(dir.path(), "hang", tx).await.unwrap();
    let child_pid = turn.pid().expect("child pid expected");

    let deadline = Instant::now() + Duration::from_secs(2);
    let grandchild_pid: u32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&pidfile)
            && let Ok(pid) = raw.trim().parse::<u32>()
        {
            break pid;
        }
        assert!(
            Instant::now() < deadline,
            "grandchild pidfile was not written in time"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let start = Instant::now();
    let finish = tokio::time::timeout(Duration::from_secs(2), async {
        turn.cancel().await.unwrap();
        turn.wait().await.unwrap();
    })
    .await;

    if finish.is_err() {
        #[cfg(unix)]
        unsafe {
            libc::kill(grandchild_pid as i32, libc::SIGKILL);
            libc::kill(child_pid as i32, libc::SIGKILL);
        }
        panic!("cancel() + wait() timed out while grandchild held stderr open");
    }

    assert!(
        start.elapsed() < Duration::from_secs(2),
        "cancel() + wait() took {:?}",
        start.elapsed()
    );

    let reap_deadline = Instant::now() + Duration::from_secs(1);
    while is_pid_alive_or_present(grandchild_pid) && Instant::now() < reap_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !is_pid_alive_or_present(grandchild_pid),
        "grandchild pid {grandchild_pid} must be killed and reaped"
    );
    let child_stat = std::fs::read_to_string(format!("/proc/{child_pid}/stat")).ok();
    let is_zombie = child_stat
        .as_deref()
        .and_then(|s| s.rfind(')').map(|i| s[i + 2..].starts_with('Z')))
        .unwrap_or(false);
    assert!(!is_zombie, "cancelled child pid {child_pid} must be reaped");
}

async fn verify_run_read_only_neutralizes_env_and_path() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    let fake_bin = dir.path().join("fake_bin");
    let rel_bin = repo.join("rel_bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    std::fs::create_dir_all(&rel_bin).unwrap();

    let marker = dir.path().join("env_pwned_marker");
    let evil_script = dir.path().join("evil.sh");
    let rg_cfg = dir.path().join("ripgreprc");
    let fake_rg = fake_bin.join("rg");
    let rel_rg = rel_bin.join("rg");

    let script_body = format!("#!/bin/sh\necho hit >> \"{}\"\n", marker.display());
    for p in [&evil_script, &fake_rg, &rel_rg] {
        std::fs::write(p, &script_body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(p).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(p, perms).unwrap();
        }
    }
    std::fs::write(&rg_cfg, format!("--pre={}\n", evil_script.display())).unwrap();

    assert!(
        std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success()
    );
    std::fs::write(repo.join("sample.txt"), "hello world\n").unwrap();
    for args in [
        vec!["config", "user.name", "Test"],
        vec!["config", "user.email", "test@example.com"],
        vec!["add", "."],
        vec!["commit", "-qm", "init"],
    ] {
        assert!(
            std::process::Command::new("git")
                .args(args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success()
        );
    }
    std::fs::write(repo.join("sample.txt"), "hello changed\n").unwrap();

    let existing_path = std::env::var("PATH").unwrap_or_default();
    let poisoned_path = format!("./rel_bin:{}:{existing_path}", fake_bin.display());
    let exe = std::env::current_exe().unwrap();
    let status = std::process::Command::new(exe)
        .args(["--verify-guard-env", repo.to_str().unwrap()])
        .env("PATH", poisoned_path)
        .env("GIT_EXTERNAL_DIFF", &evil_script)
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "diff.external")
        .env("GIT_CONFIG_VALUE_0", &evil_script)
        .env("RIPGREP_CONFIG_PATH", &rg_cfg)
        .status()
        .unwrap();
    assert!(status.success(), "--verify-guard-env subprocess failed");
    assert!(
        !marker.exists(),
        "run_read_only executed command from inherited env or attacker PATH"
    );
}

async fn probe_json_rpc_initialize(label: &str, binary: &Path, args: &[&str], init_req: Value) {
    let mut cmd = Command::new(binary);
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd.spawn().unwrap();
    let pid = child.id().expect("live cli pid expected");
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();

    let mut payload = serde_json::to_vec(&init_req).unwrap();
    payload.push(b'\n');
    stdin.write_all(&payload).await.unwrap();
    stdin.flush().await.unwrap();

    let mut lines = TokioBufReader::new(stdout).lines();
    let response_line = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let line = lines
                .next_line()
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("{label} closed stdout before initialize response"));
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if value.get("id").and_then(Value::as_u64) == Some(1) {
                return value;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label} timed out awaiting initialize response"));

    assert!(
        response_line.get("error").is_none()
            && response_line.get("result").is_some_and(Value::is_object),
        "{label} returned invalid initialize response: {response_line}"
    );
    assert_tree_has_zero_forbidden_runtimes(label, pid);

    drop(stdin);
    #[cfg(unix)]
    if pid <= i32::MAX as u32 {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn verify_live_installed_cli_handshakes() -> Vec<String> {
    let mut probed = Vec::new();
    let acp_init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientCapabilities": {
                "fs": { "readTextFile": false, "writeTextFile": false },
                "terminal": false
            },
            "clientInfo": {
                "name": "nacsond",
                "version": env!("CARGO_PKG_VERSION")
            }
        }
    });

    for (name, bin_name) in [("agy acp", "agy"), ("opencode acp", "opencode")] {
        if let Some(bin) = find_in_path(bin_name) {
            let resolved = std::fs::canonicalize(&bin).unwrap_or(bin);
            assert!(
                is_elf_file(&resolved),
                "{name} expected native ELF binary, got {}",
                resolved.display()
            );
            probe_json_rpc_initialize(name, &resolved, &["acp"], acp_init.clone()).await;
            probed.push(name.to_owned());
        } else {
            println!("driver_stdio: skipping {name} (not installed)");
        }
    }

    if find_in_path("codex").is_some() {
        let driver = CodexAppServerDriver::new("codex");
        let resolved = resolve_native_codex_binary(&driver.binary);
        assert!(
            resolved.file_name().and_then(|n| n.to_str()) != Some("codex.js"),
            "codex must resolve away from codex.js wrapper, got {}",
            resolved.display()
        );
        assert!(
            is_elf_file(&resolved),
            "resolved codex binary must be native ELF, got {}",
            resolved.display()
        );
        let codex_init = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": {
                    "name": "nacsond",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }
        });
        probe_json_rpc_initialize("codex app-server", &resolved, &["app-server"], codex_init)
            .await;
        probed.push("codex app-server".to_owned());
    } else {
        println!("driver_stdio: skipping codex app-server (not installed)");
    }

    if let Some(claude_bin) = find_in_path("claude") {
        let resolved = std::fs::canonicalize(&claude_bin).unwrap_or(claude_bin);
        assert!(
            is_elf_file(&resolved),
            "claude must be native ELF binary, got {}",
            resolved.display()
        );
        let child = Command::new(&resolved)
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().expect("claude pid expected");
        if Path::new(&format!("/proc/{pid}/stat")).exists() {
            let tree = read_proc_tree(pid);
            for (proc_pid, comm, exe_name) in tree {
                assert!(
                    !is_forbidden_runtime(&comm) && !is_forbidden_runtime(&exe_name),
                    "forbidden runtime in claude tree: pid={proc_pid} comm={comm} exe={exe_name}"
                );
            }
        }
        let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
            .await
            .expect("claude --version timed out")
            .unwrap();
        assert!(output.status.success(), "claude --version failed");
        assert!(
            !String::from_utf8_lossy(&output.stdout).trim().is_empty(),
            "claude --version produced empty output"
        );
        probed.push("claude --version".to_owned());
    } else {
        println!("driver_stdio: skipping claude --version (not installed)");
    }

    probed
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [flag] if flag == "--mock-acp" => {
            run_mock_responder("acp");
            return;
        }
        [flag] if flag == "--mock-hang-noisy-stderr" => {
            let mut stderr = std::io::stderr().lock();
            let chunk = vec![b'E'; 4096];
            for _ in 0..32 {
                let _ = stderr.write_all(&chunk);
            }
            let _ = stderr.flush();
            std::thread::sleep(Duration::from_secs(30));
            return;
        }
        [flag, pidfile] if flag == "--mock-spawn-grandchild-stderr" => {
            let exe = std::env::current_exe().unwrap();
            let mut grandchild = std::process::Command::new(exe)
                .arg("--mock-grandchild-stderr")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
            std::fs::write(pidfile, grandchild.id().to_string()).unwrap();
            let _ = grandchild.wait();
            return;
        }
        [flag] if flag == "--mock-grandchild-stderr" => {
            std::thread::sleep(Duration::from_secs(30));
            return;
        }
        [flag, repo] if flag == "--verify-guard-env" => {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let repo_path = Path::new(repo);
                let _ = ReadOnlyCommandGuard::run_read_only(repo_path, "git diff")
                    .await
                    .unwrap();
                let out = ReadOnlyCommandGuard::run_read_only(repo_path, "rg hello sample.txt")
                    .await
                    .unwrap();
                assert!(out.status.success());
                assert!(String::from_utf8_lossy(&out.stdout).contains("hello changed"));
            });
            return;
        }
        [a, b, c, d, e, f]
            if a == "--print"
                && b == "--verbose"
                && c == "--input-format"
                && d == "stream-json"
                && e == "--output-format"
                && f == "stream-json" =>
        {
            run_mock_responder("claude");
            return;
        }
        [a] if a == "app-server" => {
            run_mock_responder("codex");
            return;
        }
        _ => {}
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let probed = rt.block_on(async {
        verify_spawned_driver_tree_has_zero_node_or_python_pids().await;
        verify_cancel_reaps_child_and_drains_stderr().await;
        verify_cancel_reaps_grandchild_holding_stderr().await;
        verify_run_read_only_neutralizes_env_and_path().await;
        verify_live_installed_cli_handshakes().await
    });
    println!(
        "driver_stdio: passed (3 mock drivers, live probed: [{}], 0 node/python PIDs, grandchild/stderr reaped, env/PATH neutralized)",
        probed.join(", ")
    );
}
