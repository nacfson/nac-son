use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::time::Duration;

use nacson_proto::DriverKind;
use nacson_vcs_pty::{DriverEvent, build_driver};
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
    rt.block_on(async {
        verify_spawned_driver_tree_has_zero_node_or_python_pids().await;
        verify_cancel_reaps_child_and_drains_stderr().await;
    });
    println!("driver_stdio: passed (3 live drivers, 0 node/python PIDs, cancel/stderr reaped)");
}
