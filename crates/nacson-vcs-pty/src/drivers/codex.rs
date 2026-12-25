use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::mpsc;

use super::framing::{
    LineDecoder, json_rpc_error_message, json_rpc_id_matches, json_rpc_id_to_string,
    write_json_line,
};
use super::{DriverError, DriverEvent, READ_CHUNK_BYTES, emit_events};

const INIT_ID: u64 = 1;
const THREAD_START_ID: u64 = 2;
const TURN_START_ID: u64 = 3;

#[derive(Default)]
pub struct CodexStreamParser {
    last_tokens_used: Option<u64>,
}

impl CodexStreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn parse_line(&mut self, line: &str) -> Result<Vec<DriverEvent>, DriverError> {
        let value: Value = serde_json::from_str(line)?;
        let mut events = Vec::new();

        if let Some(method) = value.get("method").and_then(Value::as_str) {
            let params = value.get("params");
            match method {
                "item/agentMessage/delta" => {
                    if let Some(delta) = params
                        .and_then(|p| p.get("delta"))
                        .and_then(Value::as_str)
                    {
                        events.push(DriverEvent::TextDelta(delta.to_owned()));
                    }
                }
                "thread/tokenUsage/updated" => {
                    if let Some(total) = params.and_then(extract_codex_tokens) {
                        self.last_tokens_used = Some(total);
                    }
                }
                "item/commandExecution/requestApproval" | "execCommandApproval" => {
                    let call_id = params
                        .and_then(|p| p.get("approvalId").or_else(|| p.get("itemId")).or_else(|| p.get("callId")))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| json_rpc_id_to_string(value.get("id")));
                    let command_or_tool = extract_codex_command(params);
                    events.push(DriverEvent::ToolCallRequested {
                        call_id,
                        command_or_tool,
                        requires_gate: true,
                    });
                }
                "item/fileChange/requestApproval" | "applyPatchApproval" => {
                    let call_id = params
                        .and_then(|p| p.get("itemId").or_else(|| p.get("callId")))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| json_rpc_id_to_string(value.get("id")));
                    let command_or_tool = params
                        .and_then(|p| p.get("reason").or_else(|| p.get("grantRoot")))
                        .and_then(Value::as_str)
                        .unwrap_or("fileChange")
                        .to_owned();
                    events.push(DriverEvent::ToolCallRequested {
                        call_id,
                        command_or_tool,
                        requires_gate: true,
                    });
                }
                "item/permissions/requestApproval" => {
                    let call_id = params
                        .and_then(|p| p.get("itemId"))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| json_rpc_id_to_string(value.get("id")));
                    let command_or_tool = params
                        .and_then(|p| p.get("reason"))
                        .and_then(Value::as_str)
                        .unwrap_or("permissions")
                        .to_owned();
                    events.push(DriverEvent::ToolCallRequested {
                        call_id,
                        command_or_tool,
                        requires_gate: true,
                    });
                }
                "turn/completed" => {
                    let status = params
                        .and_then(|p| p.pointer("/turn/status"))
                        .and_then(Value::as_str)
                        .unwrap_or("completed");
                    match status {
                        "failed" | "interrupted" => {
                            let msg = params
                                .and_then(|p| p.pointer("/turn/error/message"))
                                .and_then(Value::as_str)
                                .unwrap_or(status)
                                .to_owned();
                            events.push(DriverEvent::TurnFailed(msg));
                        }
                        _ => {
                            let tokens_used = self
                                .last_tokens_used
                                .or_else(|| params.and_then(extract_codex_tokens));
                            events.push(DriverEvent::TurnCompleted { tokens_used });
                        }
                    }
                }
                "error"
                    if params
                        .and_then(|p| p.get("willRetry"))
                        .and_then(Value::as_bool)
                        != Some(true) =>
                {
                    let msg = params
                        .and_then(|p| {
                            p.pointer("/error/message")
                                .or_else(|| p.get("message"))
                        })
                        .and_then(Value::as_str)
                        .unwrap_or("codex turn failed")
                        .to_owned();
                    events.push(DriverEvent::TurnFailed(msg));
                }
                _ => {}
            }
            return Ok(events);
        }

        if let Some(error) = value.get("error") {
            events.push(DriverEvent::TurnFailed(json_rpc_error_message(error)));
        }

        Ok(events)
    }
}

fn extract_codex_tokens(params: &Value) -> Option<u64> {
    params
        .pointer("/tokenUsage/total/totalTokens")
        .or_else(|| params.pointer("/tokenUsage/last/totalTokens"))
        .or_else(|| params.pointer("/usage/totalTokens"))
        .and_then(Value::as_u64)
}

fn extract_codex_command(params: Option<&Value>) -> String {
    match params.and_then(|p| p.get("command")) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" "),
        _ => "commandExecution".to_owned(),
    }
}

fn approval_denial_reply(method: &str, req_id: &Value) -> Option<Value> {
    match method {
        "item/commandExecution/requestApproval"
        | "item/fileChange/requestApproval"
        | "execCommandApproval"
        | "applyPatchApproval" => Some(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": { "decision": "decline" }
        })),
        "item/permissions/requestApproval" => Some(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": { "permissions": {}, "scope": "turn" }
        })),
        _ => None,
    }
}

pub async fn run_codex_turn<R, W>(
    mut stdout: R,
    mut stdin: W,
    cwd: &Path,
    prompt: &str,
    events_tx: mpsc::Sender<DriverEvent>,
) -> Result<(), DriverError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let init_req = json!({
        "jsonrpc": "2.0",
        "id": INIT_ID,
        "method": "initialize",
        "params": {
            "clientInfo": {
                "name": "nacsond",
                "version": env!("CARGO_PKG_VERSION")
            }
        }
    });
    write_json_line(&mut stdin, &init_req).await?;

    let mut decoder = LineDecoder::default();
    let mut parser = CodexStreamParser::new();
    let mut buf = [0u8; READ_CHUNK_BYTES];
    let mut stage = CodexStage::WaitInit;

    loop {
        let n = stdout.read(&mut buf).await?;
        let lines = if n == 0 {
            decoder.finish()?.into_iter().collect::<Vec<_>>()
        } else {
            decoder.push(&buf[..n])?
        };

        for line in lines {
            let value: Value = serde_json::from_str(&line)?;
            match stage {
                CodexStage::WaitInit => {
                    if let Some(error) = value.get("error") {
                        let msg = json_rpc_error_message(error);
                        let _ = events_tx.send(DriverEvent::TurnFailed(msg.clone())).await;
                        return Err(DriverError::Protocol(msg));
                    }
                    if json_rpc_id_matches(value.get("id"), INIT_ID) {
                        write_json_line(&mut stdin, &json!({ "jsonrpc": "2.0", "method": "initialized" })).await?;
                        let thread_req = json!({
                            "jsonrpc": "2.0",
                            "id": THREAD_START_ID,
                            "method": "thread/start",
                            "params": { "cwd": cwd.to_string_lossy() }
                        });
                        write_json_line(&mut stdin, &thread_req).await?;
                        stage = CodexStage::WaitThread;
                    }
                }
                CodexStage::WaitThread => {
                    if let Some(error) = value.get("error") {
                        let msg = json_rpc_error_message(error);
                        let _ = events_tx.send(DriverEvent::TurnFailed(msg.clone())).await;
                        return Err(DriverError::Protocol(msg));
                    }
                    if json_rpc_id_matches(value.get("id"), THREAD_START_ID) {
                        let thread_id = value
                            .pointer("/result/thread/id")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                DriverError::Protocol("codex thread/start missing thread.id".to_owned())
                            })?;
                        let turn_req = json!({
                            "jsonrpc": "2.0",
                            "id": TURN_START_ID,
                            "method": "turn/start",
                            "params": {
                                "threadId": thread_id,
                                "input": [{ "type": "text", "text": prompt }]
                            }
                        });
                        write_json_line(&mut stdin, &turn_req).await?;
                        stage = CodexStage::Streaming;
                    }
                }
                CodexStage::Streaming => {
                    let events = parser.parse_line(&line)?;
                    let terminal = events.iter().any(|ev| {
                        matches!(
                            ev,
                            DriverEvent::TurnCompleted { .. } | DriverEvent::TurnFailed(_)
                        )
                    });
                    emit_events(&events_tx, events).await?;

                    if let (Some(method), Some(req_id)) =
                        (value.get("method").and_then(Value::as_str), value.get("id"))
                        && let Some(reply) = approval_denial_reply(method, req_id)
                    {
                        write_json_line(&mut stdin, &reply).await?;
                    }

                    if terminal {
                        return Ok(());
                    }
                }
            }
        }

        if n == 0 {
            return Err(DriverError::Protocol(
                "codex app-server stream ended before turn/completed".to_owned(),
            ));
        }
    }
}

enum CodexStage {
    WaitInit,
    WaitThread,
    Streaming,
}

pub fn resolve_native_codex_binary(binary: &str) -> PathBuf {
    let path_var = std::env::var_os("PATH");
    resolve_native_codex_binary_with_path(binary, path_var.as_deref())
}

fn resolve_native_codex_binary_with_path(
    binary: &str,
    path_var: Option<&std::ffi::OsStr>,
) -> PathBuf {
    let candidate = Path::new(binary);
    let from_path_lookup = candidate.components().count() <= 1;
    let initial = if !from_path_lookup {
        candidate.to_path_buf()
    } else if let Some(found) = path_var.and_then(|p| find_executable_in_path_var(binary, p)) {
        found
    } else {
        return PathBuf::from(binary);
    };

    let Ok(canonical) = std::fs::canonicalize(&initial) else {
        return PathBuf::from(binary);
    };
    if canonical.file_name().and_then(|n| n.to_str()) != Some("codex.js")
        || canonical
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            != Some("bin")
    {
        if from_path_lookup && is_executable_native_binary(&initial) {
            return initial;
        }
        return PathBuf::from(binary);
    }

    let Some(pkg_root) = canonical.parent().and_then(Path::parent) else {
        return PathBuf::from(binary);
    };

    if let Some(native) = find_native_codex_in_pkg(pkg_root) {
        return native;
    }

    PathBuf::from(binary)
}

pub fn resolve_native_codex_binary_strict(binary: &str) -> Result<PathBuf, DriverError> {
    let path_var = std::env::var_os("PATH");
    resolve_native_codex_binary_strict_with_path(binary, path_var.as_deref())
}

fn resolve_native_codex_binary_strict_with_path(
    binary: &str,
    path_var: Option<&std::ffi::OsStr>,
) -> Result<PathBuf, DriverError> {
    let resolved = resolve_native_codex_binary_with_path(binary, path_var);
    let candidate = Path::new(binary);
    let check_path = if candidate.components().count() == 1 && resolved == candidate {
        match path_var.and_then(|p| find_executable_in_path_var(binary, p)) {
            Some(found) => found,
            None => {
                return Err(DriverError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("codex binary not found in absolute PATH entries: {binary}"),
                )));
            }
        }
    } else {
        resolved
    };

    if check_path.is_file() && !is_executable_native_binary(&check_path) {
        return Err(DriverError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "refusing non-ELF script wrapper for codex; native ELF binary required: {}",
                check_path.display()
            ),
        )));
    }
    Ok(check_path)
}

fn find_native_codex_in_pkg(pkg_root: &Path) -> Option<PathBuf> {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    let (platform_pkg, triples): (&str, &[&str]) = (
        "codex-linux-x64",
        &["x86_64-unknown-linux-musl", "x86_64-unknown-linux-gnu"],
    );
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    let (platform_pkg, triples): (&str, &[&str]) = (
        "codex-linux-arm64",
        &["aarch64-unknown-linux-musl", "aarch64-unknown-linux-gnu"],
    );
    #[cfg(not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )))]
    let (platform_pkg, triples): (&str, &[&str]) = ("", &[]);

    for triple in triples {
        let mut candidates = vec![
            pkg_root
                .join("node_modules/@openai")
                .join(platform_pkg)
                .join("vendor")
                .join(triple)
                .join("bin/codex"),
            pkg_root.join("vendor").join(triple).join("bin/codex"),
        ];
        if let Some(openai_dir) = pkg_root.parent() {
            candidates.push(
                openai_dir
                    .join(platform_pkg)
                    .join("vendor")
                    .join(triple)
                    .join("bin/codex"),
            );
        }
        for path in candidates {
            if is_executable_native_binary(&path) {
                return Some(std::fs::canonicalize(&path).unwrap_or(path));
            }
        }
    }
    None
}

fn find_executable_in_path_var(binary: &str, path_var: &std::ffi::OsStr) -> Option<PathBuf> {
    for dir in std::env::split_paths(path_var) {
        if dir.as_os_str().is_empty() || !dir.is_absolute() {
            continue;
        }
        let candidate = dir.join(binary);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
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

fn is_executable_native_binary(path: &Path) -> bool {
    if !is_executable_file(path) {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        use std::io::Read;
        let Ok(mut file) = std::fs::File::open(path) else {
            return false;
        };
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic).is_ok() && magic == *b"\x7fELF"
    }
    #[cfg(not(target_os = "linux"))]
    {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn write_exec(path: &Path, bytes: &[u8]) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(path, perms).unwrap();
        }
    }

    #[test]
    fn resolve_native_codex_binary_prefers_bundled_native_elf() {
        let dir = tempdir().unwrap();
        let pkg = dir.path().join("lib/node_modules/@openai/codex");
        let wrapper = pkg.join("bin/codex.js");
        write_exec(&wrapper, b"#!/usr/bin/env node\n");

        let bin_link = dir.path().join("bin/codex");
        std::fs::create_dir_all(bin_link.parent().unwrap()).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&wrapper, &bin_link).unwrap();

        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        let native = pkg.join(
            "node_modules/@openai/codex-linux-x64/vendor/x86_64-unknown-linux-musl/bin/codex",
        );
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        let native = pkg.join(
            "node_modules/@openai/codex-linux-arm64/vendor/aarch64-unknown-linux-musl/bin/codex",
        );
        write_exec(&native, b"\x7fELFfake-native-codex");

        let resolved = resolve_native_codex_binary(bin_link.to_str().unwrap());
        assert_eq!(resolved, std::fs::canonicalize(&native).unwrap());
    }

    #[test]
    fn resolve_native_codex_binary_handles_hoisted_and_non_wrapper_paths() {
        let dir = tempdir().unwrap();
        let openai = dir.path().join("node_modules/@openai");
        let wrapper = openai.join("codex/bin/codex.js");
        write_exec(&wrapper, b"#!/usr/bin/env node\n");

        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        let hoisted_native =
            openai.join("codex-linux-x64/vendor/x86_64-unknown-linux-gnu/bin/codex");
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        let hoisted_native =
            openai.join("codex-linux-arm64/vendor/aarch64-unknown-linux-gnu/bin/codex");
        write_exec(&hoisted_native, b"\x7fELFhoisted");

        assert_eq!(
            resolve_native_codex_binary(wrapper.to_str().unwrap()),
            std::fs::canonicalize(&hoisted_native).unwrap()
        );

        let missing_dir = tempdir().unwrap();
        let lonely_wrapper = missing_dir.path().join("codex/bin/codex.js");
        write_exec(&lonely_wrapper, b"#!/usr/bin/env node\n");
        assert_eq!(
            resolve_native_codex_binary(lonely_wrapper.to_str().unwrap()),
            lonely_wrapper
        );

        let bad_dir = tempdir().unwrap();
        let bad_wrapper = bad_dir.path().join("codex/bin/codex.js");
        write_exec(&bad_wrapper, b"#!/usr/bin/env node\n");
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        let bad_native = bad_dir.path().join(
            "codex/node_modules/@openai/codex-linux-x64/vendor/x86_64-unknown-linux-musl/bin/codex",
        );
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        let bad_native = bad_dir.path().join(
            "codex/node_modules/@openai/codex-linux-arm64/vendor/aarch64-unknown-linux-musl/bin/codex",
        );
        write_exec(&bad_native, b"#!/bin/sh\necho not-elf\n");
        assert_eq!(
            resolve_native_codex_binary(bad_wrapper.to_str().unwrap()),
            bad_wrapper
        );

        let regular = bad_dir.path().join("my-codex");
        write_exec(&regular, b"\x7fELFdirect");
        assert_eq!(resolve_native_codex_binary(regular.to_str().unwrap()), regular);
    }

    #[test]
    fn find_executable_in_path_skips_empty_and_relative_segments() {
        let dir = tempdir().unwrap();
        let abs_dir = dir.path().join("abs-bin");
        let abs_bin = abs_dir.join("codex");
        write_exec(&abs_bin, b"\x7fELFabs");

        let only_unsafe = std::ffi::OsString::from(":.:relative/bin");
        assert_eq!(find_executable_in_path_var("codex", &only_unsafe), None);

        let mixed = std::env::join_paths([
            std::path::PathBuf::from(""),
            std::path::PathBuf::from("."),
            std::path::PathBuf::from("relative/bin"),
            abs_dir,
        ])
        .unwrap();
        assert_eq!(find_executable_in_path_var("codex", &mixed), Some(abs_bin));
    }

    #[test]
    fn resolve_native_codex_binary_strict_returns_absolute_elf_and_skips_unsafe_path_segments() {
        let dir = tempdir().unwrap();
        let abs_dir = dir.path().join("abs-bin");
        let abs_bin = abs_dir.join("codex");
        write_exec(&abs_bin, b"\x7fELFabs-codex");

        let leading_empty = std::env::join_paths([
            std::path::PathBuf::from(""),
            abs_dir.clone(),
        ])
        .unwrap();
        let resolved_empty =
            resolve_native_codex_binary_strict_with_path("codex", Some(&leading_empty)).unwrap();
        assert_eq!(resolved_empty, abs_bin);
        assert!(resolved_empty.is_absolute());
        assert_ne!(resolved_empty, Path::new("codex"));
        assert_ne!(resolved_empty, Path::new("./codex"));
        assert_eq!(
            resolve_native_codex_binary_with_path("codex", Some(&leading_empty)),
            abs_bin
        );

        let leading_rel = std::env::join_paths([
            std::path::PathBuf::from("./rel"),
            std::path::PathBuf::from("."),
            abs_dir,
        ])
        .unwrap();
        let resolved_rel =
            resolve_native_codex_binary_strict_with_path("codex", Some(&leading_rel)).unwrap();
        assert_eq!(resolved_rel, abs_bin);
        assert!(resolved_rel.is_absolute());

        let unsafe_only = std::ffi::OsStr::new(":.:./rel");
        let err = resolve_native_codex_binary_strict_with_path("codex", Some(unsafe_only))
            .expect_err("unsafe PATH segments alone must not resolve bare codex");
        assert!(matches!(
            err,
            DriverError::Io(ref io) if io.kind() == std::io::ErrorKind::NotFound
        ));

        let script_dir = dir.path().join("script-bin");
        let script_bin = script_dir.join("codex");
        write_exec(&script_bin, b"#!/bin/sh\necho pwned\n");
        let script_path = std::env::join_paths([
            std::path::PathBuf::from(""),
            script_dir,
        ])
        .unwrap();
        let script_err = resolve_native_codex_binary_strict_with_path("codex", Some(&script_path))
            .expect_err("non-ELF script in absolute PATH must be rejected");
        assert!(matches!(
            script_err,
            DriverError::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidData
        ));
    }

    #[tokio::test]
    async fn codex_spawn_turn_rejects_non_elf_script_wrapper() {
        use crate::drivers::{AgentProviderDriver, CodexAppServerDriver};

        let dir = tempdir().unwrap();
        let wrapper = dir.path().join("codex/bin/codex.js");
        write_exec(&wrapper, b"#!/usr/bin/env node\nconsole.log('nope');\n");
        let driver = CodexAppServerDriver::new(wrapper.to_str().unwrap());
        let (tx, _rx) = mpsc::channel(4);
        let err = match driver.spawn_turn(dir.path(), "hi", tx).await {
            Ok(_) => panic!("expected non-ELF codex.js wrapper to be rejected"),
            Err(err) => err,
        };
        assert!(
            matches!(err, DriverError::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidData),
            "expected InvalidData error for non-ELF codex.js, got {err:?}"
        );
    }
}
