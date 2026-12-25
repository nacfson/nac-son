mod acp;
mod claude;
mod codex;
mod framing;

pub use codex::resolve_native_codex_binary;

use std::future::Future;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use nacson_proto::DriverKind;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const READ_CHUNK_BYTES: usize = 8 * 1024;
const MAX_STDERR_TAIL_BYTES: usize = 16 * 1024;
const EXIT_GRACE_DURATION: Duration = Duration::from_millis(250);
const STDERR_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DriverEvent {
    TextDelta(String),
    ToolCallRequested {
        call_id: String,
        command_or_tool: String,
        requires_gate: bool,
    },
    TurnCompleted {
        tokens_used: Option<u64>,
    },
    TurnFailed(String),
}

#[derive(Debug, Error)]
pub enum DriverError {
    #[error("driver IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("driver protocol error: {0}")]
    Protocol(String),
    #[error("driver emitted invalid UTF-8: {0}")]
    InvalidUtf8(String),
    #[error("driver emitted invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("driver event channel closed")]
    ChannelClosed,
    #[error("driver line exceeded maximum size of {0} bytes")]
    LineTooLong(usize),
    #[error("driver process exited with code {0:?}")]
    ChildExited(Option<i32>),
    #[error("driver timed out during {0}")]
    Timeout(&'static str),
}

#[async_trait]
pub trait ActiveDriverTurn: Send {
    fn pid(&self) -> Option<u32>;
    async fn cancel(&mut self) -> Result<(), DriverError>;
    async fn wait(&mut self) -> Result<(), DriverError>;
}

#[async_trait]
pub trait AgentProviderDriver: Send + Sync {
    async fn spawn_turn(
        &self,
        cwd: &Path,
        prompt: &str,
        events_tx: mpsc::Sender<DriverEvent>,
    ) -> Result<Box<dyn ActiveDriverTurn>, DriverError>;
}

#[derive(Debug, Clone)]
pub struct AcpStdioDriver {
    pub binary: String,
    pub args: Vec<String>,
}

impl AcpStdioDriver {
    pub fn new(binary: impl Into<String>, args: Vec<String>) -> Self {
        Self {
            binary: binary.into(),
            args,
        }
    }
}

#[async_trait]
impl AgentProviderDriver for AcpStdioDriver {
    async fn spawn_turn(
        &self,
        cwd: &Path,
        prompt: &str,
        events_tx: mpsc::Sender<DriverEvent>,
    ) -> Result<Box<dyn ActiveDriverTurn>, DriverError> {
        let cwd_owned = cwd.to_path_buf();
        let prompt_owned = prompt.to_owned();
        spawn_process_turn(
            Path::new(&self.binary),
            &self.args,
            cwd,
            move |stdout, stdin| async move {
                acp::run_acp_turn(stdout, stdin, &cwd_owned, &prompt_owned, events_tx).await
            },
        )
    }
}

#[derive(Debug, Clone)]
pub struct ClaudeStreamJsonDriver {
    pub binary: String,
}

impl ClaudeStreamJsonDriver {
    pub fn new(binary: impl Into<String>) -> Self {
        Self {
            binary: binary.into(),
        }
    }
}

#[async_trait]
impl AgentProviderDriver for ClaudeStreamJsonDriver {
    async fn spawn_turn(
        &self,
        cwd: &Path,
        prompt: &str,
        events_tx: mpsc::Sender<DriverEvent>,
    ) -> Result<Box<dyn ActiveDriverTurn>, DriverError> {
        let args = [
            "--print",
            "--verbose",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
        ]
        .map(ToOwned::to_owned);
        let prompt_owned = prompt.to_owned();
        spawn_process_turn(
            Path::new(&self.binary),
            &args,
            cwd,
            move |stdout, stdin| async move {
                claude::run_claude_turn(stdout, stdin, &prompt_owned, events_tx).await
            },
        )
    }
}

#[derive(Debug, Clone)]
pub struct CodexAppServerDriver {
    pub binary: String,
}

impl CodexAppServerDriver {
    pub fn new(binary: impl Into<String>) -> Self {
        Self {
            binary: binary.into(),
        }
    }
}

#[async_trait]
impl AgentProviderDriver for CodexAppServerDriver {
    async fn spawn_turn(
        &self,
        cwd: &Path,
        prompt: &str,
        events_tx: mpsc::Sender<DriverEvent>,
    ) -> Result<Box<dyn ActiveDriverTurn>, DriverError> {
        let args = ["app-server".to_owned()];
        let binary = codex::resolve_native_codex_binary(&self.binary);
        let cwd_owned = cwd.to_path_buf();
        let prompt_owned = prompt.to_owned();
        spawn_process_turn(&binary, &args, cwd, move |stdout, stdin| async move {
            codex::run_codex_turn(stdout, stdin, &cwd_owned, &prompt_owned, events_tx).await
        })
    }
}

pub fn build_driver(kind: &DriverKind) -> Box<dyn AgentProviderDriver> {
    match kind {
        DriverKind::Acp { binary, args } => Box::new(AcpStdioDriver::new(binary, args.clone())),
        DriverKind::ClaudeStreamJson { binary } => Box::new(ClaudeStreamJsonDriver::new(binary)),
        DriverKind::CodexAppServer { binary } => Box::new(CodexAppServerDriver::new(binary)),
    }
}

struct ProcessTurn {
    pid: Option<u32>,
    child: Option<Child>,
    reader_task: Option<JoinHandle<Result<(), DriverError>>>,
    stderr_task: Option<JoinHandle<String>>,
}

impl Drop for ProcessTurn {
    fn drop(&mut self) {
        if let Some(task) = self.reader_task.take() {
            task.abort();
        }
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
        if let Some(mut child) = self.child.take() {
            crate::kill_process_group(child.id());
            let _ = child.start_kill();
        }
    }
}

#[async_trait]
impl ActiveDriverTurn for ProcessTurn {
    fn pid(&self) -> Option<u32> {
        self.pid
    }

    async fn cancel(&mut self) -> Result<(), DriverError> {
        if let Some(task) = self.reader_task.take() {
            task.abort();
            let _ = task.await;
        }
        if let Some(mut child) = self.child.take() {
            crate::kill_and_reap_child(&mut child).await;
        }
        if let Some(mut task) = self.stderr_task.take() {
            task.abort();
            let _ = tokio::time::timeout(STDERR_DRAIN_TIMEOUT, &mut task).await;
        }
        Ok(())
    }

    async fn wait(&mut self) -> Result<(), DriverError> {
        let reader_res = if let Some(task) = self.reader_task.take() {
            task.await
                .map_err(|e| DriverError::Protocol(format!("driver task panicked: {e}")))?
        } else {
            Ok(())
        };

        let (status, forced_stop) = if let Some(mut child) = self.child.take() {
            match tokio::time::timeout(EXIT_GRACE_DURATION, child.wait()).await {
                Ok(res) => (Some(res?), false),
                Err(_) => (crate::kill_and_reap_child(&mut child).await, true),
            }
        } else {
            (None, false)
        };

        let stderr_tail = if let Some(mut task) = self.stderr_task.take() {
            match tokio::time::timeout(STDERR_DRAIN_TIMEOUT, &mut task).await {
                Ok(res) => res.unwrap_or_default(),
                Err(_) => {
                    task.abort();
                    String::new()
                }
            }
        } else {
            String::new()
        };

        if let Err(err) = reader_res {
            if stderr_tail.trim().is_empty() {
                return Err(err);
            }
            return Err(DriverError::Protocol(format!(
                "{err}; stderr: {}",
                stderr_tail.trim()
            )));
        }

        // Only treat non-zero exit as an error when the child exited on its own.
        if !forced_stop
            && let Some(status) = status
            && !status.success()
        {
            return Err(DriverError::ChildExited(status.code()));
        }

        Ok(())
    }
}

fn spawn_process_turn<F, Fut>(
    binary: &Path,
    args: &[String],
    cwd: &Path,
    runner: F,
) -> Result<Box<dyn ActiveDriverTurn>, DriverError>
where
    F: FnOnce(ChildStdout, ChildStdin) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), DriverError>> + Send + 'static,
{
    let mut cmd = Command::new(binary);
    cmd.args(args)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd.spawn()?;

    let pid = child.id();
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| DriverError::Protocol("missing child stdin pipe".to_owned()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| DriverError::Protocol("missing child stdout pipe".to_owned()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| DriverError::Protocol("missing child stderr pipe".to_owned()))?;

    let stderr_task = tokio::spawn(drain_stderr_tail(stderr));
    let reader_task = tokio::spawn(runner(stdout, stdin));

    Ok(Box::new(ProcessTurn {
        pid,
        child: Some(child),
        reader_task: Some(reader_task),
        stderr_task: Some(stderr_task),
    }))
}

async fn drain_stderr_tail<R: tokio::io::AsyncRead + Unpin>(mut stderr: R) -> String {
    let mut tail = Vec::new();
    let mut buf = [0u8; 4096];
    while let Ok(n) = stderr.read(&mut buf).await {
        if n == 0 {
            break;
        }
        if n >= MAX_STDERR_TAIL_BYTES {
            tail.clear();
            tail.extend_from_slice(&buf[n - MAX_STDERR_TAIL_BYTES..n]);
        } else {
            let overflow = (tail.len() + n).saturating_sub(MAX_STDERR_TAIL_BYTES);
            if overflow > 0 {
                tail.drain(..overflow);
            }
            tail.extend_from_slice(&buf[..n]);
        }
    }
    String::from_utf8_lossy(&tail).into_owned()
}

async fn emit_events(
    events_tx: &mpsc::Sender<DriverEvent>,
    events: Vec<DriverEvent>,
) -> Result<(), DriverError> {
    for event in events {
        events_tx
            .send(event)
            .await
            .map_err(|_| DriverError::ChannelClosed)?;
    }
    Ok(())
}

#[cfg(test)]
fn parse_stream_with_chunk_size(
    protocol: &str,
    bytes: &[u8],
    chunk_size: usize,
) -> Result<Vec<DriverEvent>, DriverError> {
    assert!(chunk_size > 0);
    let mut decoder = framing::LineDecoder::default();
    let mut acp_parser = acp::AcpStreamParser::new();
    let mut claude_parser = claude::ClaudeStreamParser::new();
    let mut codex_parser = codex::CodexStreamParser::new();
    let mut events = Vec::new();

    for chunk in bytes.chunks(chunk_size) {
        for line in decoder.push(chunk)? {
            let batch = match protocol {
                "acp" => acp_parser.parse_line(&line)?,
                "claude" => claude_parser.parse_line(&line)?,
                "codex" => codex_parser.parse_line(&line)?,
                other => return Err(DriverError::Protocol(format!("unknown protocol: {other}"))),
            };
            events.extend(batch);
        }
    }
    if let Some(line) = decoder.finish()? {
        let batch = match protocol {
            "acp" => acp_parser.parse_line(&line)?,
            "claude" => claude_parser.parse_line(&line)?,
            "codex" => codex_parser.parse_line(&line)?,
            other => return Err(DriverError::Protocol(format!("unknown protocol: {other}"))),
        };
        events.extend(batch);
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nacson_oracle::fingerprint_structural_diff;
    use proptest::prelude::*;
    use std::path::PathBuf;

    fn corpus_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/oracle_corpus/driver_tapes")
    }

    async fn verify_single_stream_driver_tape_replay_zero_diff_fingerprints() {
        let cases = [
            ("acp", "acp_turn.ndjson", "acp_turn.expected.json"),
            (
                "claude",
                "claude_stream_json_turn.ndjson",
                "claude_stream_json_turn.expected.json",
            ),
            (
                "codex",
                "codex_app_server_turn.ndjson",
                "codex_app_server_turn.expected.json",
            ),
        ];

        for (protocol, tape_file, expected_file) in cases {
            let tape = std::fs::read(corpus_dir().join(tape_file)).unwrap();
            let expected_raw = std::fs::read_to_string(corpus_dir().join(expected_file)).unwrap();
            let oracle: serde_json::Value = serde_json::from_str(&expected_raw).unwrap();

            let whole_events = parse_stream_with_chunk_size(protocol, &tape, tape.len()).unwrap();
            let whole_json = serde_json::to_value(&whole_events).unwrap();
            let whole_diffs = fingerprint_structural_diff(protocol, &oracle, &whole_json);
            assert!(
                whole_diffs.is_empty(),
                "whole-stream diff fingerprints for {protocol}: {whole_diffs:?}"
            );

            for chunk_size in 1..=17 {
                let chunked_events =
                    parse_stream_with_chunk_size(protocol, &tape, chunk_size).unwrap();
                let chunked_json = serde_json::to_value(&chunked_events).unwrap();
                let diffs = fingerprint_structural_diff(protocol, &whole_json, &chunked_json);
                assert!(
                    diffs.is_empty(),
                    "chunk_size={chunk_size} diff fingerprints for {protocol}: {diffs:?}"
                );
            }
        }
    }

    fn utf8_and_control_strategy() -> impl Strategy<Value = String> {
        let piece = prop_oneof![
            "[a-zA-Z0-9 \"\\\\]{0,6}",
            Just("한글 테스트".to_owned()),
            Just("🚀✨🧪🦀".to_owned()),
            (0u8..=0x1f).prop_map(|b| (b as char).to_string()),
        ];
        prop::collection::vec(piece, 1..=12).prop_map(|parts| parts.concat())
    }

    async fn verify_proptest_utf8_and_json_escape_chunk_boundaries() {
        let mut runner = proptest::test_runner::TestRunner::new(proptest::test_runner::Config {
            cases: 64,
            ..proptest::test_runner::Config::default()
        });

        runner
            .run(
                &(utf8_and_control_strategy(), 1usize..=17, 1usize..=17),
                |(text, chunk_a, chunk_b)| {
                    let acp_line = serde_json::json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": "s",
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": text }
                            }
                        }
                    });
                    let claude_line = serde_json::json!({
                        "type": "stream_event",
                        "event": {
                            "type": "content_block_delta",
                            "delta": { "type": "text_delta", "text": text }
                        }
                    });
                    let codex_line = serde_json::json!({
                        "jsonrpc": "2.0",
                        "method": "item/agentMessage/delta",
                        "params": {
                            "threadId": "t",
                            "turnId": "u",
                            "itemId": "i",
                            "delta": text
                        }
                    });

                    for (protocol, payload) in [
                        ("acp", acp_line),
                        ("claude", claude_line),
                        ("codex", codex_line),
                    ] {
                        let wire = format!("{payload}\n");
                        let bytes = wire.as_bytes();
                        let a = parse_stream_with_chunk_size(protocol, bytes, chunk_a).unwrap();
                        let b = parse_stream_with_chunk_size(protocol, bytes, chunk_b).unwrap();
                        prop_assert_eq!(&a, &b);
                        prop_assert_eq!(a, vec![DriverEvent::TextDelta(text.clone())]);
                    }
                    Ok(())
                },
            )
            .unwrap();
    }

    #[tokio::test]
    async fn claude_stream_json_and_codex_app_server_and_acp_parse_single_stream_tapes_and_multibyte_splits() {
        verify_single_stream_driver_tape_replay_zero_diff_fingerprints().await;
        verify_proptest_utf8_and_json_escape_chunk_boundaries().await;
    }

    #[test]
    fn line_decoder_rejects_invalid_utf8_and_oversized_lines() {
        let mut decoder = framing::LineDecoder::default();
        assert!(matches!(
            decoder.push(b"\xff\xfe\n"),
            Err(DriverError::InvalidUtf8(_))
        ));

        let mut trailing = framing::LineDecoder::default();
        assert!(trailing.push(b"\xea\xb0").unwrap().is_empty());
        assert!(matches!(trailing.finish(), Err(DriverError::InvalidUtf8(_))));

        let mut oversized = framing::LineDecoder::default();
        let big = vec![b'a'; framing::MAX_LINE_BYTES + 1];
        assert!(matches!(
            oversized.push(&big),
            Err(DriverError::LineTooLong(framing::MAX_LINE_BYTES))
        ));
    }
}
