use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::mpsc;

use super::framing::{LineDecoder, write_json_line};
use super::{DriverError, DriverEvent, READ_CHUNK_BYTES, emit_events};
use crate::guard::ReadOnlyCommandGuard;

#[derive(Default)]
pub struct ClaudeStreamParser {
    saw_stream_text_delta: bool,
}

impl ClaudeStreamParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn parse_line(&mut self, line: &str) -> Result<Vec<DriverEvent>, DriverError> {
        let value: Value = serde_json::from_str(line)?;
        let mut events = Vec::new();

        match value.get("type").and_then(Value::as_str) {
            Some("stream_event") => {
                if let Some(event) = value.get("event") {
                    match event.get("type").and_then(Value::as_str) {
                        Some("message_start") => {
                            self.saw_stream_text_delta = false;
                        }
                        Some("content_block_delta") => {
                            if event.pointer("/delta/type").and_then(Value::as_str)
                                == Some("text_delta")
                                && let Some(text) =
                                    event.pointer("/delta/text").and_then(Value::as_str)
                            {
                                self.saw_stream_text_delta = true;
                                events.push(DriverEvent::TextDelta(text.to_owned()));
                            }
                        }
                        _ => {}
                    }
                }
            }
            Some("assistant") => {
                let skip_text = self.saw_stream_text_delta;
                self.saw_stream_text_delta = false;
                if let Some(content) = value.pointer("/message/content").and_then(Value::as_array) {
                    for block in content {
                        match block.get("type").and_then(Value::as_str) {
                            Some("text") if !skip_text => {
                                if let Some(text) = block.get("text").and_then(Value::as_str) {
                                    events.push(DriverEvent::TextDelta(text.to_owned()));
                                }
                            }
                            Some("tool_use") => {
                                let call_id = block
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("unknown")
                                    .to_owned();
                                let tool_name = block
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or("tool_use");
                                let bash_cmd = (tool_name == "Bash")
                                    .then(|| block.pointer("/input/command").and_then(Value::as_str))
                                    .flatten();
                                let (command_or_tool, requires_gate) = match bash_cmd {
                                    Some(cmd) => (
                                        cmd.to_owned(),
                                        ReadOnlyCommandGuard::parse_and_validate(cmd).is_err(),
                                    ),
                                    None => (tool_name.to_owned(), true),
                                };
                                events.push(DriverEvent::ToolCallRequested {
                                    call_id,
                                    command_or_tool,
                                    requires_gate,
                                });
                            }
                            _ => {}
                        }
                    }
                }
            }
            Some("result") => {
                let is_error = value
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                    || value
                        .get("subtype")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.starts_with("error"));
                if is_error {
                    let msg = value
                        .get("result")
                        .and_then(Value::as_str)
                        .or_else(|| value.get("subtype").and_then(Value::as_str))
                        .unwrap_or("claude turn failed")
                        .to_owned();
                    events.push(DriverEvent::TurnFailed(msg));
                } else {
                    events.push(DriverEvent::TurnCompleted {
                        tokens_used: extract_claude_tokens(&value),
                    });
                }
            }
            _ => {}
        }

        Ok(events)
    }
}

fn extract_claude_tokens(value: &Value) -> Option<u64> {
    let usage = value.get("usage")?;
    let mut sum = 0u64;
    let mut saw_any = false;
    for key in [
        "input_tokens",
        "output_tokens",
        "cache_creation_input_tokens",
        "cache_read_input_tokens",
    ] {
        if let Some(n) = usage.get(key).and_then(Value::as_u64) {
            sum = sum.saturating_add(n);
            saw_any = true;
        }
    }
    if saw_any {
        Some(sum)
    } else {
        usage.get("total_tokens").and_then(Value::as_u64)
    }
}

pub async fn run_claude_turn<R, W>(
    mut stdout: R,
    mut stdin: W,
    prompt: &str,
    events_tx: mpsc::Sender<DriverEvent>,
) -> Result<(), DriverError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let msg = json!({
        "type": "user",
        "message": {
            "role": "user",
            "content": [{ "type": "text", "text": prompt }]
        }
    });
    write_json_line(&mut stdin, &msg).await?;
    // Close stdin so `claude --print --input-format stream-json` finishes after this single turn.
    drop(stdin);

    let mut decoder = LineDecoder::default();
    let mut parser = ClaudeStreamParser::new();
    let mut buf = [0u8; READ_CHUNK_BYTES];

    loop {
        let n = stdout.read(&mut buf).await?;
        let lines = if n == 0 {
            decoder.finish()?.into_iter().collect::<Vec<_>>()
        } else {
            decoder.push(&buf[..n])?
        };

        for line in lines {
            let events = parser.parse_line(&line)?;
            let terminal = events.iter().any(|ev| {
                matches!(
                    ev,
                    DriverEvent::TurnCompleted { .. } | DriverEvent::TurnFailed(_)
                )
            });
            emit_events(&events_tx, events).await?;
            if terminal {
                return Ok(());
            }
        }

        if n == 0 {
            return Err(DriverError::Protocol(
                "claude stream-json ended before result event".to_owned(),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_bash_gating_rejects_rg_hostname_bin() {
        let mut parser = ClaudeStreamParser::new();

        for (call_id, cmd, expected_gate) in [
            (
                "c1",
                "rg --hostname-bin=id --hyperlink-format='file://{host}{path}' --color=always -H -n edition Cargo.toml",
                true,
            ),
            ("c2", "rg --hostname-bin id Cargo.toml", true),
            ("c3", "rg -n ThreadId crates", false),
        ] {
            let line = json!({
                "type": "assistant",
                "message": {
                    "content": [{
                        "type": "tool_use",
                        "id": call_id,
                        "name": "Bash",
                        "input": { "command": cmd }
                    }]
                }
            })
            .to_string();
            let events = parser.parse_line(&line).unwrap();
            assert_eq!(
                events,
                vec![DriverEvent::ToolCallRequested {
                    call_id: call_id.to_owned(),
                    command_or_tool: cmd.to_owned(),
                    requires_gate: expected_gate,
                }]
            );
        }
    }
}
