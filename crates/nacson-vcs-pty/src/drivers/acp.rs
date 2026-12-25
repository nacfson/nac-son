use std::path::Path;

use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::sync::mpsc;

use super::framing::{
    LineDecoder, json_rpc_error_message, json_rpc_id_matches, json_rpc_id_to_string,
    write_json_line,
};
use super::{DriverError, DriverEvent, READ_CHUNK_BYTES, emit_events};

const INIT_ID: u64 = 1;
const SESSION_NEW_ID: u64 = 2;
const PROMPT_ID: u64 = 3;

#[derive(Default)]
pub struct AcpStreamParser {
    prompt_request_id: u64,
}

impl AcpStreamParser {
    pub fn new() -> Self {
        Self {
            prompt_request_id: PROMPT_ID,
        }
    }

    pub fn parse_line(&mut self, line: &str) -> Result<Vec<DriverEvent>, DriverError> {
        let value: Value = serde_json::from_str(line)?;
        let mut events = Vec::new();

        if let Some(method) = value.get("method").and_then(Value::as_str) {
            match method {
                "session/update" => {
                    if let Some(update) = value.pointer("/params/update") {
                        match update.get("sessionUpdate").and_then(Value::as_str) {
                            Some("agent_message_chunk") => {
                                if update.pointer("/content/type").and_then(Value::as_str)
                                    == Some("text")
                                    && let Some(text) =
                                        update.pointer("/content/text").and_then(Value::as_str)
                                {
                                    events.push(DriverEvent::TextDelta(text.to_owned()));
                                }
                            }
                            Some("tool_call") => {
                                let call_id = update
                                    .get("toolCallId")
                                    .and_then(Value::as_str)
                                    .unwrap_or("unknown")
                                    .to_owned();
                                let command_or_tool = update
                                    .pointer("/rawInput/command")
                                    .and_then(Value::as_str)
                                    .or_else(|| update.get("title").and_then(Value::as_str))
                                    .or_else(|| update.get("kind").and_then(Value::as_str))
                                    .unwrap_or("tool_call")
                                    .to_owned();
                                events.push(DriverEvent::ToolCallRequested {
                                    call_id,
                                    command_or_tool,
                                    requires_gate: false,
                                });
                            }
                            _ => {}
                        }
                    }
                }
                "session/request_permission" => {
                    let tool_call = value.pointer("/params/toolCall");
                    let call_id = tool_call
                        .and_then(|tc| tc.get("toolCallId"))
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| json_rpc_id_to_string(value.get("id")));
                    let command_or_tool = tool_call
                        .and_then(|tc| tc.pointer("/rawInput/command"))
                        .and_then(Value::as_str)
                        .or_else(|| tool_call.and_then(|tc| tc.get("title")).and_then(Value::as_str))
                        .or_else(|| tool_call.and_then(|tc| tc.get("kind")).and_then(Value::as_str))
                        .unwrap_or("permission_request")
                        .to_owned();
                    events.push(DriverEvent::ToolCallRequested {
                        call_id,
                        command_or_tool,
                        requires_gate: true,
                    });
                }
                _ => {}
            }
            return Ok(events);
        }

        if let Some(error) = value.get("error") {
            events.push(DriverEvent::TurnFailed(json_rpc_error_message(error)));
            return Ok(events);
        }

        if json_rpc_id_matches(value.get("id"), self.prompt_request_id)
            && let Some(result) = value.get("result")
        {
            events.push(DriverEvent::TurnCompleted {
                tokens_used: extract_acp_tokens(result),
            });
        }

        Ok(events)
    }
}

fn extract_acp_tokens(result: &Value) -> Option<u64> {
    let usage = result
        .get("usage")
        .or_else(|| result.pointer("/meta/usage"))?;
    if let Some(total) = usage.get("totalTokens").and_then(Value::as_u64) {
        return Some(total);
    }
    let input = usage.get("inputTokens").and_then(Value::as_u64);
    let output = usage.get("outputTokens").and_then(Value::as_u64);
    match (input, output) {
        (Some(i), Some(o)) => Some(i.saturating_add(o)),
        (Some(i), None) => Some(i),
        (None, Some(o)) => Some(o),
        (None, None) => None,
    }
}

pub async fn run_acp_turn<R, W>(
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
    write_json_line(&mut stdin, &init_req).await?;

    let mut decoder = LineDecoder::default();
    let mut parser = AcpStreamParser::new();
    let mut buf = [0u8; READ_CHUNK_BYTES];
    let mut stage = AcpStage::WaitInit;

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
                AcpStage::WaitInit => {
                    if let Some(error) = value.get("error") {
                        let msg = json_rpc_error_message(error);
                        let _ = events_tx.send(DriverEvent::TurnFailed(msg.clone())).await;
                        return Err(DriverError::Protocol(msg));
                    }
                    if json_rpc_id_matches(value.get("id"), INIT_ID) {
                        let new_req = json!({
                            "jsonrpc": "2.0",
                            "id": SESSION_NEW_ID,
                            "method": "session/new",
                            "params": {
                                "cwd": cwd.to_string_lossy(),
                                "mcpServers": []
                            }
                        });
                        write_json_line(&mut stdin, &new_req).await?;
                        stage = AcpStage::WaitSession;
                    }
                }
                AcpStage::WaitSession => {
                    if let Some(error) = value.get("error") {
                        let msg = json_rpc_error_message(error);
                        let _ = events_tx.send(DriverEvent::TurnFailed(msg.clone())).await;
                        return Err(DriverError::Protocol(msg));
                    }
                    if json_rpc_id_matches(value.get("id"), SESSION_NEW_ID) {
                        let session_id = value
                            .pointer("/result/sessionId")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                DriverError::Protocol("ACP session/new missing sessionId".to_owned())
                            })?;
                        let prompt_req = json!({
                            "jsonrpc": "2.0",
                            "id": PROMPT_ID,
                            "method": "session/prompt",
                            "params": {
                                "sessionId": session_id,
                                "prompt": [{ "type": "text", "text": prompt }]
                            }
                        });
                        write_json_line(&mut stdin, &prompt_req).await?;
                        stage = AcpStage::Streaming;
                    }
                }
                AcpStage::Streaming => {
                    let events = parser.parse_line(&line)?;
                    let terminal = events.iter().any(|ev| {
                        matches!(
                            ev,
                            DriverEvent::TurnCompleted { .. } | DriverEvent::TurnFailed(_)
                        )
                    });
                    emit_events(&events_tx, events).await?;

                    // Fail closed immediately so the server never blocks awaiting an interactive gate.
                    if value.get("method").and_then(Value::as_str)
                        == Some("session/request_permission")
                        && let Some(req_id) = value.get("id")
                    {
                        let reply = json!({
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": { "outcome": { "outcome": "cancelled" } }
                        });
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
                "ACP stream ended before session/prompt completed".to_owned(),
            ));
        }
    }
}

enum AcpStage {
    WaitInit,
    WaitSession,
    Streaming,
}
