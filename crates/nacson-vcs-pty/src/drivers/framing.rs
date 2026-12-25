use serde_json::Value;
use tokio::io::AsyncWriteExt;

use super::DriverError;

pub const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub struct LineDecoder {
    buf: Vec<u8>,
}

impl LineDecoder {
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<String>, DriverError> {
        let mut lines = Vec::new();
        for &byte in chunk {
            if byte == b'\n' {
                if self.buf.last() == Some(&b'\r') {
                    self.buf.pop();
                }
                if !self.buf.is_empty() {
                    let raw = std::mem::take(&mut self.buf);
                    let line = String::from_utf8(raw)
                        .map_err(|e| DriverError::InvalidUtf8(e.to_string()))?;
                    if !line.trim().is_empty() {
                        lines.push(line);
                    }
                }
            } else {
                if self.buf.len() >= MAX_LINE_BYTES {
                    return Err(DriverError::LineTooLong(MAX_LINE_BYTES));
                }
                self.buf.push(byte);
            }
        }
        Ok(lines)
    }

    pub fn finish(&mut self) -> Result<Option<String>, DriverError> {
        if self.buf.last() == Some(&b'\r') {
            self.buf.pop();
        }
        if self.buf.is_empty() {
            return Ok(None);
        }
        let raw = std::mem::take(&mut self.buf);
        let line =
            String::from_utf8(raw).map_err(|e| DriverError::InvalidUtf8(e.to_string()))?;
        if line.trim().is_empty() {
            Ok(None)
        } else {
            Ok(Some(line))
        }
    }
}

pub async fn write_json_line<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    value: &Value,
) -> Result<(), DriverError> {
    let mut encoded = serde_json::to_vec(value)?;
    encoded.push(b'\n');
    writer.write_all(&encoded).await?;
    writer.flush().await?;
    Ok(())
}

pub fn json_rpc_error_message(error: &Value) -> String {
    error
        .get("message")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| error.to_string())
}

pub fn json_rpc_id_matches(msg_id: Option<&Value>, expected: u64) -> bool {
    msg_id.and_then(Value::as_u64) == Some(expected)
}

pub fn json_rpc_id_to_string(id: Option<&Value>) -> String {
    match id {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => "unknown".to_owned(),
    }
}
