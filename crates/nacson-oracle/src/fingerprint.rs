use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffFingerprint {
    pub stage: String,
    pub json_pointer: String,
    pub expected_type: String,
    pub actual_type: String,
    pub expected_byte_len: usize,
    pub actual_byte_len: usize,
    pub first_diff_byte_offset: usize,
    pub cluster_hash: String,
}

pub fn fingerprint_structural_diff(
    stage: &str,
    oracle: &Value,
    candidate: &Value,
) -> Vec<DiffFingerprint> {
    let mut diffs = Vec::new();
    collect_diffs(stage, "", Some(oracle), Some(candidate), &mut diffs);
    diffs
}

fn collect_diffs(
    stage: &str,
    pointer: &str,
    oracle: Option<&Value>,
    candidate: Option<&Value>,
    out: &mut Vec<DiffFingerprint>,
) {
    match (oracle, candidate) {
        (None, None) => {}
        (Some(exp), None) => out.push(build_fingerprint(
            stage,
            pointer,
            value_type(exp),
            "missing",
            value_byte_len(exp),
            0,
            0,
        )),
        (None, Some(act)) => out.push(build_fingerprint(
            stage,
            pointer,
            "missing",
            value_type(act),
            0,
            value_byte_len(act),
            0,
        )),
        (Some(Value::Object(exp_map)), Some(Value::Object(act_map))) => {
            let mut keys: BTreeSet<&str> = exp_map.keys().map(String::as_str).collect();
            keys.extend(act_map.keys().map(String::as_str));
            for key in keys {
                let child_ptr = format!("{pointer}/{}", escape_json_pointer(key));
                collect_diffs(stage, &child_ptr, exp_map.get(key), act_map.get(key), out);
            }
        }
        (Some(Value::Array(exp_arr)), Some(Value::Array(act_arr))) => {
            let max_len = exp_arr.len().max(act_arr.len());
            for idx in 0..max_len {
                let child_ptr = format!("{pointer}/{idx}");
                collect_diffs(stage, &child_ptr, exp_arr.get(idx), act_arr.get(idx), out);
            }
        }
        (Some(Value::String(exp_s)), Some(Value::String(act_s))) => {
            if exp_s != act_s {
                out.push(build_fingerprint(
                    stage,
                    pointer,
                    "string",
                    "string",
                    exp_s.len(),
                    act_s.len(),
                    first_diff_offset(exp_s.as_bytes(), act_s.as_bytes()),
                ));
            }
        }
        (Some(Value::Bool(exp_b)), Some(Value::Bool(act_b))) => {
            if exp_b != act_b {
                let exp_s = if *exp_b { "true" } else { "false" };
                let act_s = if *act_b { "true" } else { "false" };
                out.push(build_fingerprint(
                    stage,
                    pointer,
                    "boolean",
                    "boolean",
                    exp_s.len(),
                    act_s.len(),
                    0,
                ));
            }
        }
        (Some(Value::Number(exp_n)), Some(Value::Number(act_n))) => {
            if exp_n != act_n {
                let exp_s = exp_n.to_string();
                let act_s = act_n.to_string();
                out.push(build_fingerprint(
                    stage,
                    pointer,
                    "number",
                    "number",
                    exp_s.len(),
                    act_s.len(),
                    first_diff_offset(exp_s.as_bytes(), act_s.as_bytes()),
                ));
            }
        }
        (Some(Value::Null), Some(Value::Null)) => {}
        (Some(exp), Some(act)) => {
            out.push(build_fingerprint(
                stage,
                pointer,
                value_type(exp),
                value_type(act),
                value_byte_len(exp),
                value_byte_len(act),
                0,
            ));
        }
    }
}

fn build_fingerprint(
    stage: &str,
    pointer: &str,
    expected_type: &str,
    actual_type: &str,
    expected_byte_len: usize,
    actual_byte_len: usize,
    first_diff_byte_offset: usize,
) -> DiffFingerprint {
    let bucket = diff_bucket(first_diff_byte_offset);
    let mut hasher = blake3::Hasher::new();
    for part in [stage, pointer, expected_type, actual_type, bucket] {
        let bytes = part.as_bytes();
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    DiffFingerprint {
        stage: stage.to_owned(),
        json_pointer: pointer.to_owned(),
        expected_type: expected_type.to_owned(),
        actual_type: actual_type.to_owned(),
        expected_byte_len,
        actual_byte_len,
        first_diff_byte_offset,
        cluster_hash: hasher.finalize().to_hex().to_string(),
    }
}

fn value_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn value_byte_len(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        other => serde_json::to_string(other).map(|s| s.len()).unwrap_or(0),
    }
}

fn first_diff_offset(expected: &[u8], actual: &[u8]) -> usize {
    expected
        .iter()
        .zip(actual.iter())
        .position(|(a, b)| a != b)
        .unwrap_or_else(|| expected.len().min(actual.len()))
}

fn diff_bucket(offset: usize) -> &'static str {
    match offset {
        0 => "0",
        1..=15 => "1..15",
        16..=63 => "16..63",
        64..=255 => "64..255",
        _ => "256+",
    }
}

fn escape_json_pointer(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

#[cfg(test)]
mod tests {
    use super::build_fingerprint;

    #[test]
    fn cluster_hash_length_prefixes_parts_with_embedded_nul() {
        let first = build_fingerprint("a\0b", "/c", "string", "string", 1, 1, 0);
        let second = build_fingerprint("a", "b\0/c", "string", "string", 1, 1, 0);
        assert_ne!(first.cluster_hash, second.cluster_hash);
    }
}
