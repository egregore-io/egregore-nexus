// SPDX-License-Identifier: Apache-2.0
//! Closed, bounded JSONL vocabulary matching `nexus_pact_recorder.protocol`.

use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::io::BufRead;

pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_ID_BYTES: usize = 128;
pub const MAX_CHECKPOINT_BYTES: usize = 4096;

#[derive(Debug, Clone)]
pub struct RecorderError {
    pub code: String,
    pub message: String,
}

impl RecorderError {
    pub fn new(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: "Recorder request refused.".to_string(),
        }
    }
}

impl std::fmt::Display for RecorderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for RecorderError {}

pub type Result<T> = std::result::Result<T, RecorderError>;

#[inline]
pub fn require(condition: bool, code: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(RecorderError::new(code))
    }
}

pub fn require_fields(obj: &Map<String, Value>, expected: &[&str]) -> Result<()> {
    require(obj.len() == expected.len(), "invalid_request")?;
    for key in expected {
        require(obj.contains_key(*key), "invalid_request")?;
    }
    Ok(())
}

pub fn validate_identifier(value: &Value, recording: bool) -> Result<&str> {
    let s = value
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    validate_identifier_str(s, recording)?;
    Ok(s)
}

pub fn validate_identifier_str(s: &str, recording: bool) -> Result<()> {
    let size = s.len();
    require(
        size > 0 && size <= MAX_ID_BYTES && s != "." && s != "..",
        "invalid_request",
    )?;
    for ch in s.chars() {
        let ord = ch as u32;
        require(
            ord >= 32 && ord != 127 && ch != '/' && ch != '\\',
            "invalid_request",
        )?;
    }
    if recording {
        let mut chars = s.chars();
        let first = chars
            .next()
            .ok_or_else(|| RecorderError::new("invalid_request"))?;
        require(first.is_ascii_alphanumeric(), "invalid_request")?;
        for ch in chars {
            require(
                ch.is_ascii_alphanumeric() || ch == '_' || ch == '-',
                "invalid_request",
            )?;
        }
        let upper = s.to_ascii_uppercase();
        if matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || (upper.len() == 4
                && (upper.starts_with("COM") || upper.starts_with("LPT"))
                && upper.as_bytes()[3].is_ascii_digit())
        {
            return Err(RecorderError::new("invalid_request"));
        }
    }
    Ok(())
}

pub fn validate_checkpoint(value: &Value) -> Result<Option<&str>> {
    if value.is_null() {
        return Ok(None);
    }
    let s = value
        .as_str()
        .ok_or_else(|| RecorderError::new("invalid_request"))?;
    require(s.len() <= MAX_CHECKPOINT_BYTES, "invalid_request")?;
    Ok(Some(s))
}

pub fn is_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Encode any JSON value matching Python's
/// `json.dumps(v, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":")).encode() + b"\n"`.
pub fn encode_canonical_json_bytes(value: &Value, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(256);
    write_canonical_value(value, &mut out, limit)?;
    out.push(b'\n');
    require(out.len() <= limit, "frame_too_large")?;
    Ok(out)
}

pub fn encode_response(value: &Value) -> Result<Vec<u8>> {
    encode_canonical_json_bytes(value, MAX_FRAME_BYTES)
}

fn write_canonical_value(value: &Value, out: &mut Vec<u8>, limit: usize) -> Result<()> {
    require(out.len() <= limit, "frame_too_large")?;
    match value {
        Value::Null => out.extend_from_slice(b"null"),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.extend_from_slice(i.to_string().as_bytes());
            } else if let Some(u) = n.as_u64() {
                out.extend_from_slice(u.to_string().as_bytes());
            } else if let Some(f) = n.as_f64() {
                require(f.is_finite(), "invalid_request")?;
                out.extend_from_slice(n.to_string().as_bytes());
            } else {
                return Err(RecorderError::new("invalid_request"));
            }
        }
        Value::String(s) => write_ascii_escaped_string(s, out),
        Value::Array(arr) => {
            out.push(b'[');
            for (idx, item) in arr.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_canonical_value(item, out, limit)?;
            }
            out.push(b']');
        }
        Value::Object(map) => {
            out.push(b'{');
            let sorted: BTreeMap<&str, &Value> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            for (idx, (k, v)) in sorted.into_iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                write_ascii_escaped_string(k, out);
                out.push(b':');
                write_canonical_value(v, out, limit)?;
            }
            out.push(b'}');
        }
    }
    require(out.len() <= limit, "frame_too_large")?;
    Ok(())
}

fn write_ascii_escaped_string(s: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    for ch in s.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\x08' => out.extend_from_slice(b"\\b"),
            '\x0c' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                let code = c as u32;
                out.extend_from_slice(format!("\\u{:04x}", code).as_bytes());
            }
            c if (c as u32) < 0x80 => {
                out.push(c as u8);
            }
            c => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.extend_from_slice(format!("\\u{:04x}", unit).as_bytes());
                }
            }
        }
    }
    out.push(b'"');
}

pub fn decode_json(raw: &[u8]) -> Result<Value> {
    require(raw.len() <= MAX_FRAME_BYTES, "frame_too_large")?;
    let s = std::str::from_utf8(raw).map_err(|_| RecorderError::new("invalid_request"))?;
    let value: Value =
        serde_json::from_str(s).map_err(|_| RecorderError::new("invalid_request"))?;
    Ok(value)
}

pub fn read_frame<R: BufRead>(reader: &mut R) -> Result<Option<Vec<u8>>> {
    let mut buf = Vec::new();
    let mut total = 0usize;
    loop {
        let available = reader
            .fill_buf()
            .map_err(|_| RecorderError::new("recorder_failure"))?;
        if available.is_empty() {
            if total == 0 {
                return Ok(None);
            }
            return Ok(Some(buf));
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            let take = pos + 1;
            total += take;
            require(total <= MAX_FRAME_BYTES, "frame_too_large")?;
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            return Ok(Some(buf));
        } else {
            let take = available.len();
            total += take;
            require(total <= MAX_FRAME_BYTES, "frame_too_large")?;
            buf.extend_from_slice(available);
            reader.consume(take);
        }
    }
}

pub fn ok_response(request_id: Option<&str>, result: Value) -> Value {
    serde_json::json!({
        "version": 1,
        "request_id": request_id,
        "ok": true,
        "result": result,
    })
}

pub fn err_response(request_id: Option<&str>, err: &RecorderError) -> Value {
    serde_json::json!({
        "version": 1,
        "request_id": request_id,
        "ok": false,
        "error": {
            "code": err.code,
            "message": err.message,
        }
    })
}
