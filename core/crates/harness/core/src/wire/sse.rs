//! Incremental UTF-8, SSE, and JSON body framing. Never panics.

use serde_json::Value;

/// One framed item emitted by [`StreamFramer`].
#[derive(Debug, Clone, PartialEq)]
pub struct FramedItem {
    /// Parsed JSON value, or `Value::String` when the framed text is not valid JSON.
    pub payload: Value,
    /// Original framed JSON value or raw text before format-specific translation.
    pub original: Value,
}

/// Parse JSON text safely; empty text becomes `{}` and invalid JSON is passed on as a string.
pub fn safe_json(text: &str) -> Value {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Value::Object(serde_json::Map::new());
    }
    serde_json::from_str(trimmed).unwrap_or_else(|_| Value::String(text.to_string()))
}

/// Streaming byte framer handling arbitrary chunk splits (including cuts inside multi-byte UTF-8
/// characters), SSE event frames, and non-streaming JSON object or array responses.
#[derive(Debug, Default)]
pub struct StreamFramer {
    utf8_tail: Vec<u8>,
    line_buf: String,
    data_lines: Vec<String>,
    saw_sse: bool,
    plain_buf: String,
}

impl StreamFramer {
    /// Create a fresh streaming framer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Push a chunk of raw response bytes and return any completed SSE events.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<FramedItem> {
        if chunk.is_empty() {
            return Vec::new();
        }
        let decoded = self.decode_utf8_streaming(chunk);
        let mut out = Vec::new();
        self.process_text(&decoded, &mut out);
        out
    }

    /// Push a UTF-8 string slice and return any completed SSE events.
    pub fn push_str(&mut self, text: &str) -> Vec<FramedItem> {
        let mut out = Vec::new();
        self.process_text(text, &mut out);
        out
    }

    /// Flush any buffered UTF-8 bytes, trailing SSE event, or non-streaming JSON body.
    pub fn finish(&mut self) -> Vec<FramedItem> {
        let mut out = Vec::new();
        if !self.utf8_tail.is_empty() {
            let tail = String::from_utf8_lossy(&self.utf8_tail).into_owned();
            self.utf8_tail.clear();
            self.process_text(&tail, &mut out);
        }

        if self.saw_sse {
            if !self.line_buf.is_empty() {
                let mut line = std::mem::take(&mut self.line_buf);
                if line.ends_with('\r') {
                    line.pop();
                }
                if let Some(rest) = line.strip_prefix("data:") {
                    let val = rest.strip_prefix(' ').unwrap_or(rest);
                    self.data_lines.push(val.to_string());
                }
            }
            self.flush_sse_event(&mut out);
            return out;
        }

        let body = self.plain_buf.trim().to_string();
        self.plain_buf.clear();
        self.line_buf.clear();
        if body.is_empty() {
            return out;
        }

        match serde_json::from_str::<Value>(&body) {
            Ok(Value::Array(items)) => {
                for item in items {
                    out.push(FramedItem {
                        original: item.clone(),
                        payload: item,
                    });
                }
            }
            Ok(parsed) => {
                out.push(FramedItem {
                    original: parsed.clone(),
                    payload: parsed,
                });
            }
            Err(_) => {
                let val = Value::String(body);
                out.push(FramedItem {
                    original: val.clone(),
                    payload: val,
                });
            }
        }
        out
    }

    fn decode_utf8_streaming(&mut self, chunk: &[u8]) -> String {
        let mut buf = if self.utf8_tail.is_empty() {
            chunk.to_vec()
        } else {
            let mut combined = std::mem::take(&mut self.utf8_tail);
            combined.extend_from_slice(chunk);
            combined
        };

        let mut out = String::new();
        loop {
            match std::str::from_utf8(&buf) {
                Ok(valid) => {
                    out.push_str(valid);
                    break;
                }
                Err(err) => {
                    let valid_up_to = err.valid_up_to();
                    if valid_up_to > 0 {
                        if let Ok(valid) = std::str::from_utf8(&buf[..valid_up_to]) {
                            out.push_str(valid);
                        }
                    }
                    match err.error_len() {
                        Some(invalid_len) => {
                            out.push('\u{FFFD}');
                            buf.drain(..valid_up_to + invalid_len);
                        }
                        None => {
                            self.utf8_tail = buf[valid_up_to..].to_vec();
                            break;
                        }
                    }
                }
            }
        }
        out
    }

    fn process_text(&mut self, text: &str, out: &mut Vec<FramedItem>) {
        if text.is_empty() {
            return;
        }
        self.line_buf.push_str(text);
        if !self.saw_sse {
            self.plain_buf.push_str(text);
        }

        // Handle LF (`\n`), CRLF (`\r\n`, including split across chunks), and lone CR (`\r`).
        loop {
            let bytes = self.line_buf.as_bytes();
            let Some(pos) = bytes.iter().position(|&b| b == b'\n' || b == b'\r') else {
                break;
            };
            let sep = bytes[pos];
            let drain_end = if sep == b'\r' {
                if pos + 1 >= bytes.len() {
                    // Hold trailing `\r` until next byte arrives so split `\r\n` becomes one break.
                    break;
                }
                if bytes[pos + 1] == b'\n' {
                    pos + 2
                } else {
                    pos + 1
                }
            } else {
                pos + 1
            };

            let line = self.line_buf[..pos].to_string();
            self.line_buf.drain(..drain_end);

            if line.is_empty() {
                if self.saw_sse {
                    self.flush_sse_event(out);
                }
                continue;
            }
            if let Some(rest) = line.strip_prefix("data:") {
                self.saw_sse = true;
                self.plain_buf.clear();
                let val = rest.strip_prefix(' ').unwrap_or(rest);
                self.data_lines.push(val.to_string());
                continue;
            }
            if line.starts_with("event:")
                || line.starts_with("id:")
                || line.starts_with("retry:")
                || line.starts_with(':')
            {
                self.saw_sse = true;
                self.plain_buf.clear();
            }
        }
    }

    fn flush_sse_event(&mut self, out: &mut Vec<FramedItem>) {
        if self.data_lines.is_empty() {
            return;
        }
        let raw = self.data_lines.join("\n").trim().to_string();
        self.data_lines.clear();
        if raw.is_empty() || raw == "[DONE]" {
            return;
        }
        match serde_json::from_str::<Value>(&raw) {
            Ok(parsed) => out.push(FramedItem {
                payload: parsed,
                original: Value::String(raw),
            }),
            Err(_) => {
                let val = Value::String(raw);
                out.push(FramedItem {
                    payload: val.clone(),
                    original: val,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_split_utf8_and_crlf_sse_events() {
        let mut framer = StreamFramer::new();
        let payload = "event: content_block_delta\r\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hello 🚀 world\"}}\r\n\r\n";
        let bytes = payload.as_bytes();
        let mut items = Vec::new();
        // Feed 1 byte at a time to stress multi-byte UTF-8 and CRLF splitting.
        for b in bytes {
            items.extend(framer.push_bytes(&[*b]));
        }
        items.extend(framer.finish());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].payload["delta"]["text"], "hello 🚀 world");
    }

    #[test]
    fn frames_non_streaming_json_object_and_ignores_done_marker() {
        let mut json_framer = StreamFramer::new();
        assert!(json_framer.push_str("{\"type\":\"message\",\"role\":\"assistant\"}").is_empty());
        let done = json_framer.finish();
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].payload["type"], "message");

        let mut sse_framer = StreamFramer::new();
        let items = sse_framer.push_str("data: [DONE]\n\n");
        assert!(items.is_empty());
        assert!(sse_framer.finish().is_empty());
    }

    #[test]
    fn handles_lone_cr_and_split_crlf_delimiters() {
        let mut framer = StreamFramer::new();
        let mut items = Vec::new();
        for b in "event: message_start\rdata: {\"type\":\"message_start\"}\r\r".as_bytes() {
            items.extend(framer.push_bytes(&[*b]));
        }
        items.extend(framer.finish());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].payload["type"], "message_start");
    }
}
