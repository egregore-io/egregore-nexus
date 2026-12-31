//! Anthropic Messages wire format parser (streaming SSE, non-streaming JSON, usage/allowance,
//! rate-limit headers, and request structural extraction). Never panics.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::sse::{safe_json, StreamFramer};
use super::{
    header_value, parse_retry_after_ms, prompt_text_sha256, strip_system_reminders,
    NormalizedEvent, RateLimitWindow,
};

/// Extracted structural summary of an Anthropic Messages HTTP request body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AnthropicRequestSummary {
    pub model: Option<String>,
    pub system_text: String,
    pub system_head_sha256: Option<String>,
    pub max_tokens: Option<u64>,
    pub stream: Option<bool>,
    pub tool_count: usize,
    pub has_any_messages: bool,
    pub user_texts: Vec<String>,
    pub user_message_digests: Vec<String>,
    pub first_user_sha256: Option<String>,
    pub last_user_text: Option<String>,
    pub last_user_sha256: Option<String>,
    pub last_message_is_tool_result: bool,
    pub trailing_prompt_blocks: Vec<String>,
    pub trailing_tool_results: Vec<AnthropicToolResult>,
    pub metadata: Option<Map<String, Value>>,
}

/// One `tool_result` content block carried in the trailing user message of a continuation exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnthropicToolResult {
    pub tool_use_id: String,
    pub content: String,
    pub is_error: bool,
}

/// Parsed Anthropic response summary alongside ordered bare normalized events and originals.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AnthropicResponseParse {
    pub model: Option<String>,
    pub message_id: Option<String>,
    pub stop_reason: Option<String>,
    pub had_malformed_data: bool,
    pub events: Vec<(NormalizedEvent, Option<Value>)>,
}

fn clamp_percent(n: f64) -> f64 {
    n.clamp(0.0, 100.0)
}

fn round_clean(n: f64) -> f64 {
    if (n - n.round()).abs() < 1e-9 {
        n.round()
    } else {
        (n * 1000.0).round() / 1000.0
    }
}

fn finite_f64(val: Option<&Value>) -> Option<f64> {
    let v = val?;
    if let Some(n) = v.as_f64() {
        return n.is_finite().then_some(n);
    }
    if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return None;
        }
        return trimmed.parse::<f64>().ok().filter(|n| n.is_finite());
    }
    None
}

fn finite_str_f64(raw: Option<&str>) -> Option<f64> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    trimmed.parse::<f64>().ok().filter(|n| n.is_finite())
}

/// Extract concatenated plain text from Anthropic `content` (string or array of `text` blocks).
pub fn extract_text_from_content(content: &Value) -> String {
    if let Some(s) = content.as_str() {
        return s.to_string();
    }
    let Some(items) = content.as_array() else {
        return String::new();
    };
    let mut out = String::new();
    for block in items {
        if let Some(obj) = block.as_object() {
            if obj.get("type").and_then(Value::as_str) == Some("text") {
                if let Some(text) = obj.get("text").and_then(Value::as_str) {
                    out.push_str(text);
                }
            }
        }
    }
    out
}

/// Extract user text while skipping `tool_result` blocks and stripping `<system-reminder>` tags.
pub fn extract_clean_user_text(content: &Value) -> String {
    match content {
        Value::String(s) => strip_system_reminders(s),
        Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                if let Some(s) = item.as_str() {
                    let cleaned = strip_system_reminders(s);
                    if !cleaned.is_empty() {
                        parts.push(cleaned);
                    }
                } else if let Some(obj) = item.as_object() {
                    let block_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
                    if block_type == "tool_result" {
                        continue;
                    }
                    if let Some(t) = obj
                        .get("text")
                        .or_else(|| obj.get("input_text"))
                        .and_then(Value::as_str)
                    {
                        let cleaned = strip_system_reminders(t);
                        if !cleaned.is_empty() {
                            parts.push(cleaned);
                        }
                    } else if block_type == "image" || obj.contains_key("blobRef") {
                        if let Some(bref) = obj
                            .get("blobRef")
                            .or_else(|| obj.get("source").and_then(|s| s.get("blobRef")))
                            .and_then(Value::as_str)
                        {
                            parts.push(format!("[attachment:{bref}]"));
                        }
                    }
                }
            }
            parts.join("\n")
        }
        Value::Object(obj) => obj
            .get("text")
            .and_then(Value::as_str)
            .map(strip_system_reminders)
            .unwrap_or_default(),
        _ => String::new(),
    }
}

// Claude Code can append a queued message to a tool result. Only the
// specific queued-message envelope supplies candidates. The caller still
// needs a pending tool ID and a fresh, matching prompt reference.
pub fn queued_messages(result: &str) -> impl Iterator<Item = &str> {
    result.split_inclusive(REMINDER_END).filter_map(|part| queued_envelope(part).map(|(_, text)| text))
}

const REMINDER_END: &str = "</system-reminder>";

fn queued_envelope(part: &str) -> Option<(&str, &str)> {
    const INTRO: &str = "The user sent a new message while you were working:\n";
    const FOOTER: &str = "\n\nThis is how Claude Code surfaces messages the user sends mid-turn";
    let (before, body) = part.strip_suffix(REMINDER_END)?.rsplit_once("<system-reminder>")?;
    let message = body.trim().strip_prefix(INTRO)?;
    let (text, _) = message.rsplit_once(FOOTER)?;
    (!text.trim().is_empty()).then_some((before, text))
}

/// Remove only the envelopes promoted to user input, preserving every
/// other byte of the tool output, including unrelated system reminders.
pub fn separate_queued_messages(result: &str, mut promoted: impl FnMut(&str, usize, usize) -> bool) -> String {
    let mut output = String::with_capacity(result.len());
    let mut offset = 0;
    for part in result.split_inclusive(REMINDER_END) {
        offset += part.len();
        if let Some((before, text)) = queued_envelope(part) {
            let length = part.len() - before.len();
            if promoted(text, offset - length, length) {
                output.push_str(before);
                continue;
            }
        }
        output.push_str(part);
    }
    output
}

fn flatten_tool_result_content(content: Option<&Value>) -> String {
    let Some(val) = content else {
        return String::new();
    };
    match val {
        Value::String(s) => s.clone(),
        Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                if let Some(s) = item.as_str() {
                    parts.push(s.to_string());
                } else if let Some(obj) = item.as_object() {
                    if let Some(t) = obj.get("text").and_then(Value::as_str) {
                        parts.push(t.to_string());
                    } else if let Some(bref) = obj
                        .get("blobRef")
                        .or_else(|| obj.get("source").and_then(|s| s.get("blobRef")))
                        .and_then(Value::as_str)
                    {
                        parts.push(format!("[attachment:{bref}]"));
                    }
                }
            }
            parts.join("\n")
        }
        other => other.to_string(),
    }
}

fn extract_system_text(obj: &Map<String, Value>) -> String {
    match obj.get("system") {
        Some(Value::String(s)) => strip_system_reminders(s),
        Some(Value::Array(items)) => {
            let mut parts = Vec::new();
            for item in items {
                if let Some(s) = item.as_str() {
                    let cleaned = strip_system_reminders(s);
                    if !cleaned.is_empty() {
                        parts.push(cleaned);
                    }
                } else if let Some(block) = item.as_object() {
                    if let Some(t) = block.get("text").and_then(Value::as_str) {
                        let cleaned = strip_system_reminders(t);
                        if !cleaned.is_empty() {
                            parts.push(cleaned);
                        }
                    }
                }
            }
            parts.join("\n")
        }
        _ => String::new(),
    }
}

/// Extract structural fields from an Anthropic Messages JSON request body.
pub fn summarize_anthropic_request(req_json: &Value) -> Option<AnthropicRequestSummary> {
    let obj = req_json.as_object()?;
    let mut summary = AnthropicRequestSummary {
        model: obj
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        system_text: extract_system_text(obj),
        max_tokens: obj.get("max_tokens").and_then(Value::as_u64),
        stream: obj.get("stream").and_then(Value::as_bool),
        tool_count: obj
            .get("tools")
            .and_then(Value::as_array)
            .map_or(0, Vec::len),
        metadata: obj.get("metadata").and_then(Value::as_object).cloned(),
        ..Default::default()
    };

    if !summary.system_text.is_empty() {
        let head: String = summary.system_text.chars().take(512).collect();
        summary.system_head_sha256 = Some(prompt_text_sha256(&head));
    }

    if let Some(messages) = obj.get("messages").and_then(Value::as_array) {
        summary.has_any_messages = !messages.is_empty();
        for msg in messages {
            let Some(mobj) = msg.as_object() else {
                continue;
            };
            if mobj.get("role").and_then(Value::as_str) == Some("user") {
                if let Some(content) = mobj.get("content") {
                    // Retain the occurrence in later history too, so two equal
                    // prompts at consecutive tool boundaries remain distinct.
                    for block in content.as_array().into_iter().flatten() {
                        if block["type"] == "tool_result" {
                            let result = &block["content"];
                            let parts = result.as_array().into_iter().flatten().filter_map(|part| {
                                part.as_str().or_else(|| part["text"].as_str())
                            });
                            for text in result.as_str().into_iter().chain(parts) {
                                summary.user_message_digests.extend(
                                    queued_messages(text).map(prompt_text_sha256),
                                );
                            }
                        }
                    }
                    let cleaned = extract_clean_user_text(content);
                    if !cleaned.is_empty() {
                        summary.user_message_digests.push(prompt_text_sha256(&cleaned));
                        summary.user_texts.push(cleaned);
                    }
                }
            }
        }

        if let Some(first) = summary.user_texts.first() {
            summary.first_user_sha256 = Some(prompt_text_sha256(first));
        }
        if let Some(last) = summary.user_texts.last() {
            summary.last_user_text = Some(last.clone());
            summary.last_user_sha256 = Some(prompt_text_sha256(last));
        }

        // Skip any trailing `role: "system"` messages (e.g. Claude Code `<total_tokens>` blocks)
        // when inspecting the latest conversational message for `tool_result` continuation.
        if let Some(last_msg) = messages
            .iter()
            .rev()
            .filter_map(Value::as_object)
            .find(|m| m.get("role").and_then(Value::as_str) != Some("system"))
        {
            if last_msg.get("role").and_then(Value::as_str) == Some("user") {
                if let Some(items) = last_msg.get("content").and_then(Value::as_array) {
                    let mut tool_results = Vec::new();
                    let mut saw_tool_result = false;
                    let mut saw_non_tool_text = false;
                    for item in items {
                        let Some(bobj) = item.as_object() else {
                            continue;
                        };
                        match bobj.get("type").and_then(Value::as_str) {
                            Some("tool_result") => {
                                saw_tool_result = true;
                                let raw_id = bobj
                                    .get("tool_use_id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("");
                                if !raw_id.trim().is_empty() {
                                    tool_results.push(AnthropicToolResult {
                                        tool_use_id: raw_id.to_string(),
                                        content: flatten_tool_result_content(bobj.get("content")),
                                        is_error: bobj
                                            .get("is_error")
                                            .and_then(Value::as_bool)
                                            .unwrap_or(false),
                                    });
                                }
                            }
                            Some("text") => {
                                let text = bobj
                                    .get("text")
                                    .and_then(Value::as_str)
                                    .map(strip_system_reminders)
                                    .unwrap_or_default();
                                if !text.is_empty() {
                                    saw_non_tool_text = true;
                                    summary.trailing_prompt_blocks.push(text);
                                }
                            }
                            _ => {}
                        }
                    }
                    if saw_tool_result {
                        summary.last_message_is_tool_result = !saw_non_tool_text;
                        summary.trailing_tool_results = tool_results;
                    }
                }
            }
        }
    }

    Some(summary)
}

/// Extract Anthropic rate-limit events from HTTP response headers.
pub fn limits_from_headers(
    headers: &[(String, String)],
    now_ms: i64,
) -> Vec<NormalizedEvent> {
    let mut windows = Vec::new();
    for label in ["5h", "7d"] {
        let used_raw = finite_str_f64(header_value(
            headers,
            &format!("anthropic-ratelimit-unified-{label}-utilization"),
        ));
        let reset_raw = finite_str_f64(header_value(
            headers,
            &format!("anthropic-ratelimit-unified-{label}-reset"),
        ));
        let status = header_value(
            headers,
            &format!("anthropic-ratelimit-unified-{label}-status"),
        )
        .map(ToOwned::to_owned);
        if used_raw.is_some() || reset_raw.is_some() || status.is_some() {
            windows.push(RateLimitWindow {
                window: label.to_string(),
                used_percent: used_raw.map(|u| round_clean(clamp_percent(u * 100.0))),
                resets_at_unix_sec: reset_raw.map(|r| r.trunc() as i64),
                status,
                window_seconds: None,
            });
        }
    }
    let retry_after_ms = parse_retry_after_ms(headers, now_ms);
    if windows.is_empty() && retry_after_ms.is_none() {
        return Vec::new();
    }
    vec![NormalizedEvent::Limit {
        windows,
        retry_after_ms,
    }]
}

fn parse_rfc3339_unix_sec(raw: &str) -> Option<i64> {
    // Parse standard ISO-8601/RFC-3339 timestamps such as "2026-12-30T15:00:00Z" or "+00:00".
    let trimmed = raw.trim();
    if trimmed.len() < 19 {
        return None;
    }
    let bytes = trimmed.as_bytes();
    if bytes.get(4) != Some(&b'-')
        || bytes.get(7) != Some(&b'-')
        || (bytes.get(10) != Some(&b'T') && bytes.get(10) != Some(&b' '))
        || bytes.get(13) != Some(&b':')
        || bytes.get(16) != Some(&b':')
    {
        return None;
    }
    let year: i64 = trimmed.get(0..4)?.parse().ok()?;
    let month: u32 = trimmed.get(5..7)?.parse().ok()?;
    let day: u32 = trimmed.get(8..10)?.parse().ok()?;
    let hour: i64 = trimmed.get(11..13)?.parse().ok()?;
    let min: i64 = trimmed.get(14..16)?.parse().ok()?;
    let sec: i64 = trimmed.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }

    let rest = trimmed.get(19..)?;
    let tz_start = rest.find(['Z', 'z', '+', '-'])?;
    let tz = rest.get(tz_start..)?;
    let offset_sec: i64 = if tz == "Z" || tz == "z" {
        0
    } else if tz.len() >= 6 && tz.as_bytes().get(3) == Some(&b':') {
        let sign = if tz.starts_with('-') { -1 } else { 1 };
        let oh: i64 = tz.get(1..3)?.parse().ok()?;
        let om: i64 = tz.get(4..6)?.parse().ok()?;
        sign * (oh * 3600 + om * 60)
    } else {
        return None;
    };

    // Howard Hinnant's civil-from-days inverse (days since 1970-01-01).
    let y = year - i64::from(month <= 2);
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hour * 3600 + min * 60 + sec - offset_sec)
}

fn parse_allowance(raw: &Map<String, Value>) -> Vec<RateLimitWindow> {
    let root = raw
        .get("rate_limits")
        .and_then(Value::as_object)
        .unwrap_or(raw);
    const HOUR: u64 = 3600;
    let specs: [(&str, &str, u64); 5] = [
        ("5h", "five_hour", 5 * HOUR),
        ("7d", "seven_day", 7 * 24 * HOUR),
        ("7d_opus", "seven_day_opus", 7 * 24 * HOUR),
        ("7d_sonnet", "seven_day_sonnet", 7 * 24 * HOUR),
        ("7d_oauth_apps", "seven_day_oauth_apps", 7 * 24 * HOUR),
    ];
    let mut windows = Vec::new();
    for (label, key, window_seconds) in specs {
        let Some(slot) = root.get(key).and_then(Value::as_object) else {
            continue;
        };
        let used = finite_f64(slot.get("utilization"));
        let reset_raw = slot
            .get("resets_at")
            .or_else(|| slot.get("resetsAt"))
            .and_then(Value::as_str);
        let resets_at_unix_sec = reset_raw.and_then(parse_rfc3339_unix_sec);
        if used.is_none() && resets_at_unix_sec.is_none() {
            continue;
        }
        let pct = used.map(|u| round_clean(clamp_percent(u)));
        let status = if pct.is_some_and(|p| p >= 100.0) {
            Some("exhausted".to_string())
        } else {
            None
        };
        windows.push(RateLimitWindow {
            window: label.to_string(),
            used_percent: pct,
            resets_at_unix_sec,
            status,
            window_seconds: Some(window_seconds),
        });
    }
    windows
}

#[derive(Debug, Clone)]
struct PendingTool {
    id: String,
    tool: String,
    input: String,
}

/// Incremental Anthropic Messages SSE/JSON response reader.
#[derive(Debug, Default)]
pub struct AnthropicStreamReader {
    framer: StreamFramer,
    tools: BTreeMap<usize, PendingTool>,
    input_tokens: u64,
    output_tokens: u64,
    cached_tokens: u64,
    cache_write_tokens: u64,
    model: Option<String>,
    message_id: Option<String>,
    stop_reason: Option<String>,
    had_malformed_data: bool,
}

/// Incremental live-preview event emitted per SSE chunk before a tool call completes.
///
/// Unlike [`NormalizedEvent::ToolCall`], which is emitted once on `content_block_stop` for
/// durable recording, these events let live UIs show Claude thinking notes and tool commands
/// from the first streamed byte without duplicating finished tool calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum AnthropicLiveBlockEvent {
    TextDelta {
        value: String,
    },
    ThinkingDelta {
        value: String,
    },
    ToolUseStart {
        index: usize,
        id: String,
        tool: String,
        initial_input: String,
    },
    ToolUseInputDelta {
        index: usize,
        id: String,
        tool: String,
        partial_json: String,
    },
    ToolUseStop {
        index: usize,
        id: String,
        tool: String,
        input: Value,
    },
    /// Emitted at EOF for a tool block that started without a matching `content_block_stop`.
    ToolUseInterrupted {
        index: usize,
        id: String,
        tool: String,
    },
}

impl AnthropicStreamReader {
    /// Create a fresh Anthropic stream reader.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed a chunk of response bytes and return incremental live-preview events (including
    /// `tool_use` start and `partial_json` deltas) while updating the same internal state.
    ///
    /// Live (`push_live_bytes` / `finish_live`) and durable (`push_bytes` / `finish`) methods
    /// consume the same internal `StreamFramer`; callers needing both should use separate readers.
    pub fn push_live_bytes(&mut self, chunk: &[u8]) -> Vec<AnthropicLiveBlockEvent> {
        let mut out = Vec::new();
        for item in self.framer.push_bytes(chunk) {
            self.handle_live_payload(&item.payload, &mut out);
        }
        out
    }

    /// Flush buffered stream data as live-preview events.
    ///
    /// [`AnthropicLiveBlockEvent::ToolUseStop`] is emitted strictly for real `content_block_stop`
    /// events (including one flushed from the buffer on EOF). Any tool block still open without a
    /// matching `content_block_stop` emits [`AnthropicLiveBlockEvent::ToolUseInterrupted`] instead.
    pub fn finish_live(&mut self) -> Vec<AnthropicLiveBlockEvent> {
        let mut out = Vec::new();
        for item in self.framer.finish() {
            self.handle_live_payload(&item.payload, &mut out);
        }
        let open_tools = std::mem::take(&mut self.tools);
        for (index, tool) in open_tools {
            out.push(AnthropicLiveBlockEvent::ToolUseInterrupted {
                index,
                id: tool.id,
                tool: tool.tool,
            });
        }
        out
    }

    fn handle_live_payload(&mut self, payload: &Value, out: &mut Vec<AnthropicLiveBlockEvent>) {
        let Some(obj) = payload.as_object() else {
            self.had_malformed_data = true;
            return;
        };
        let event_type = obj.get("type").and_then(Value::as_str);
        match event_type {
            Some("content_block_start") => {
                let is_tool_use = obj
                    .get("content_block")
                    .and_then(Value::as_object)
                    .and_then(|b| b.get("type"))
                    .and_then(Value::as_str)
                    == Some("tool_use");
                let index = obj.get("index").and_then(Value::as_u64).map(|i| i as usize);
                let _ = self.handle_payload(payload);
                if is_tool_use {
                    if let Some(index) = index {
                        if let Some(tool) = self.tools.get(&index) {
                            out.push(AnthropicLiveBlockEvent::ToolUseStart {
                                index,
                                id: tool.id.clone(),
                                tool: tool.tool.clone(),
                                initial_input: tool.input.clone(),
                            });
                        }
                    }
                }
            }
            Some("content_block_delta") => {
                let index = obj.get("index").and_then(Value::as_u64).map(|i| i as usize);
                let partial_json = obj
                    .get("delta")
                    .and_then(Value::as_object)
                    .and_then(|d| d.get("partial_json"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                for ev in self.handle_payload(payload) {
                    match ev {
                        NormalizedEvent::Text { value } => {
                            out.push(AnthropicLiveBlockEvent::TextDelta { value });
                        }
                        NormalizedEvent::Thinking { value } => {
                            out.push(AnthropicLiveBlockEvent::ThinkingDelta { value });
                        }
                        _ => {}
                    }
                }
                if let (Some(index), Some(partial_json)) = (index, partial_json) {
                    if let Some(tool) = self.tools.get(&index) {
                        out.push(AnthropicLiveBlockEvent::ToolUseInputDelta {
                            index,
                            id: tool.id.clone(),
                            tool: tool.tool.clone(),
                            partial_json,
                        });
                    }
                }
            }
            Some("content_block_stop") => {
                let index = obj.get("index").and_then(Value::as_u64).map(|i| i as usize);
                for ev in self.handle_payload(payload) {
                    if let (Some(index), NormalizedEvent::ToolCall { id, tool, input, .. }) =
                        (index, ev)
                    {
                        out.push(AnthropicLiveBlockEvent::ToolUseStop {
                            index,
                            id,
                            tool,
                            input,
                        });
                    }
                }
            }
            _ => {
                let _ = self.handle_payload(payload);
            }
        }
    }

    /// Feed a chunk of response bytes and return any normalized events produced so far.
    ///
    /// Live (`push_live_bytes` / `finish_live`) and durable (`push_bytes` / `finish`) methods
    /// consume the same internal `StreamFramer`; callers needing both should use separate readers.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<(NormalizedEvent, Option<Value>)> {
        let mut out = Vec::new();
        for item in self.framer.push_bytes(chunk) {
            let mut orig = Some(item.original);
            for ev in self.handle_payload(&item.payload) {
                out.push((ev, orig.take()));
            }
        }
        out
    }

    /// Flush buffered stream data and close any open tool-use blocks.
    pub fn finish(&mut self) -> Vec<(NormalizedEvent, Option<Value>)> {
        let mut out = Vec::new();
        for item in self.framer.finish() {
            let mut orig = Some(item.original);
            for ev in self.handle_payload(&item.payload) {
                out.push((ev, orig.take()));
            }
        }
        let open_tools = std::mem::take(&mut self.tools);
        for (_idx, tool) in open_tools {
            out.push((
                NormalizedEvent::ToolCall {
                    id: tool.id,
                    tool: tool.tool,
                    role: None,
                    input: safe_json(&tool.input),
                },
                None,
            ));
        }
        out
    }

    pub fn model(&self) -> Option<&str> {
        self.model.as_deref()
    }

    pub fn message_id(&self) -> Option<&str> {
        self.message_id.as_deref()
    }

    pub fn stop_reason(&self) -> Option<&str> {
        self.stop_reason.as_deref()
    }

    pub fn had_malformed_data(&self) -> bool {
        self.had_malformed_data
    }

    fn update_usage(&mut self, u: &Map<String, Value>) {
        if let Some(n) = u.get("input_tokens").and_then(Value::as_u64) {
            self.input_tokens = self.input_tokens.max(n);
        }
        if let Some(n) = u.get("output_tokens").and_then(Value::as_u64) {
            self.output_tokens = self.output_tokens.max(n);
        }
        if let Some(n) = u.get("cache_read_input_tokens").and_then(Value::as_u64) {
            self.cached_tokens = self.cached_tokens.max(n);
        }
        if let Some(n) = u.get("cache_creation_input_tokens").and_then(Value::as_u64) {
            self.cache_write_tokens = self.cache_write_tokens.max(n);
        }
    }

    fn handle_payload(&mut self, raw: &Value) -> Vec<NormalizedEvent> {
        let Some(obj) = raw.as_object() else {
            self.had_malformed_data = true;
            return vec![NormalizedEvent::Unknown {
                original: Some(raw.clone()),
                blob_ref: None,
            }];
        };

        let event_type = obj.get("type").and_then(Value::as_str);

        // Request body shaped object: `{ messages: [...] }` without `type`.
        if event_type.is_none() && obj.get("messages").is_some_and(Value::is_array) {
            if let Some(m) = obj
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                self.model = Some(m.to_string());
            }
            if let Some(messages) = obj.get("messages").and_then(Value::as_array) {
                for msg in messages.iter().rev() {
                    if let Some(mobj) = msg.as_object() {
                        if mobj.get("role").and_then(Value::as_str) == Some("user") {
                            let text = mobj
                                .get("content")
                                .map(extract_text_from_content)
                                .unwrap_or_default();
                            return vec![NormalizedEvent::Message {
                                role: "user".to_string(),
                                text,
                                id: None,
                                model: self.model.clone(),
                            }];
                        }
                    }
                }
            }
            return Vec::new();
        }

        // Allowance response JSON (`/api/oauth/usage`).
        if event_type.is_none()
            && (obj.contains_key("five_hour")
                || obj.contains_key("seven_day")
                || obj.contains_key("rate_limits"))
        {
            let windows = parse_allowance(obj);
            return if windows.is_empty() {
                vec![NormalizedEvent::Unknown {
                    original: Some(raw.clone()),
                    blob_ref: None,
                }]
            } else {
                vec![NormalizedEvent::Limit {
                    windows,
                    retry_after_ms: None,
                }]
            };
        }

        match event_type {
            Some("message_start") => {
                let msg = obj.get("message").and_then(Value::as_object);
                let mut current_id = None;
                if let Some(msg) = msg {
                    if let Some(m) = msg
                        .get("model")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        self.model = Some(m.to_string());
                    }
                    if let Some(id) = msg
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        current_id = Some(id.to_string());
                        self.message_id = current_id.clone();
                    }
                    if let Some(u) = msg.get("usage").and_then(Value::as_object) {
                        self.update_usage(u);
                    }
                }
                vec![NormalizedEvent::Message {
                    role: "assistant".to_string(),
                    text: String::new(),
                    id: current_id,
                    model: self.model.clone(),
                }]
            }
            Some("content_block_start") => {
                let block = obj.get("content_block").and_then(Value::as_object);
                let index = obj.get("index").and_then(Value::as_u64).map(|i| i as usize);
                if let (Some(block), Some(index)) = (block, index) {
                    if block.get("type").and_then(Value::as_str) == Some("tool_use") {
                        let initial_input = match block.get("input") {
                            Some(Value::Object(map)) if !map.is_empty() => {
                                Value::Object(map.clone()).to_string()
                            }
                            _ => String::new(),
                        };
                        self.tools.insert(
                            index,
                            PendingTool {
                                id: block
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string(),
                                tool: block
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string(),
                                input: initial_input,
                            },
                        );
                    }
                }
                Vec::new()
            }
            Some("content_block_delta") => {
                let Some(delta) = obj.get("delta").and_then(Value::as_object) else {
                    return Vec::new();
                };
                if let Some(text) = delta.get("text").and_then(Value::as_str) {
                    if !text.is_empty() {
                        return vec![NormalizedEvent::Text {
                            value: text.to_string(),
                        }];
                    }
                }
                if let Some(thinking) = delta.get("thinking").and_then(Value::as_str) {
                    if !thinking.is_empty() {
                        return vec![NormalizedEvent::Thinking {
                            value: thinking.to_string(),
                        }];
                    }
                }
                if let Some(partial) = delta.get("partial_json").and_then(Value::as_str) {
                    if let Some(idx) = obj.get("index").and_then(Value::as_u64).map(|i| i as usize)
                    {
                        if let Some(tool) = self.tools.get_mut(&idx) {
                            tool.input.push_str(partial);
                        }
                    }
                }
                Vec::new()
            }
            Some("content_block_stop") => {
                let Some(idx) = obj.get("index").and_then(Value::as_u64).map(|i| i as usize) else {
                    return Vec::new();
                };
                match self.tools.remove(&idx) {
                    Some(tool) => vec![NormalizedEvent::ToolCall {
                        id: tool.id,
                        tool: tool.tool,
                        role: None,
                        input: safe_json(&tool.input),
                    }],
                    None => Vec::new(),
                }
            }
            Some("message_delta") => {
                if let Some(delta) = obj.get("delta").and_then(Value::as_object) {
                    if let Some(sr) = delta
                        .get("stop_reason")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        self.stop_reason = Some(sr.to_string());
                    }
                }
                if let Some(u) = obj.get("usage").and_then(Value::as_object) {
                    self.update_usage(u);
                }
                vec![NormalizedEvent::Usage {
                    input: self.input_tokens,
                    output: self.output_tokens,
                    cached: self.cached_tokens,
                    cache_write: (self.cache_write_tokens > 0).then_some(self.cache_write_tokens),
                    model: self.model.clone(),
                }]
            }
            Some("message") => {
                let mut out = Vec::new();
                if let Some(m) = obj
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    self.model = Some(m.to_string());
                }
                if let Some(id) = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    self.message_id = Some(id.to_string());
                }
                if let Some(sr) = obj
                    .get("stop_reason")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    self.stop_reason = Some(sr.to_string());
                }
                let role = obj
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or("assistant")
                    .to_string();
                let text = obj
                    .get("content")
                    .map(extract_text_from_content)
                    .unwrap_or_default();
                out.push(NormalizedEvent::Message {
                    role,
                    text,
                    id: self.message_id.clone(),
                    model: self.model.clone(),
                });
                if let Some(blocks) = obj.get("content").and_then(Value::as_array) {
                    for block in blocks {
                        let Some(bobj) = block.as_object() else {
                            continue;
                        };
                        match bobj.get("type").and_then(Value::as_str) {
                            Some("thinking") => {
                                if let Some(thinking) =
                                    bobj.get("thinking").and_then(Value::as_str)
                                {
                                    out.push(NormalizedEvent::Thinking {
                                        value: thinking.to_string(),
                                    });
                                }
                            }
                            Some("text") => {
                                if let Some(text) = bobj.get("text").and_then(Value::as_str) {
                                    out.push(NormalizedEvent::Text {
                                        value: text.to_string(),
                                    });
                                }
                            }
                            Some("tool_use") => {
                                out.push(NormalizedEvent::ToolCall {
                                    id: bobj
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                    tool: bobj
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_string(),
                                    role: None,
                                    input: bobj
                                        .get("input")
                                        .cloned()
                                        .unwrap_or_else(|| json!({})),
                                });
                            }
                            _ => {}
                        }
                    }
                }
                if let Some(u) = obj.get("usage").and_then(Value::as_object) {
                    self.update_usage(u);
                    out.push(NormalizedEvent::Usage {
                        input: self.input_tokens,
                        output: self.output_tokens,
                        cached: self.cached_tokens,
                        cache_write: (self.cache_write_tokens > 0)
                            .then_some(self.cache_write_tokens),
                        model: self.model.clone(),
                    });
                }
                out
            }
            Some("message_stop") | Some("ping") => Vec::new(),
            Some("error") => {
                let err_obj = obj.get("error").and_then(Value::as_object);
                let reason = err_obj
                    .and_then(|e| e.get("message"))
                    .and_then(Value::as_str)
                    .or_else(|| obj.get("message").and_then(Value::as_str))
                    .unwrap_or("unknown error")
                    .to_string();
                let error_kind = err_obj
                    .and_then(|e| e.get("type"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                vec![NormalizedEvent::Error {
                    reason,
                    error_kind,
                    status: None,
                }]
            }
            _ => vec![NormalizedEvent::Unknown {
                original: Some(raw.clone()),
                blob_ref: None,
            }],
        }
    }
}

/// Parse a complete sequence of Anthropic response chunks into normalized events and metadata.
pub fn parse_anthropic_response_chunks(chunks: &[Vec<u8>]) -> AnthropicResponseParse {
    let mut reader = AnthropicStreamReader::new();
    let mut events = Vec::new();
    for chunk in chunks {
        events.extend(reader.push_bytes(chunk));
    }
    events.extend(reader.finish());
    AnthropicResponseParse {
        model: reader.model().map(ToOwned::to_owned),
        message_id: reader.message_id().map(ToOwned::to_owned),
        stop_reason: reader.stop_reason().map(ToOwned::to_owned),
        had_malformed_data: reader.had_malformed_data(),
        events,
    }
}

/// Construct an Anthropic-shaped permission refusal response payload.
pub fn anthropic_refusal_body(reason: &str) -> Value {
    json!({
        "type": "error",
        "error": {
            "type": "permission_error",
            "message": reason,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_raw_nonblank_tool_use_id_and_flags_blank_tool_only_messages() {
        let padded = json!({
            "model": "claude-sonnet-4-5",
            "messages": [{
                "role": "user",
                "content": [{ "type": "tool_result", "tool_use_id": " anth_1 ", "content": "ok" }]
            }]
        });
        let sp = summarize_anthropic_request(&padded).unwrap();
        assert!(sp.last_message_is_tool_result);
        assert_eq!(sp.trailing_tool_results.len(), 1);
        assert_eq!(sp.trailing_tool_results[0].tool_use_id, " anth_1 ");

        let blank_only = json!({
            "model": "claude-sonnet-4-5",
            "messages": [{
                "role": "user",
                "content": [
                    { "type": "tool_result", "tool_use_id": "   ", "content": "x" },
                    { "type": "tool_result", "content": "y" }
                ]
            }]
        });
        let sb = summarize_anthropic_request(&blank_only).unwrap();
        assert!(sb.last_message_is_tool_result);
        assert!(sb.trailing_tool_results.is_empty());
    }

    #[test]
    fn live_stream_emits_thinking_and_tool_use_from_first_word_without_duplicating_stop() {
        let mut reader = AnthropicStreamReader::new();
        let evs1 = reader.push_live_bytes(
            br#"event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Checking logs"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":""}}

event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tu_1","name":"Bash","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"git "}}

"#,
        );
        assert_eq!(
            evs1,
            vec![
                AnthropicLiveBlockEvent::ThinkingDelta {
                    value: "Checking logs".into()
                },
                AnthropicLiveBlockEvent::ToolUseStart {
                    index: 1,
                    id: "tu_1".into(),
                    tool: "Bash".into(),
                    initial_input: String::new(),
                },
                AnthropicLiveBlockEvent::ToolUseInputDelta {
                    index: 1,
                    id: "tu_1".into(),
                    tool: "Bash".into(),
                    partial_json: "{\"command\":\"git ".into(),
                },
            ]
        );

        let evs2 = reader.push_live_bytes(
            br#"event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"status\"}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}

"#,
        );
        assert_eq!(
            evs2,
            vec![
                AnthropicLiveBlockEvent::ToolUseInputDelta {
                    index: 1,
                    id: "tu_1".into(),
                    tool: "Bash".into(),
                    partial_json: "status\"}".into(),
                },
                AnthropicLiveBlockEvent::ToolUseStop {
                    index: 1,
                    id: "tu_1".into(),
                    tool: "Bash".into(),
                    input: json!({ "command": "git status" }),
                },
            ]
        );
        assert!(reader.finish_live().is_empty());
    }

    #[test]
    fn live_finish_distinguishes_missing_stop_truncated_eof_and_buffered_real_stop() {
        // 1. Complete JSON followed by EOF without content_block_stop -> ToolUseInterrupted.
        let mut complete_no_stop = AnthropicStreamReader::new();
        let _ = complete_no_stop.push_live_bytes(
            br#"event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu_complete","name":"Bash","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"ls\"}"}}

"#,
        );
        assert_eq!(
            complete_no_stop.finish_live(),
            vec![AnthropicLiveBlockEvent::ToolUseInterrupted {
                index: 0,
                id: "tu_complete".into(),
                tool: "Bash".into(),
            }]
        );

        // 2. Truncated partial JSON followed by EOF -> ToolUseInterrupted.
        let mut truncated = AnthropicStreamReader::new();
        let _ = truncated.push_live_bytes(
            br#"event: content_block_start
data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"tu_trunc","name":"Bash","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"echo hi"}}

"#,
        );
        assert_eq!(
            truncated.finish_live(),
            vec![AnthropicLiveBlockEvent::ToolUseInterrupted {
                index: 2,
                id: "tu_trunc".into(),
                tool: "Bash".into(),
            }]
        );

        // 3. Buffered real content_block_stop without trailing blank line -> ToolUseStop once.
        let mut buffered_stop = AnthropicStreamReader::new();
        let _ = buffered_stop.push_live_bytes(
            br#"event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"tu_ok","name":"Bash","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"command\":\"pwd\"}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}"#,
        );
        assert_eq!(
            buffered_stop.finish_live(),
            vec![AnthropicLiveBlockEvent::ToolUseStop {
                index: 1,
                id: "tu_ok".into(),
                tool: "Bash".into(),
                input: json!({ "command": "pwd" }),
            }]
        );
        assert!(buffered_stop.finish_live().is_empty());
    }

    #[test]
    fn trailing_system_messages_do_not_hide_tool_results() {
        let single_trailing = json!({
            "model": "claude-haiku-5-5",
            "max_tokens": 128000,
            "tools": [{ "name": "Bash" }],
            "messages": [
                { "role": "user", "content": "Run echo ONE and echo TWO." },
                { "role": "system", "content": [{ "type": "text", "text": "# Environment" }] },
                { "role": "assistant", "content": [
                    { "type": "tool_use", "id": "toolu_1", "name": "Bash", "input": { "command": "echo ONE" } },
                    { "type": "tool_use", "id": "toolu_2", "name": "Bash", "input": { "command": "echo TWO" } }
                ]},
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "toolu_1", "content": "ONE", "is_error": false },
                    { "type": "tool_result", "tool_use_id": "toolu_2", "content": "TWO", "is_error": false }
                ]},
                { "role": "system", "content": [{ "type": "text", "text": "<total_tokens>14965979 tokens left</total_tokens>" }] }
            ]
        });
        let s1 = summarize_anthropic_request(&single_trailing).unwrap();
        assert!(s1.last_message_is_tool_result);
        assert_eq!(s1.trailing_tool_results.len(), 2);
        assert_eq!(s1.trailing_tool_results[0].tool_use_id, "toolu_1");
        assert_eq!(s1.trailing_tool_results[1].tool_use_id, "toolu_2");

        let multiple_trailing = json!({
            "model": "claude-haiku-5-5",
            "max_tokens": 128000,
            "tools": [{ "name": "Bash" }],
            "messages": [
                { "role": "user", "content": "Run echo THREE." },
                { "role": "assistant", "content": [
                    { "type": "tool_use", "id": "toolu_3", "name": "Bash", "input": { "command": "echo THREE" } }
                ]},
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "toolu_3", "content": "THREE", "is_error": false }
                ]},
                { "role": "system", "content": [{ "type": "text", "text": "<total_tokens>15000000 tokens left</total_tokens>" }] },
                { "role": "system", "content": [{ "type": "text", "text": "<runtime_note>ok</runtime_note>" }] }
            ]
        });
        let s2 = summarize_anthropic_request(&multiple_trailing).unwrap();
        assert!(s2.last_message_is_tool_result);
        assert_eq!(s2.trailing_tool_results.len(), 1);
        assert_eq!(s2.trailing_tool_results[0].tool_use_id, "toolu_3");

        let plain_user_then_system = json!({
            "model": "claude-haiku-5-5",
            "max_tokens": 128000,
            "tools": [{ "name": "Bash" }],
            "messages": [
                { "role": "user", "content": "Hello" },
                { "role": "system", "content": [{ "type": "text", "text": "<total_tokens>15000000 tokens left</total_tokens>" }] }
            ]
        });
        let s3 = summarize_anthropic_request(&plain_user_then_system).unwrap();
        assert!(!s3.last_message_is_tool_result);
        assert!(s3.trailing_tool_results.is_empty());
    }
}
