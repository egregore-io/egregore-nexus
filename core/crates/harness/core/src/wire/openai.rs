//! OpenAI Responses & Chat Completions wire parser.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Map, Value};

use super::{
    error_kind_from_status, header_value, parse_retry_after_ms, prompt_text_sha256, safe_json,
    NormalizedEvent, RateLimitWindow, StreamFramer,
};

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

fn finite_f64(val: Option<&str>) -> Option<f64> {
    let s = val?.trim();
    if s.is_empty() {
        return None;
    }
    let n = s.parse::<f64>().ok()?;
    n.is_finite().then_some(n)
}

/// Extract rate-limit events from OpenAI / Codex response headers.
pub fn limits_from_headers(headers: &[(String, String)], now_ms: i64) -> Vec<NormalizedEvent> {
    let mut windows = Vec::new();
    for label in ["primary", "secondary"] {
        let used = finite_f64(header_value(
            headers,
            &format!("x-codex-{label}-used-percent"),
        ));
        let reset = finite_f64(header_value(headers, &format!("x-codex-{label}-reset-at")));
        if used.is_some() || reset.is_some() {
            windows.push(RateLimitWindow {
                window: label.to_string(),
                used_percent: used.map(|n| round_clean(clamp_percent(n))),
                resets_at_unix_sec: reset.map(|n| n.trunc() as i64),
                status: None,
                window_seconds: None,
            });
        }
    }
    let rem_req = finite_f64(header_value(headers, "x-ratelimit-remaining-requests"));
    let rem_tok = finite_f64(header_value(headers, "x-ratelimit-remaining-tokens"));
    if rem_req.is_some() || rem_tok.is_some() {
        windows.push(RateLimitWindow {
            window: "ratelimit".to_string(),
            used_percent: None,
            resets_at_unix_sec: None,
            status: None,
            window_seconds: None,
        });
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

/// One tool output (`function_call_output` or `role: "tool"`) extracted from a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenAiToolResult {
    pub call_id: String,
    pub content: String,
}

/// Summary extracted from an OpenAI Responses or Chat Completions request body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenAiRequestSummary {
    pub model: Option<String>,
    pub stream: Option<bool>,
    pub tool_count: usize,
    pub user_message_digests: Vec<String>,
    pub last_user_text: Option<String>,
    pub last_user_sha256: Option<String>,
    pub trailing_prompt_blocks: Vec<String>,
    pub trailing_tool_results: Vec<OpenAiToolResult>,
    pub last_message_is_tool_result: bool,
}

fn content_to_text(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                if let Some(s) = item.as_str() {
                    if !s.is_empty() {
                        parts.push(s.to_string());
                    }
                } else if let Some(obj) = item.as_object() {
                    if let Some(s) = obj.get("text").and_then(Value::as_str) {
                        if !s.is_empty() {
                            parts.push(s.to_string());
                        }
                    }
                }
            }
            parts.join("\n")
        }
        other => other.to_string(),
    }
}

// A model item ID alone is not a client tool call. In particular, hosted
// searches and reasoning items can have IDs but never produce client output.
fn response_call_id(item: &Map<String, Value>) -> Option<&str> {
    let kind = item.get("type")?.as_str()?;
    let id = match item.get("call_id") {
        Some(value) => value.as_str()?,
        None if matches!(
            kind,
            "function_call" | "custom_tool_call" | "local_shell_call" | "local_shell_call_output"
        ) =>
        {
            item.get("id")?.as_str()?
        }
        None => return None,
    };
    (!id.trim().is_empty()).then_some(id)
}

fn is_response_result(item: &Map<String, Value>) -> bool {
    let Some(kind) = item.get("type").and_then(Value::as_str) else {
        return false;
    };
    !item.contains_key("role")
        && (kind.ends_with("_call_output")
            || (item.contains_key("call_id") && item.contains_key("output")))
}

/// Summarize an OpenAI Responses (`/responses`) or Chat Completions (`/chat/completions`) request.
pub fn summarize_openai_request(body: &Value) -> Option<OpenAiRequestSummary> {
    let obj = body.as_object()?;
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let stream = obj.get("stream").and_then(Value::as_bool);
    let tool_count = obj
        .get("tools")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);

    let mut summary = OpenAiRequestSummary {
        model,
        stream,
        tool_count,
        ..Default::default()
    };

    // Responses API shape: `{ input: [...] }` or `{ input: "..." }`.
    fn is_trailing_system_item(m: &serde_json::Map<String, Value>) -> bool {
        matches!(
            m.get("role").and_then(Value::as_str),
            Some("system" | "developer")
        ) && m.get("type").and_then(Value::as_str) != Some("function_call_output")
    }

    if let Some(input) = obj.get("input") {
        match input {
            Value::String(s) => {
                if !s.trim().is_empty() {
                    let digest = prompt_text_sha256(s);
                    summary.user_message_digests.push(digest.clone());
                    summary.last_user_sha256 = Some(digest);
                    summary.last_user_text = Some(s.clone());
                }
            }
            Value::Array(items) => {
                // Trim only trailing system/developer objects without filtering out raw strings.
                let trimmed_len = items
                    .iter()
                    .rposition(|item| !item.as_object().is_some_and(is_trailing_system_item))
                    .map_or(0, |i| i + 1);
                let active_items = &items[..trimmed_len];
                if let Some(last) = active_items.last().and_then(Value::as_object) {
                    if is_response_result(last) {
                        summary.last_message_is_tool_result = true;
                    }
                }
                for item in active_items.iter().rev() {
                    let Some(m) = item.as_object() else {
                        break;
                    };
                    if m.get("role").and_then(Value::as_str) == Some("user") {
                        let text = m.get("content").map(content_to_text).unwrap_or_default();
                        if !text.trim().is_empty() {
                            summary.trailing_prompt_blocks.push(text);
                        }
                        continue;
                    }
                    if !is_response_result(m) {
                        break;
                    }
                    let call_id = response_call_id(m).unwrap_or_default().to_owned();
                    // Shell outputs may be structured arrays with stdout,
                    // stderr and exit status, rather than text blocks.
                    let content = match m.get("output") {
                        Some(Value::String(text)) => text.clone(),
                        Some(value) => value.to_string(),
                        None => String::new(),
                    };
                    summary
                        .trailing_tool_results
                        .push(OpenAiToolResult { call_id, content });
                }
                summary.trailing_prompt_blocks.reverse();
                summary.trailing_tool_results.reverse();

                for item in items {
                    if let Some(s) = item.as_str() {
                        if !s.trim().is_empty() {
                            let digest = prompt_text_sha256(s);
                            summary.user_message_digests.push(digest.clone());
                            summary.last_user_sha256 = Some(digest);
                            summary.last_user_text = Some(s.to_string());
                        }
                    } else if let Some(m) = item.as_object() {
                        let role = m.get("role").and_then(Value::as_str);
                        let itype = m.get("type").and_then(Value::as_str);
                        if role == Some("user") && itype != Some("function_call_output") {
                            let text = m.get("content").map(content_to_text).unwrap_or_default();
                            if !text.trim().is_empty() {
                                let digest = prompt_text_sha256(&text);
                                summary.user_message_digests.push(digest.clone());
                                summary.last_user_sha256 = Some(digest);
                                summary.last_user_text = Some(text);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        return Some(summary);
    }

    // Chat Completions shape: `{ messages: [...] }`.
    if let Some(messages) = obj.get("messages").and_then(Value::as_array) {
        let trimmed_len = messages
            .iter()
            .rposition(|item| !item.as_object().is_some_and(is_trailing_system_item))
            .map_or(0, |i| i + 1);
        let active_messages = &messages[..trimmed_len];
        if let Some(last) = active_messages.last().and_then(Value::as_object) {
            if last.get("role").and_then(Value::as_str) == Some("tool") {
                summary.last_message_is_tool_result = true;
            }
        }
        for item in active_messages.iter().rev() {
            let Some(m) = item.as_object() else {
                break;
            };
            if m.get("role").and_then(Value::as_str) == Some("user") {
                if !summary.trailing_tool_results.is_empty() {
                    break;
                }
                let text = m.get("content").map(content_to_text).unwrap_or_default();
                if !text.trim().is_empty() {
                    summary.trailing_prompt_blocks.push(text);
                }
                continue;
            }
            if m.get("role").and_then(Value::as_str) != Some("tool") {
                break;
            }
            let call_id = m
                .get("tool_call_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let content = m.get("content").map(content_to_text).unwrap_or_default();
            summary
                .trailing_tool_results
                .push(OpenAiToolResult { call_id, content });
        }
        summary.trailing_prompt_blocks.reverse();
        summary.trailing_tool_results.reverse();

        for item in messages {
            let Some(m) = item.as_object() else {
                continue;
            };
            if m.get("role").and_then(Value::as_str) == Some("user") {
                let text = m.get("content").map(content_to_text).unwrap_or_default();
                if !text.trim().is_empty() {
                    let digest = prompt_text_sha256(&text);
                    summary.user_message_digests.push(digest.clone());
                    summary.last_user_sha256 = Some(digest);
                    summary.last_user_text = Some(text);
                }
            }
        }
        return Some(summary);
    }

    Some(summary)
}

#[derive(Debug, Clone, Default)]
struct PendingChatTool {
    id: String,
    tool: String,
    arguments: String,
}

/// Parsed OpenAI response summary alongside ordered normalized events and originals.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OpenAiResponseParse {
    pub model: Option<String>,
    pub response_id: Option<String>,
    pub finish_reason: Option<String>,
    pub choice_finish_reasons: BTreeMap<usize, String>,
    pub seen_choices: BTreeSet<usize>,
    pub had_unfinished_tool_calls: bool,
    pub saw_function_call: bool,
    pub had_malformed_data: bool,
    pub events: Vec<(NormalizedEvent, Option<Value>)>,
}

impl OpenAiResponseParse {
    /// True if any observed Chat Completions choice finished with a non-success reason.
    pub fn has_incomplete_choice(&self) -> bool {
        self.choice_finish_reasons
            .values()
            .any(|fr| !matches!(fr.as_str(), "stop" | "tool_calls"))
    }

    /// True if any observed Chat Completions choice never emitted a `finish_reason`.
    pub fn has_unfinished_choice(&self) -> bool {
        self.seen_choices
            .iter()
            .any(|idx| !self.choice_finish_reasons.contains_key(idx))
    }
}

/// Incremental OpenAI Responses & Chat Completions SSE/JSON response reader.
#[derive(Debug, Default)]
pub struct OpenAiStreamReader {
    framer: StreamFramer,
    chat_tools: BTreeMap<(usize, usize), PendingChatTool>,
    response_call_ids: BTreeSet<String>,
    model: Option<String>,
    response_id: Option<String>,
    finish_reason: Option<String>,
    choice_finish_reasons: BTreeMap<usize, String>,
    seen_choices: BTreeSet<usize>,
    had_unfinished_tool_calls: bool,
    saw_function_call: bool,
    had_malformed_data: bool,
}

impl OpenAiStreamReader {
    pub fn new() -> Self {
        Self::default()
    }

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

    pub fn finish(&mut self) -> Vec<(NormalizedEvent, Option<Value>)> {
        let mut out = Vec::new();
        for item in self.framer.finish() {
            let mut orig = Some(item.original);
            for ev in self.handle_payload(&item.payload) {
                out.push((ev, orig.take()));
            }
        }
        let mut flushed = Vec::new();
        if !self.chat_tools.is_empty() {
            self.had_unfinished_tool_calls = true;
        }
        self.flush_chat_tools(&mut flushed);
        for ev in flushed {
            out.push((ev, None));
        }
        out
    }

    fn record_choice_finish(&mut self, choice_idx: usize, fr: &str) {
        self.seen_choices.insert(choice_idx);
        self.choice_finish_reasons
            .insert(choice_idx, fr.to_string());
        let is_non_success = !matches!(fr, "stop" | "tool_calls");
        let existing_non_success = self
            .finish_reason
            .as_deref()
            .is_some_and(|e| !matches!(e, "stop" | "tool_calls"));
        if is_non_success || !existing_non_success {
            self.finish_reason = Some(fr.to_string());
        }
    }

    fn flush_chat_tools(&mut self, out: &mut Vec<NormalizedEvent>) {
        if self.chat_tools.is_empty() {
            return;
        }
        let tools = std::mem::take(&mut self.chat_tools);
        for (_key, t) in tools {
            self.saw_function_call = true;
            out.push(NormalizedEvent::ToolCall {
                id: t.id,
                tool: t.tool,
                role: None,
                input: safe_json(&t.arguments),
            });
        }
    }

    fn flush_choice_chat_tools(&mut self, choice_idx: usize, out: &mut Vec<NormalizedEvent>) {
        let keys: Vec<(usize, usize)> = self
            .chat_tools
            .keys()
            .copied()
            .filter(|(c, _)| *c == choice_idx)
            .collect();
        for key in keys {
            if let Some(t) = self.chat_tools.remove(&key) {
                self.saw_function_call = true;
                out.push(NormalizedEvent::ToolCall {
                    id: t.id,
                    tool: t.tool,
                    role: None,
                    input: safe_json(&t.arguments),
                });
            }
        }
    }

    fn usage_from_obj(&self, u: &Map<String, Value>) -> Option<NormalizedEvent> {
        let input = u
            .get("input_tokens")
            .and_then(Value::as_u64)
            .or_else(|| u.get("prompt_tokens").and_then(Value::as_u64));
        let output = u
            .get("output_tokens")
            .and_then(Value::as_u64)
            .or_else(|| u.get("completion_tokens").and_then(Value::as_u64));
        if input.is_none() && output.is_none() {
            return None;
        }
        let cached = u
            .get("input_tokens_details")
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            .or_else(|| {
                u.get("prompt_tokens_details")
                    .and_then(|d| d.get("cached_tokens"))
                    .and_then(Value::as_u64)
            })
            .unwrap_or(0);
        Some(NormalizedEvent::Usage {
            input: input.unwrap_or(0),
            output: output.unwrap_or(0),
            cached,
            cache_write: None,
            model: self.model.clone(),
        })
    }

    // Streaming item.done, the final response snapshot and unstreamed JSON
    // can all contain the same call. Only the first complete copy counts.
    fn response_tool(&mut self, item: &Map<String, Value>) -> Option<NormalizedEvent> {
        let kind = item.get("type")?.as_str()?;
        if matches!(kind, "" | "message" | "reasoning")
            || item.contains_key("role")
            || kind.ends_with("_output")
        {
            return None;
        }
        let id = response_call_id(item)?;
        if !self.response_call_ids.insert(id.to_owned()) {
            return None;
        }
        self.saw_function_call = true;
        let tool = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(kind);
        let input = match item.get("arguments") {
            Some(Value::String(args)) => safe_json(args),
            Some(args) => args.clone(),
            None => item
                .get("input")
                .or_else(|| item.get("action"))
                .cloned()
                .unwrap_or_else(|| Value::Object(item.clone())),
        };
        Some(NormalizedEvent::ToolCall {
            id: id.to_owned(),
            tool: tool.to_owned(),
            role: None,
            input,
        })
    }

    fn handle_payload(&mut self, raw: &Value) -> Vec<NormalizedEvent> {
        let Some(obj) = raw.as_object() else {
            self.had_malformed_data = true;
            return vec![NormalizedEvent::Unknown {
                original: Some(raw.clone()),
                blob_ref: None,
            }];
        };

        if let Some(m) = obj
            .get("response")
            .and_then(|r| r.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.model = Some(m.to_string());
        } else if let Some(m) = obj
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.model = Some(m.to_string());
        }

        // Responses API events (`type: "response.*"`).
        if let Some(ev_type) = obj.get("type").and_then(Value::as_str) {
            return match ev_type {
                "response.created" => {
                    let id = obj
                        .get("response")
                        .and_then(|r| r.get("id"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    if id.is_some() {
                        self.response_id = id.clone();
                    }
                    vec![NormalizedEvent::Message {
                        role: "assistant".to_string(),
                        text: String::new(),
                        id,
                        model: self.model.clone(),
                    }]
                }
                "response.output_text.delta" => match obj.get("delta").and_then(Value::as_str) {
                    Some(s) if !s.is_empty() => vec![NormalizedEvent::Text {
                        value: s.to_string(),
                    }],
                    _ => Vec::new(),
                },
                "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                    match obj.get("delta").and_then(Value::as_str) {
                        Some(s) if !s.is_empty() => vec![NormalizedEvent::Thinking {
                            value: s.to_string(),
                        }],
                        _ => Vec::new(),
                    }
                }
                "response.output_item.done" => {
                    let Some(item) = obj.get("item").and_then(Value::as_object) else {
                        return Vec::new();
                    };
                    self.response_tool(item).into_iter().collect()
                }
                "response.completed" => {
                    self.finish_reason = Some("completed".to_string());
                    let mut events = Vec::new();
                    if let Some(response) = obj.get("response") {
                        if let Some(items) = response.get("output").and_then(Value::as_array) {
                            for item in items.iter().filter_map(Value::as_object) {
                                events.extend(self.response_tool(item));
                            }
                        }
                        if let Some(usage) = response.get("usage").and_then(Value::as_object) {
                            events.extend(self.usage_from_obj(usage));
                        }
                    }
                    events
                }
                "response.incomplete" => {
                    self.finish_reason = Some("incomplete".to_string());
                    obj.get("response")
                        .and_then(|r| r.get("usage"))
                        .and_then(Value::as_object)
                        .and_then(|u| self.usage_from_obj(u))
                        .into_iter()
                        .collect()
                }
                "response.failed" => {
                    self.finish_reason = Some("failed".to_string());
                    let err = obj
                        .get("response")
                        .and_then(|r| r.get("error"))
                        .and_then(Value::as_object);
                    let reason = err
                        .and_then(|e| e.get("message"))
                        .and_then(Value::as_str)
                        .unwrap_or("response failed")
                        .to_string();
                    let error_kind = err
                        .and_then(|e| e.get("code"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    vec![NormalizedEvent::Error {
                        status: None,
                        error_kind,
                        reason,
                    }]
                }
                "error" => {
                    self.finish_reason = Some("failed".to_string());
                    let reason = obj
                        .get("message")
                        .and_then(Value::as_str)
                        .or_else(|| {
                            obj.get("error")
                                .and_then(|e| e.get("message"))
                                .and_then(Value::as_str)
                        })
                        .unwrap_or("unknown error")
                        .to_string();
                    let error_kind = obj
                        .get("code")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            obj.get("error")
                                .and_then(|e| e.get("type"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                        })
                        .map(ToOwned::to_owned);
                    vec![NormalizedEvent::Error {
                        status: None,
                        error_kind,
                        reason,
                    }]
                }
                "response.in_progress"
                | "response.output_item.added"
                | "response.content_part.added"
                | "response.content_part.done"
                | "response.output_text.done"
                | "response.function_call_arguments.delta"
                | "response.function_call_arguments.done" => Vec::new(),
                _ => vec![NormalizedEvent::Unknown {
                    original: Some(raw.clone()),
                    blob_ref: None,
                }],
            };
        }

        // Non-streaming Responses API object: `{ object: "response", status, output: [...], usage }`.
        // Checked BEFORE generic `error` so failed Response objects retain output, usage, and error.code.
        if obj.get("object").and_then(Value::as_str) == Some("response") {
            let id = obj
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            if id.is_some() {
                self.response_id = id.clone();
            }
            if let Some(status) = obj
                .get("status")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                self.finish_reason = Some(status.to_string());
            }
            let mut out = Vec::new();
            if let Some(err) = obj.get("error").and_then(Value::as_object) {
                if let Some(reason) = err.get("message").and_then(Value::as_str) {
                    let error_kind = err
                        .get("code")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            err.get("type")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                        })
                        .map(ToOwned::to_owned);
                    out.push(NormalizedEvent::Error {
                        status: None,
                        error_kind,
                        reason: reason.to_string(),
                    });
                }
            }
            if let Some(items) = obj.get("output").and_then(Value::as_array) {
                for item in items {
                    let Some(iobj) = item.as_object() else {
                        continue;
                    };
                    match iobj.get("type").and_then(Value::as_str) {
                        Some("message") => {
                            let role = iobj
                                .get("role")
                                .and_then(Value::as_str)
                                .unwrap_or("assistant")
                                .to_string();
                            let msg_id = iobj
                                .get("id")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(ToOwned::to_owned)
                                .or_else(|| id.clone());
                            let mut text_parts = Vec::new();
                            if let Some(content) = iobj.get("content").and_then(Value::as_array) {
                                for part in content {
                                    let Some(pobj) = part.as_object() else {
                                        continue;
                                    };
                                    match pobj.get("type").and_then(Value::as_str) {
                                        Some("output_text" | "text") => {
                                            if let Some(t) = pobj
                                                .get("text")
                                                .and_then(Value::as_str)
                                                .filter(|s| !s.is_empty())
                                            {
                                                text_parts.push(t.to_string());
                                            }
                                        }
                                        Some("reasoning_text") => {
                                            if let Some(t) = pobj
                                                .get("text")
                                                .and_then(Value::as_str)
                                                .filter(|s| !s.is_empty())
                                            {
                                                out.push(NormalizedEvent::Thinking {
                                                    value: t.to_string(),
                                                });
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            } else if let Some(s) = iobj.get("content").and_then(Value::as_str) {
                                if !s.is_empty() {
                                    text_parts.push(s.to_string());
                                }
                            }
                            let joined = text_parts.join("");
                            out.push(NormalizedEvent::Message {
                                role,
                                text: joined.clone(),
                                id: msg_id,
                                model: self.model.clone(),
                            });
                            if !joined.is_empty() {
                                out.push(NormalizedEvent::Text { value: joined });
                            }
                        }
                        Some("reasoning") => {
                            for key in ["summary", "content"] {
                                if let Some(parts) = iobj.get(key).and_then(Value::as_array) {
                                    for part in parts {
                                        if let Some(t) = part
                                            .get("text")
                                            .and_then(Value::as_str)
                                            .filter(|s| !s.is_empty())
                                        {
                                            out.push(NormalizedEvent::Thinking {
                                                value: t.to_string(),
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        _ => out.extend(self.response_tool(iobj)),
                    }
                }
            }
            if let Some(u) = obj
                .get("usage")
                .and_then(Value::as_object)
                .and_then(|u| self.usage_from_obj(u))
            {
                out.push(u);
            }
            return if out.is_empty() {
                vec![NormalizedEvent::Unknown {
                    original: Some(raw.clone()),
                    blob_ref: None,
                }]
            } else {
                out
            };
        }

        // OpenAI error object without top-level `type` or `object: "response"`.
        if let Some(err) = obj.get("error").and_then(Value::as_object) {
            if let Some(reason) = err.get("message").and_then(Value::as_str) {
                self.finish_reason = Some("failed".to_string());
                let error_kind = err
                    .get("type")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                return vec![NormalizedEvent::Error {
                    status: None,
                    error_kind,
                    reason: reason.to_string(),
                }];
            }
        }

        // Chat Completions streaming or non-streaming JSON.
        if let Some(choices) = obj.get("choices").and_then(Value::as_array) {
            let mut out = Vec::new();
            for choice in choices {
                let Some(cobj) = choice.as_object() else {
                    continue;
                };
                let choice_idx = cobj.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                self.seen_choices.insert(choice_idx);
                if let Some(delta) = cobj.get("delta").and_then(Value::as_object) {
                    if let Some(r) = delta
                        .get("reasoning_content")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            delta
                                .get("reasoning")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                        })
                    {
                        out.push(NormalizedEvent::Thinking {
                            value: r.to_string(),
                        });
                    }
                    if let Some(c) = delta
                        .get("content")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        out.push(NormalizedEvent::Text {
                            value: c.to_string(),
                        });
                    }
                    if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
                        for tc in tcs {
                            let Some(tobj) = tc.as_object() else {
                                continue;
                            };
                            let idx = tobj.get("index").and_then(Value::as_u64).unwrap_or(0)
                                as usize;
                            let slot = self.chat_tools.entry((choice_idx, idx)).or_default();
                            if let Some(id) = tobj
                                .get("id")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                slot.id = id.to_string();
                            }
                            if let Some(func) = tobj.get("function").and_then(Value::as_object) {
                                if let Some(name) = func
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                {
                                    slot.tool = name.to_string();
                                }
                                if let Some(args) = func.get("arguments").and_then(Value::as_str) {
                                    slot.arguments.push_str(args);
                                }
                            }
                        }
                    }
                    if let Some(fr) = cobj
                        .get("finish_reason")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.record_choice_finish(choice_idx, fr);
                        self.flush_choice_chat_tools(choice_idx, &mut out);
                    }
                }
                if let Some(message) = cobj.get("message").and_then(Value::as_object) {
                    let text = message
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let role = message
                        .get("role")
                        .and_then(Value::as_str)
                        .unwrap_or("assistant")
                        .to_string();
                    let id = obj
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    if id.is_some() {
                        self.response_id = id.clone();
                    }
                    out.push(NormalizedEvent::Message {
                        role,
                        text: text.clone(),
                        id,
                        model: self.model.clone(),
                    });
                    if !text.is_empty() {
                        out.push(NormalizedEvent::Text { value: text });
                    }
                    if let Some(tcs) = message.get("tool_calls").and_then(Value::as_array) {
                        for tc in tcs {
                            let Some(tobj) = tc.as_object() else {
                                continue;
                            };
                            let id = tobj
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let func = tobj.get("function").and_then(Value::as_object);
                            let tool = func
                                .and_then(|f| f.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let args = func
                                .and_then(|f| f.get("arguments"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            self.saw_function_call = true;
                            out.push(NormalizedEvent::ToolCall {
                                id,
                                tool,
                                role: None,
                                input: safe_json(args),
                            });
                        }
                    }
                    if let Some(fr) = cobj
                        .get("finish_reason")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.record_choice_finish(choice_idx, fr);
                    }
                }
            }
            if let Some(u) = obj
                .get("usage")
                .and_then(Value::as_object)
                .and_then(|u| self.usage_from_obj(u))
            {
                out.push(u);
            }
            return out;
        }

        // Usage-only trailing chunk in chat completions.
        if let Some(u) = obj
            .get("usage")
            .and_then(Value::as_object)
            .and_then(|u| self.usage_from_obj(u))
        {
            return vec![u];
        }

        vec![NormalizedEvent::Unknown {
            original: Some(raw.clone()),
            blob_ref: None,
        }]
    }
}

/// Parse a complete sequence of OpenAI Responses or Chat Completions chunks.
pub fn parse_openai_response_chunks(chunks: &[Vec<u8>]) -> OpenAiResponseParse {
    let mut reader = OpenAiStreamReader::new();
    let mut events = Vec::new();
    for chunk in chunks {
        events.extend(reader.push_bytes(chunk));
    }
    events.extend(reader.finish());
    OpenAiResponseParse {
        model: reader.model,
        response_id: reader.response_id,
        finish_reason: reader.finish_reason,
        choice_finish_reasons: reader.choice_finish_reasons,
        seen_choices: reader.seen_choices,
        had_unfinished_tool_calls: reader.had_unfinished_tool_calls,
        saw_function_call: reader.saw_function_call,
        had_malformed_data: reader.had_malformed_data,
        events,
    }
}

/// Construct an OpenAI-shaped permission refusal response payload.
pub fn openai_refusal_body(reason: &str) -> Value {
    json!({
        "error": {
            "type": "permission_denied",
            "message": reason,
        }
    })
}

/// Map an HTTP error status code to an OpenAI `NormalizedEvent::Error`.
pub fn openai_status_error_event(status: u16, headers: &[(String, String)]) -> NormalizedEvent {
    let _ = headers;
    NormalizedEvent::Error {
        status: Some(status),
        error_kind: error_kind_from_status(status).map(ToOwned::to_owned),
        reason: format!("upstream HTTP error {status}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses_only_track_client_calls_and_deduplicate_the_final_snapshot() {
        let calls = json!([
            {"type":"custom_tool_call","name":"apply_patch","call_id":"a","input":"raw patch"},
            {"type":"local_shell_call","id":"b","action":{"command":["pwd"]}},
            {"type":"future_action","call_id":"c","input":{"key":"value"}},
            {"type":"web_search_call","id":"hosted"},
            {"type":"reasoning","id":"reasoning"},
            {"type":"message","role":"assistant","call_id":"not-a-call","content":[]},
            {"type":"future_action","id":"unlinked"},
            {"type":"custom_tool_call","id":"item","call_id":" "}
        ]);
        let response = json!({"object":"response","status":"completed","output":calls});
        let done = json!({"type":"response.output_item.done","item":calls[0]});
        let final_frame = json!({"type":"response.completed","response":response});
        for body in [
            response.to_string(),
            format!("data: {done}\n\ndata: {final_frame}\n\n"),
        ] {
            let parsed = parse_openai_response_chunks(&[body.into_bytes()]);
            let tools = parsed
                .events
                .into_iter()
                .filter_map(|(event, _)| match event {
                    NormalizedEvent::ToolCall {
                        id, tool, input, ..
                    } => Some((id, tool, input)),
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(
                tools,
                vec![
                    ("a".to_owned(), "apply_patch".to_owned(), json!("raw patch")),
                    (
                        "b".to_owned(),
                        "local_shell_call".to_owned(),
                        json!({"command":["pwd"]})
                    ),
                    (
                        "c".to_owned(),
                        "future_action".to_owned(),
                        json!({"key":"value"})
                    ),
                ]
            );
        }
        let request = json!({"input":[
            {"role":"user","content":"first"},
            {"type":"custom_tool_call_output","call_id":"a","output":"saved"},
            {"type":"local_shell_call_output","id":"b","output":"here"},
            {"type":"future_result","call_id":"c","output":"ok"}
        ]});
        let summary = summarize_openai_request(&request).unwrap();
        assert!(summary.last_message_is_tool_result);
        assert_eq!(
            summary
                .trailing_tool_results
                .iter()
                .map(|r| (r.call_id.as_str(), r.content.as_str()))
                .collect::<Vec<_>>(),
            [("a", "saved"), ("b", "here"), ("c", "ok")]
        );
    }

    #[test]
    fn matches_sdk_openai_responses_and_chat_fixtures() {
        let frames = [
            json!({ "type": "response.created", "response": { "id": "resp_1", "model": "gpt-5.4" } }),
            json!({ "type": "response.reasoning_summary_text.delta", "delta": "checking files" }),
            json!({ "type": "response.output_text.delta", "delta": "Grüße 🚀" }),
            json!({
                "type": "response.output_item.done",
                "item": { "type": "function_call", "call_id": "call_1", "name": "spawn_agent", "arguments": "{\"role\":\"helper\"}" }
            }),
            json!({
                "type": "response.completed",
                "response": { "model": "gpt-5.4", "usage": { "input_tokens": 40, "output_tokens": 10, "input_tokens_details": { "cached_tokens": 12 } } }
            }),
        ];
        let mut sse = String::new();
        for f in &frames {
            sse.push_str(&format!("data: {f}\n\n"));
        }
        sse.push_str("data: [DONE]\n\n");
        let chunks: Vec<Vec<u8>> = sse.as_bytes().iter().map(|b| vec![*b]).collect();
        let parsed = parse_openai_response_chunks(&chunks);
        assert_eq!(parsed.response_id.as_deref(), Some("resp_1"));
        assert_eq!(parsed.model.as_deref(), Some("gpt-5.4"));
        assert_eq!(parsed.finish_reason.as_deref(), Some("completed"));
        assert!(parsed.saw_function_call);
        assert!(!parsed.had_malformed_data);
        let bare: Vec<NormalizedEvent> = parsed.events.into_iter().map(|(e, _)| e).collect();
        assert_eq!(bare.len(), 5);
        assert_eq!(
            bare[2],
            NormalizedEvent::Text {
                value: "Grüße 🚀".to_string()
            }
        );

        let limits = limits_from_headers(
            &[
                ("x-codex-primary-used-percent".into(), "67.5".into()),
                ("x-codex-primary-reset-at".into(), "1700010000".into()),
                ("retry-after".into(), "30".into()),
            ],
            1_700_000_000_000,
        );
        assert_eq!(limits.len(), 1);
        assert_eq!(
            openai_refusal_body("stop now"),
            json!({ "error": { "type": "permission_denied", "message": "stop now" } })
        );
    }

    #[test]
    fn reassembles_chat_completions_chunked_tool_calls_and_marks_malformed() {
        let chunks: Vec<Vec<u8>> = [
            json!({ "id": "chatcmpl-1", "model": "deepseek-v4-flash", "choices": [{ "delta": { "content": "Hi " } }] }),
            json!({ "id": "chatcmpl-1", "choices": [{ "delta": { "tool_calls": [{ "index": 0, "id": "tc_9", "function": { "name": "bash", "arguments": "{\"cmd\":" } }] } }] }),
            json!({ "id": "chatcmpl-1", "choices": [{ "delta": { "tool_calls": [{ "index": 0, "function": { "arguments": "\"pwd\"}" } }] }, "finish_reason": "tool_calls" }] }),
            json!({ "id": "chatcmpl-1", "choices": [], "usage": { "prompt_tokens": 15, "completion_tokens": 7 } }),
        ]
        .into_iter()
        .map(|c| format!("data: {c}\n\n").into_bytes())
        .collect();
        let parsed = parse_openai_response_chunks(&chunks);
        assert_eq!(parsed.finish_reason.as_deref(), Some("tool_calls"));
        assert!(parsed.events.iter().any(|(e, _)| matches!(
            e,
            NormalizedEvent::ToolCall { id, tool, input, .. }
            if id == "tc_9" && tool == "bash" && input["cmd"] == "pwd"
        )));

        let bad = parse_openai_response_chunks(&[
            b"data: {broken\n\ndata: {\"type\":\"response.completed\"}\n\n".to_vec(),
        ]);
        assert!(bad.had_malformed_data);
    }

    #[test]
    fn decodes_non_stream_responses_object_and_isolates_interleaved_choices() {
        let body = serde_json::to_vec(&json!({
            "id": "resp_ns_1",
            "object": "response",
            "status": "completed",
            "model": "gpt-5.4",
            "output": [
                {
                    "type": "message",
                    "id": "msg_1",
                    "role": "assistant",
                    "content": [{ "type": "output_text", "text": "Running shell" }]
                },
                {
                    "type": "function_call",
                    "call_id": "call_ns_1",
                    "name": "shell",
                    "arguments": "{\"cmd\":\"pwd\"}"
                }
            ],
            "usage": { "input_tokens": 20, "output_tokens": 8 }
        }))
        .unwrap();
        let parsed = parse_openai_response_chunks(&[body]);
        assert_eq!(parsed.response_id.as_deref(), Some("resp_ns_1"));
        assert_eq!(parsed.finish_reason.as_deref(), Some("completed"));
        assert!(parsed.saw_function_call);
        let bare: Vec<NormalizedEvent> = parsed.events.into_iter().map(|(e, _)| e).collect();
        assert_eq!(
            bare.iter()
                .filter(|e| matches!(e, NormalizedEvent::Usage { .. }))
                .count(),
            1
        );
        assert!(bare.iter().any(|e| matches!(
            e,
            NormalizedEvent::Text { value } if value == "Running shell"
        )));
        assert!(bare.iter().any(|e| matches!(
            e,
            NormalizedEvent::ToolCall { id, tool, input, .. }
            if id == "call_ns_1" && tool == "shell" && input["cmd"] == "pwd"
        )));

        // Interleaved choice 0 and choice 1 each with tool_calls index 0 must not splice.
        let interleaved: Vec<Vec<u8>> = [
            json!({ "id": "cmpl-2", "choices": [{ "index": 0, "delta": { "tool_calls": [{ "index": 0, "id": "c0", "function": { "name": "shell", "arguments": "{\"cmd\":" } }] } }] }),
            json!({ "id": "cmpl-2", "choices": [{ "index": 1, "delta": { "tool_calls": [{ "index": 0, "id": "c1", "function": { "name": "apply_patch", "arguments": "{\"file\":" } }] } }] }),
            json!({ "id": "cmpl-2", "choices": [{ "index": 0, "delta": { "tool_calls": [{ "index": 0, "function": { "arguments": "\"ls\"}" } }] }, "finish_reason": "tool_calls" }] }),
            json!({ "id": "cmpl-2", "choices": [{ "index": 1, "delta": { "tool_calls": [{ "index": 0, "function": { "arguments": "\"a.rs\"}" } }] }, "finish_reason": "tool_calls" }] }),
        ]
        .into_iter()
        .map(|c| format!("data: {c}\n\n").into_bytes())
        .collect();
        let multi = parse_openai_response_chunks(&interleaved);
        let calls: Vec<_> = multi
            .events
            .iter()
            .filter_map(|(e, _)| match e {
                NormalizedEvent::ToolCall { id, tool, input, .. } => {
                    Some((id.as_str(), tool.as_str(), input.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            calls,
            vec![
                ("c0", "shell", json!({ "cmd": "ls" })),
                ("c1", "apply_patch", json!({ "file": "a.rs" })),
            ]
        );

        // Failed non-streaming Response object retains output, error.code, and usage.
        let failed_body = serde_json::to_vec(&json!({
            "id": "resp_fail_1",
            "object": "response",
            "status": "failed",
            "model": "gpt-5.4",
            "error": { "code": "server_error", "message": "upstream boom" },
            "output": [{
                "type": "message",
                "id": "msg_f",
                "role": "assistant",
                "content": [{ "type": "output_text", "text": "partial" }]
            }],
            "usage": { "input_tokens": 11, "output_tokens": 3 }
        }))
        .unwrap();
        let failed = parse_openai_response_chunks(&[failed_body]);
        assert_eq!(failed.finish_reason.as_deref(), Some("failed"));
        assert!(failed.events.iter().any(|(e, _)| matches!(
            e,
            NormalizedEvent::Error { error_kind: Some(k), reason, .. }
            if k == "server_error" && reason == "upstream boom"
        )));
        assert!(failed.events.iter().any(|(e, _)| matches!(
            e,
            NormalizedEvent::Text { value } if value == "partial"
        )));
        assert_eq!(
            failed
                .events
                .iter()
                .filter(|(e, _)| matches!(e, NormalizedEvent::Usage { .. }))
                .count(),
            1
        );

        // Choice 0 length then choice 1 stop preserves incomplete choice state.
        let len_then_stop: Vec<Vec<u8>> = [
            json!({ "id": "cmpl-3", "choices": [{ "index": 0, "delta": { "tool_calls": [{ "index": 0, "id": "tc_cut", "function": { "name": "shell", "arguments": "{\"cmd\":" } }] }, "finish_reason": "length" }] }),
            json!({ "id": "cmpl-3", "choices": [{ "index": 1, "delta": { "content": "done" }, "finish_reason": "stop" }] }),
        ]
        .into_iter()
        .map(|c| format!("data: {c}\n\n").into_bytes())
        .collect();
        let p_ls = parse_openai_response_chunks(&len_then_stop);
        assert!(p_ls.has_incomplete_choice());
        assert_eq!(p_ls.finish_reason.as_deref(), Some("length"));

        // Unfinished tool call at EOF (missing finish_reason) flags had_unfinished_tool_calls.
        let eof_tool = vec![
            b"data: {\"id\":\"cmpl-4\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_eof\",\"function\":{\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\"\"}}]}}]}\n\n".to_vec(),
        ];
        let p_eof = parse_openai_response_chunks(&eof_tool);
        assert!(p_eof.had_unfinished_tool_calls);
        assert!(p_eof.has_unfinished_choice());
    }

    #[test]
    fn trailing_system_and_developer_items_do_not_hide_tool_results() {
        let responses_req = json!({
            "model": "gpt-5.4",
            "input": [
                { "role": "user", "content": "run checks" },
                { "type": "function_call_output", "call_id": "call_1", "output": "ok-1" },
                { "type": "function_call_output", "call_id": "call_2", "output": "ok-2" },
                { "role": "system", "content": "budget status" },
                { "role": "developer", "content": "reminder" }
            ]
        });
        let sr = summarize_openai_request(&responses_req).unwrap();
        assert!(sr.last_message_is_tool_result);
        assert_eq!(sr.trailing_tool_results.len(), 2);
        assert_eq!(sr.trailing_tool_results[0].call_id, "call_1");
        assert_eq!(sr.trailing_tool_results[1].call_id, "call_2");

        let chat_req = json!({
            "model": "gpt-5.4",
            "messages": [
                { "role": "user", "content": "run checks" },
                { "role": "tool", "tool_call_id": "tc_1", "content": "done-1" },
                { "role": "tool", "tool_call_id": "tc_2", "content": "done-2" },
                { "role": "system", "content": "budget status" },
                { "role": "developer", "content": "reminder" }
            ]
        });
        let sc = summarize_openai_request(&chat_req).unwrap();
        assert!(sc.last_message_is_tool_result);
        assert_eq!(sc.trailing_tool_results.len(), 2);
        assert_eq!(sc.trailing_tool_results[0].call_id, "tc_1");
        assert_eq!(sc.trailing_tool_results[1].call_id, "tc_2");

        // Raw string user input between `function_call_output` and trailing `system` MUST NOT
        // be skipped by trimming; it is a new user turn, not a tool continuation.
        let raw_string_after_tool = json!({
            "model": "gpt-5.4",
            "input": [
                { "type": "function_call_output", "call_id": "call_1", "output": "ok-1" },
                "new user message",
                { "role": "system", "content": "budget status" }
            ]
        });
        let sraw = summarize_openai_request(&raw_string_after_tool).unwrap();
        assert!(!sraw.last_message_is_tool_result);
        assert!(sraw.trailing_tool_results.is_empty());
        assert_eq!(sraw.last_user_text.as_deref(), Some("new user message"));
    }
}
