//! Google Generative AI / Cloud Code wire parser.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use super::{
    error_kind_from_status, parse_retry_after_ms, prompt_text_sha256, NormalizedEvent,
    StreamFramer,
};

/// Extract rate-limit events from Google response headers (`retry-after` only).
pub fn limits_from_headers(headers: &[(String, String)], now_ms: i64) -> Vec<NormalizedEvent> {
    let Some(retry_after_ms) = parse_retry_after_ms(headers, now_ms) else {
        return Vec::new();
    };
    vec![NormalizedEvent::Limit {
        windows: Vec::new(),
        retry_after_ms: Some(retry_after_ms),
    }]
}

/// One `functionResponse` part extracted from a Google request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoogleToolResult {
    pub id: String,
    pub name: String,
    pub content: String,
    pub is_error: bool,
}

/// Summary extracted from a Google `generateContent` / `streamGenerateContent` request body.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GoogleRequestSummary {
    pub model: Option<String>,
    pub user_message_digests: Vec<String>,
    pub last_user_text: Option<String>,
    pub last_user_sha256: Option<String>,
    pub last_message_is_tool_result: bool,
    pub trailing_prompt_blocks: Vec<String>,
    pub trailing_tool_results: Vec<GoogleToolResult>,
}

fn model_from_path(path: &str) -> Option<String> {
    let clean = path.split('?').next().unwrap_or(path);
    let idx = clean.find("/models/")?;
    let rest = clean.get(idx + "/models/".len()..)?;
    let model = rest.split(':').next()?.trim();
    (!model.is_empty()).then(|| model.to_string())
}

fn is_usable_google_part(part: &Value) -> bool {
    let Some(obj) = part.as_object() else {
        return false;
    };
    if obj.is_empty() {
        return false;
    }
    for key in [
        "functionCall",
        "functionResponse",
        "inlineData",
        "fileData",
        "executableCode",
        "codeExecutionResult",
    ] {
        if let Some(val) = obj.get(key) {
            return val.is_object();
        }
    }
    if let Some(text) = obj.get("text") {
        return text.is_string();
    }
    false
}

/// Summarize a Google Generative AI request body (and optional request path for model fallback).
/// Returns `None` for unusable request shapes (`{}`, non-object `request` wrapper, missing/empty
/// `contents`, or invalid/empty final `parts`).
pub fn summarize_google_request(body: &Value, path: Option<&str>) -> Option<GoogleRequestSummary> {
    let obj = body.as_object()?;
    let root = match obj.get("request") {
        Some(wrapper) => wrapper.as_object()?,
        None => obj,
    };
    let contents = root.get("contents").and_then(Value::as_array)?;
    if contents.is_empty() {
        return None;
    }
    let last_obj = contents.last()?.as_object()?;
    let last_parts = last_obj.get("parts").and_then(Value::as_array)?;
    if last_parts.is_empty() || last_parts.iter().any(|p| !is_usable_google_part(p)) {
        return None;
    }

    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| path.and_then(model_from_path));

    let mut summary = GoogleRequestSummary {
        model,
        ..Default::default()
    };

    // Walk backwards across contiguous trailing `functionResponse` contents so split parallel
    // tool responses (`[fr(A)], [fr(B)]`) are collected in order, while preserving exact IDs even
    // when text accompanies a response and treating whitespace-only text as tool-only.
    let mut result_groups: Vec<Vec<GoogleToolResult>> = Vec::new();
    for (rev_idx, content) in contents.iter().rev().enumerate() {
        let Some(cobj) = content.as_object() else {
            break;
        };
        let Some(parts) = cobj.get("parts").and_then(Value::as_array) else {
            break;
        };
        let mut group = Vec::new();
        let mut has_nonblank_text = false;
        for part in parts {
            let Some(pobj) = part.as_object() else {
                continue;
            };
            if let Some(fr) = pobj.get("functionResponse").and_then(Value::as_object) {
                let id = fr
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let name = fr
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let content = fr
                    .get("response")
                    .map(|r| {
                        r.as_str()
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| r.to_string())
                    })
                    .unwrap_or_default();
                let is_error = fr
                    .get("response")
                    .and_then(Value::as_object)
                    .and_then(|r| r.get("error"))
                    .is_some_and(|e| !e.is_null());
                group.push(GoogleToolResult {
                    id,
                    name,
                    content,
                    is_error,
                });
            } else if let Some(t) = pobj.get("text").and_then(Value::as_str) {
                if !t.trim().is_empty() {
                    has_nonblank_text = true;
                    if rev_idx == 0 && cobj.get("role").and_then(Value::as_str) == Some("user") {
                        let items = unwrap_enclosing_google_user_requests(t);
                        if items.is_empty() {
                            summary.trailing_prompt_blocks.push(t.to_owned());
                        } else {
                            summary.trailing_prompt_blocks.extend(items.into_iter().map(str::to_owned));
                        }
                    }
                }
            }
        }
        if group.is_empty() {
            break;
        }
        if rev_idx == 0 {
            summary.last_message_is_tool_result = !has_nonblank_text;
        }
        result_groups.push(group);
    }
    for group in result_groups.into_iter().rev() {
        summary.trailing_tool_results.extend(group);
    }

    for content in contents {
        let Some(cobj) = content.as_object() else {
            continue;
        };
        if cobj.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        let Some(parts) = cobj.get("parts").and_then(Value::as_array) else {
            continue;
        };
        let mut texts = Vec::new();
        for part in parts {
            if let Some(s) = part.get("text").and_then(Value::as_str) {
                if !s.is_empty() {
                    texts.push(s);
                }
            }
        }
        if !texts.is_empty() {
            let joined = texts.join("\n");
            let match_items = unwrap_enclosing_google_user_requests(&joined);
            if match_items.is_empty() {
                let digest = prompt_text_sha256(&joined);
                summary.user_message_digests.push(digest.clone());
                summary.last_user_sha256 = Some(digest);
            } else {
                for item in match_items {
                    let digest = prompt_text_sha256(item);
                    summary.user_message_digests.push(digest.clone());
                    summary.last_user_sha256 = Some(digest);
                }
            }
            summary.last_user_text = Some(joined);
        }
    }

    Some(summary)
}

fn strip_optional_google_metadata_block(rest: &str) -> Option<&str> {
    for (open, close) in [
        ("<ADDITIONAL_METADATA>", "</ADDITIONAL_METADATA>"),
        ("<USER_SETTINGS_CHANGE>", "</USER_SETTINGS_CHANGE>"),
    ] {
        if let Some(after) = rest.strip_prefix(open) {
            let end = after.find(close)?;
            return Some(&after[end + close.len()..]);
        }
    }
    None
}

/// Extract inner `<USER_REQUEST>` slices for prompt-hash comparison ONLY when the wrapper
/// encloses the entire trimmed text (one or more `<USER_REQUEST>...</USER_REQUEST>` blocks with
/// optional trailing `<ADDITIONAL_METADATA>` / `<USER_SETTINGS_CHANGE>` blocks and nothing else).
/// Never shortens what is stored in `last_user_text`.
fn unwrap_enclosing_google_user_requests(raw: &str) -> Vec<&str> {
    const START: &str = "<USER_REQUEST>";
    const END: &str = "</USER_REQUEST>";
    let mut rest = raw.trim();
    if !rest.starts_with(START) {
        return Vec::new();
    }
    let mut out = Vec::new();
    while !rest.is_empty() {
        let Some(after) = rest.strip_prefix(START) else {
            return Vec::new();
        };
        let Some(e_idx) = after.find(END) else {
            return Vec::new();
        };
        let inner = &after[..e_idx];
        let inner = inner
            .strip_prefix("\r\n")
            .or_else(|| inner.strip_prefix('\n'))
            .unwrap_or(inner);
        let inner = inner
            .strip_suffix("\r\n")
            .or_else(|| inner.strip_suffix('\n'))
            .unwrap_or(inner);
        if !inner.trim().is_empty() {
            out.push(inner);
        }
        rest = after[e_idx + END.len()..].trim_start();
        while let Some(next) = strip_optional_google_metadata_block(rest) {
            rest = next.trim_start();
        }
    }
    out
}

/// Parsed Google response summary alongside ordered normalized events and originals.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GoogleResponseParse {
    pub model: Option<String>,
    pub finish_reason: Option<String>,
    pub seen_candidates: BTreeSet<usize>,
    pub candidate_finish_reasons: BTreeMap<usize, String>,
    pub had_ambiguous_candidates: bool,
    pub saw_function_call: bool,
    pub had_malformed_data: bool,
    pub events: Vec<(NormalizedEvent, Option<Value>)>,
}

impl GoogleResponseParse {
    /// True if more than one candidate index appeared in the response stream.
    pub fn has_multi_candidate(&self) -> bool {
        self.seen_candidates.len() > 1 || self.had_ambiguous_candidates
    }

    /// True if any observed candidate ended with a non-`STOP` `finishReason`.
    pub fn has_incomplete_candidate(&self) -> bool {
        self.candidate_finish_reasons
            .values()
            .any(|fr| fr != "STOP")
    }

    /// True strictly when the sole unambiguous candidate is index `0` and ended with `STOP`.
    pub fn has_primary_stop(&self) -> bool {
        self.seen_candidates.len() == 1
            && self.candidate_finish_reasons.get(&0).map(String::as_str) == Some("STOP")
            && !self.had_ambiguous_candidates
            && !self.has_incomplete_candidate()
    }
}

/// Incremental Google `streamGenerateContent` / `generateContent` SSE/JSON reader.
#[derive(Debug, Default)]
pub struct GoogleStreamReader {
    framer: StreamFramer,
    model: Option<String>,
    finish_reason: Option<String>,
    seen_candidates: BTreeSet<usize>,
    candidate_finish_reasons: BTreeMap<usize, String>,
    had_ambiguous_candidates: bool,
    saw_function_call: bool,
    had_malformed_data: bool,
}

impl GoogleStreamReader {
    pub fn new() -> Self {
        Self::default()
    }

    fn record_candidate_finish(&mut self, cand_idx: usize, fr: &str) {
        self.seen_candidates.insert(cand_idx);
        let prev = self.candidate_finish_reasons.get(&cand_idx).map(String::as_str);
        let keep_existing = prev.is_some_and(|p| p != "STOP") && fr == "STOP";
        if !keep_existing {
            self.candidate_finish_reasons
                .insert(cand_idx, fr.to_string());
        }
        let is_non_stop = fr != "STOP";
        let existing_non_stop = self.finish_reason.as_deref().is_some_and(|e| e != "STOP");
        if is_non_stop || !existing_non_stop {
            self.finish_reason = Some(fr.to_string());
        }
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
        out
    }

    fn handle_payload(&mut self, raw: &Value) -> Vec<NormalizedEvent> {
        let Some(obj) = raw.as_object() else {
            self.had_malformed_data = true;
            return vec![NormalizedEvent::Unknown {
                original: Some(raw.clone()),
                blob_ref: None,
            }];
        };

        if let Some(err) = obj.get("error").and_then(Value::as_object) {
            if let Some(reason) = err.get("message").and_then(Value::as_str) {
                self.finish_reason = Some("error".to_string());
                let status = err
                    .get("code")
                    .and_then(Value::as_u64)
                    .and_then(|c| u16::try_from(c).ok());
                let error_kind = err
                    .get("status")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                return vec![NormalizedEvent::Error {
                    status,
                    error_kind,
                    reason: reason.to_string(),
                }];
            }
        }

        // Support both wrapped `{ response: { candidates, usageMetadata } }` and unwrapped payloads.
        let body = obj
            .get("response")
            .and_then(Value::as_object)
            .unwrap_or(obj);
        if let Some(m) = body
            .get("modelVersion")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.model = Some(m.to_string());
        } else if let Some(m) = obj
            .get("modelVersion")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.model = Some(m.to_string());
        }

        let mut out = Vec::new();
        if let Some(cands) = body.get("candidates").and_then(Value::as_array) {
            let mut frame_indices = BTreeSet::new();
            for cand_val in cands {
                let Some(cand) = cand_val.as_object() else {
                    self.had_ambiguous_candidates = true;
                    continue;
                };
                let raw_idx = cand.get("index").and_then(Value::as_u64);
                let cand_idx = raw_idx.unwrap_or(0) as usize;
                if cands.len() > 1 && (raw_idx.is_none() || !frame_indices.insert(cand_idx)) {
                    self.had_ambiguous_candidates = true;
                }
                self.seen_candidates.insert(cand_idx);
                if let Some(fr) = cand
                    .get("finishReason")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    self.record_candidate_finish(cand_idx, fr);
                }
                if cand_idx != 0 {
                    continue;
                }
                if let Some(parts) = cand
                    .get("content")
                    .and_then(|c| c.get("parts"))
                    .and_then(Value::as_array)
                {
                    for part in parts {
                        let Some(pobj) = part.as_object() else {
                            continue;
                        };
                        if let Some(fc) = pobj.get("functionCall").and_then(Value::as_object) {
                            self.saw_function_call = true;
                            let id = fc
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let tool = fc
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            let input = fc.get("args").cloned().unwrap_or_else(|| json!({}));
                            out.push(NormalizedEvent::ToolCall {
                                id,
                                tool,
                                role: None,
                                input,
                            });
                        } else if let Some(text) = pobj.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                if pobj.get("thought").and_then(Value::as_bool) == Some(true) {
                                    out.push(NormalizedEvent::Thinking {
                                        value: text.to_string(),
                                    });
                                } else {
                                    out.push(NormalizedEvent::Text {
                                        value: text.to_string(),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        if let Some(u) = body.get("usageMetadata").and_then(Value::as_object) {
            if let Some(candidates_tok) = u.get("candidatesTokenCount").and_then(Value::as_u64) {
                if candidates_tok > 0 {
                    out.push(NormalizedEvent::Usage {
                        input: u.get("promptTokenCount").and_then(Value::as_u64).unwrap_or(0),
                        output: candidates_tok,
                        cached: u
                            .get("cachedContentTokenCount")
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                        cache_write: None,
                        model: self.model.clone(),
                    });
                }
            }
        }

        if out.is_empty() {
            vec![NormalizedEvent::Unknown {
                original: Some(raw.clone()),
                blob_ref: None,
            }]
        } else {
            out
        }
    }
}

/// Parse a complete sequence of Google Generative AI response chunks.
pub fn parse_google_response_chunks(chunks: &[Vec<u8>]) -> GoogleResponseParse {
    let mut reader = GoogleStreamReader::new();
    let mut events = Vec::new();
    for chunk in chunks {
        events.extend(reader.push_bytes(chunk));
    }
    events.extend(reader.finish());
    GoogleResponseParse {
        model: reader.model,
        finish_reason: reader.finish_reason,
        seen_candidates: reader.seen_candidates,
        candidate_finish_reasons: reader.candidate_finish_reasons,
        had_ambiguous_candidates: reader.had_ambiguous_candidates,
        saw_function_call: reader.saw_function_call,
        had_malformed_data: reader.had_malformed_data,
        events,
    }
}

/// Construct a Google-shaped permission refusal response payload.
pub fn google_refusal_body(reason: &str, status: u16) -> Value {
    json!({
        "error": {
            "code": status,
            "status": "PERMISSION_DENIED",
            "message": reason,
        }
    })
}

/// Map an HTTP error status code to a Google `NormalizedEvent::Error`.
pub fn google_status_error_event(status: u16, headers: &[(String, String)]) -> NormalizedEvent {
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
    fn matches_sdk_google_wrapped_stream_and_refusal() {
        let frames = [
            json!({
                "response": {
                    "modelVersion": "gemini-2.5-pro",
                    "candidates": [{
                        "content": {
                            "parts": [
                                { "thought": true, "text": "reasoning" },
                                { "text": "Grüße 🚀" }
                            ]
                        }
                    }]
                }
            }),
            json!({
                "response": {
                    "candidates": [{
                        "content": {
                            "parts": [
                                { "functionCall": { "id": "fc_1", "name": "run_command", "args": { "cmd": "ls" } } }
                            ]
                        },
                        "finishReason": "STOP"
                    }],
                    "usageMetadata": {
                        "promptTokenCount": 100,
                        "candidatesTokenCount": 25,
                        "cachedContentTokenCount": 10
                    }
                }
            }),
        ];
        let sse: String = frames.iter().map(|f| format!("data: {f}\n\n")).collect();
        let chunks: Vec<Vec<u8>> = sse.as_bytes().iter().map(|b| vec![*b]).collect();
        let parsed = parse_google_response_chunks(&chunks);
        assert_eq!(parsed.model.as_deref(), Some("gemini-2.5-pro"));
        assert_eq!(parsed.finish_reason.as_deref(), Some("STOP"));
        assert!(parsed.saw_function_call);
        assert!(!parsed.had_malformed_data);
        let bare: Vec<NormalizedEvent> = parsed.events.into_iter().map(|(e, _)| e).collect();
        assert_eq!(
            bare,
            vec![
                NormalizedEvent::Thinking {
                    value: "reasoning".to_string()
                },
                NormalizedEvent::Text {
                    value: "Grüße 🚀".to_string()
                },
                NormalizedEvent::ToolCall {
                    id: "fc_1".to_string(),
                    tool: "run_command".to_string(),
                    role: None,
                    input: json!({ "cmd": "ls" }),
                },
                NormalizedEvent::Usage {
                    input: 100,
                    output: 25,
                    cached: 10,
                    cache_write: None,
                    model: Some("gemini-2.5-pro".to_string()),
                },
            ]
        );
        assert_eq!(
            google_refusal_body("denied", 403),
            json!({ "error": { "code": 403, "status": "PERMISSION_DENIED", "message": "denied" } })
        );
    }

    #[test]
    fn rejects_unusable_requests_collects_contiguous_tool_results_and_guards_candidates() {
        for bad in [
            json!({}),
            json!({ "request": "not-an-object" }),
            json!({ "contents": [] }),
            json!({ "contents": [{ "role": "user", "parts": [] }] }),
            json!({ "contents": [{ "role": "user", "parts": ["bad"] }] }),
            json!({ "contents": [{ "role": "user", "parts": [{}] }] }),
            json!({ "contents": [{ "role": "user", "parts": [{ "functionResponse": null }] }] }),
        ] {
            assert!(summarize_google_request(&bad, None).is_none(), "{bad}");
        }
        // Valid media part remains accepted.
        assert!(summarize_google_request(
            &json!({ "contents": [{ "role": "user", "parts": [{ "inlineData": { "mimeType": "image/png", "data": "AA==" } }] }] }),
            None
        )
        .is_some());

        // Consecutive pure or mixed functionResponse contents collect in order.
        let split_mixed_last = json!({
            "contents": [
                { "role": "user", "parts": [{ "text": "go" }] },
                { "role": "user", "parts": [{ "functionResponse": { "id": "A", "name": "f", "response": "1" } }] },
                { "role": "user", "parts": [
                    { "functionResponse": { "id": "B", "name": "f", "response": { "error": "boom" } } },
                    { "text": "note" }
                ] }
            ]
        });
        let sml = summarize_google_request(&split_mixed_last, None).unwrap();
        assert!(!sml.last_message_is_tool_result);
        assert_eq!(
            sml.trailing_tool_results
                .iter()
                .map(|r| (r.id.as_str(), r.is_error))
                .collect::<Vec<_>>(),
            vec![("A", false), ("B", true)]
        );
        assert!(sml.trailing_tool_results[1].content.contains("boom"));

        let split_mixed_first = json!({
            "contents": [
                { "role": "user", "parts": [{ "text": "go" }] },
                { "role": "user", "parts": [
                    { "functionResponse": { "id": "A", "name": "f", "response": "1" } },
                    { "text": "note" }
                ] },
                { "role": "user", "parts": [{ "functionResponse": { "id": "B", "name": "f", "response": "2" } }] }
            ]
        });
        let smf = summarize_google_request(&split_mixed_first, None).unwrap();
        assert!(smf.last_message_is_tool_result);
        assert_eq!(
            smf.trailing_tool_results
                .iter()
                .map(|r| r.id.as_str())
                .collect::<Vec<_>>(),
            vec!["A", "B"]
        );

        let split = json!({
            "contents": [
                { "role": "user", "parts": [{ "text": "go" }] },
                { "role": "user", "parts": [{ "functionResponse": { "id": "A", "name": "f", "response": "1" } }] },
                { "role": "user", "parts": [{ "functionResponse": { "id": "B", "name": "f", "response": "2" } }] }
            ]
        });
        let ss = summarize_google_request(&split, None).unwrap();
        assert!(ss.last_message_is_tool_result);
        assert_eq!(
            ss.trailing_tool_results
                .iter()
                .map(|r| r.id.as_str())
                .collect::<Vec<_>>(),
            vec!["A", "B"]
        );

        // Exact ID preserved alongside nonblank text; not classified as tool-only.
        let with_text = json!({
            "contents": [{
                "role": "user",
                "parts": [
                    { "functionResponse": { "id": "A", "name": "f", "response": "1" } },
                    { "text": "attached note" }
                ]
            }]
        });
        let sw = summarize_google_request(&with_text, None).unwrap();
        assert!(!sw.last_message_is_tool_result);
        assert_eq!(sw.trailing_tool_results.len(), 1);
        assert_eq!(sw.trailing_tool_results[0].id, "A");

        // Whitespace-only text still counts as tool-only.
        let ws = json!({
            "contents": [{
                "role": "user",
                "parts": [
                    { "functionResponse": { "id": "B", "name": "f", "response": "2" } },
                    { "text": "   " }
                ]
            }]
        });
        let sws = summarize_google_request(&ws, None).unwrap();
        assert!(sws.last_message_is_tool_result);
        assert_eq!(sws.trailing_tool_results[0].id, "B");

        // Interleaved candidates: index 0 MAX_TOKENS then index 1 STOP must stay incomplete.
        let frames = [
            json!({ "candidates": [{ "index": 0, "content": { "parts": [{ "text": "cut" }] }, "finishReason": "MAX_TOKENS" }] }),
            json!({ "candidates": [{ "index": 1, "content": { "parts": [{ "text": "alt" }] }, "finishReason": "STOP" }] }),
        ];
        let sse: String = frames.iter().map(|f| format!("data: {f}\n\n")).collect();
        let parsed = parse_google_response_chunks(&[sse.into_bytes()]);
        assert!(parsed.has_multi_candidate());
        assert!(parsed.has_incomplete_candidate());
        assert_eq!(parsed.finish_reason.as_deref(), Some("MAX_TOKENS"));
        assert!(!parsed.events.iter().any(|(e, _)| matches!(
            e,
            NormalizedEvent::Text { value } if value == "alt"
        )));
        assert!(!parsed.has_primary_stop());

        // Lone index 1 STOP must not satisfy has_primary_stop.
        let lone_one = parse_google_response_chunks(&[
            b"data: {\"candidates\":[{\"index\":1,\"content\":{\"parts\":[{\"text\":\"alt\"}]},\"finishReason\":\"STOP\"}]}\n\n".to_vec(),
        ]);
        assert!(!lone_one.has_primary_stop());

        // Ambiguous multi-entry candidates array with missing/duplicate indices must fail primary stop.
        let ambig = parse_google_response_chunks(&[
            b"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"a\"}]},\"finishReason\":\"STOP\"},{\"content\":{\"parts\":[{\"text\":\"b\"}]},\"finishReason\":\"STOP\"}]}\n\n".to_vec(),
        ]);
        assert!(ambig.had_ambiguous_candidates);
        assert!(!ambig.has_primary_stop());
    }

    #[test]
    fn google_user_request_wrapper_unwraps_only_when_enclosing_and_preserves_stored_text() {
        let wrapped = "<USER_REQUEST>\nReply with exact text: AGY_OK\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 12:00.\n</ADDITIONAL_METADATA>";
        let summary = summarize_google_request(
            &json!({ "contents": [{ "role": "user", "parts": [{ "text": wrapped }] }] }),
            None,
        )
        .expect("enclosing wrapper");
        assert_eq!(
            summary.last_user_sha256.as_deref(),
            Some(prompt_text_sha256("Reply with exact text: AGY_OK").as_str()),
            "enclosing <USER_REQUEST> wrapper must hash inner request for comparison"
        );
        assert_eq!(
            summary.last_user_text.as_deref(),
            Some(wrapped),
            "stored last_user_text must preserve the full verbatim text as sent"
        );

        let embedded = "Please inspect this example:\n<USER_REQUEST>\ninner only\n</USER_REQUEST>\nthanks";
        let embedded_summary = summarize_google_request(
            &json!({ "contents": [{ "role": "user", "parts": [{ "text": embedded }] }] }),
            None,
        )
        .expect("embedded tag");
        assert_eq!(
            embedded_summary.last_user_sha256.as_deref(),
            Some(prompt_text_sha256(embedded).as_str()),
            "embedded <USER_REQUEST> must not unwrap when it does not enclose the whole text"
        );
        assert_eq!(embedded_summary.last_user_text.as_deref(), Some(embedded));
    }
}
