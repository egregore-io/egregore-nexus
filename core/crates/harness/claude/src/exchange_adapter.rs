//! Claude model-exchange adapter translating raw Anthropic proxy HTTP/SSE exchanges into
//! normalized one-shape events and recorder-ready `"seen"` pieces.

use std::collections::BTreeSet;

use nexus_contracts::AgentUpdateKind;
use nexus_harness_core::wire::{
    anthropic_limits_from_headers, build_proxy_error_piece_data, derive_tool_role,
    detect_wire_format, error_kind_from_status, header_value, parse_anthropic_response_chunks,
    parse_retry_after_ms, stamp_event, status_error_event, summarize_anthropic_request,
    AdapterLaneState, AnthropicRequestSummary, ExchangeCaller, ModelExchangeAdapter, NormalizedEvent,
    NormalizedExchange, PromptOriginRef, RawProxyExchange, RequestKind, SeenRecorderPiece,
    WireFormat,
};
use serde_json::{json, Map, Value};

/// Claude-specific [`ModelExchangeAdapter`] running in-process inside Core.
#[derive(Debug, Default, Clone, Copy)]
pub struct ClaudeExchangeAdapter;

impl ClaudeExchangeAdapter {
    /// Create a Claude exchange adapter instance.
    pub const fn new() -> Self {
        Self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExchangeClassification {
    kind: RequestKind,
    reason: &'static str,
}

/// Structural guard for Claude Code's session-title helper request:
/// explicit `"tools": []`, a single `user` message, no positive main `metadata.querySource`,
/// and `output_config.format` enforcing a `json_schema` object with only a required string
/// `title` property (no wording checks). Explicitly linked chats always win
/// before this check runs.
fn is_standalone_title_schema_request(
    req_json: Option<&Value>,
    summary: &AnthropicRequestSummary,
) -> bool {
    if summary.tool_count != 0
        || summary.last_message_is_tool_result
        || summary.user_texts.len() != 1
    {
        return false;
    }
    if summary.metadata.as_ref().is_some_and(|meta| {
        meta.get("querySource")
            .or_else(|| meta.get("query_source"))
            .and_then(Value::as_str)
            .is_some_and(|qs| {
                let qsl = qs.trim().to_ascii_lowercase();
                qsl == "repl_main_thread" || qsl == "main"
            })
    }) {
        return false;
    }
    let Some(root) = req_json.and_then(Value::as_object) else {
        return false;
    };
    let has_explicit_empty_tools = root
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    if !has_explicit_empty_tools {
        return false;
    }
    let single_user_message = root
        .get("messages")
        .and_then(Value::as_array)
        .is_some_and(|msgs| {
            msgs.len() == 1 && msgs[0].get("role").and_then(Value::as_str) == Some("user")
        });
    if !single_user_message {
        return false;
    }
    let Some(format) = root
        .get("output_config")
        .and_then(|v| v.get("format"))
        .and_then(Value::as_object)
    else {
        return false;
    };
    if format.get("type").and_then(Value::as_str) != Some("json_schema") {
        return false;
    }
    let Some(schema) = format.get("schema").and_then(Value::as_object) else {
        return false;
    };
    if schema.get("type").and_then(Value::as_str) != Some("object") {
        return false;
    }
    if schema
        .get("additionalProperties")
        .is_some_and(|v| v.as_bool() != Some(false))
    {
        return false;
    }
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return false;
    };
    if props.len() != 1
        || props
            .get("title")
            .and_then(|v| v.get("type"))
            .and_then(Value::as_str)
            != Some("string")
    {
        return false;
    }
    schema
        .get("required")
        .and_then(Value::as_array)
        .is_some_and(|req| req.len() == 1 && req[0].as_str() == Some("title"))
}

/// Only the final request and its optional text prefill belong to this
/// exchange. Never search backwards across an assistant response or tool.
fn auxiliary_request_blocks(body: &Value, origin: &str) -> Vec<(AgentUpdateKind, Value)> {
    use nexus_harness_core::wire::extract_text_from_content;
    let mut blocks = Vec::new();
    let rows = body["messages"].as_array().map_or(&[][..], Vec::as_slice);
    let Some((last, earlier)) = rows.split_last() else { return blocks };
    let mut prefill = String::new();
    let user = if last["role"] == "assistant" && origin != "unknown" {
        let content = &last["content"];
        if content.as_array().is_some_and(|parts| parts.iter().any(|p| p["type"] != "text")) {
            return blocks;
        }
        prefill = extract_text_from_content(content);
        if prefill.is_empty() { return blocks; }
        earlier.last()
    } else {
        Some(last)
    };
    if let Some(user) = user.filter(|row| row["role"] == "user") {
        let content = &user["content"];
        if let Some(parts) = content.as_array() {
            for part in parts {
                if part["type"] == "tool_result" {
                    let failed = part["is_error"].as_bool().unwrap_or(false);
                    blocks.push((AgentUpdateKind::ToolCall, json!({
                        "id":part["tool_use_id"], "result":part["content"], "isError":failed,
                        "status":if failed { "failed" } else { "completed" }
                    })));
                } else if part["type"] == "text" && part["text"].is_string() {
                    blocks.push((AgentUpdateKind::UserInput, json!({"text":part["text"]})));
                }
            }
        } else if content.is_string() {
            blocks.push((AgentUpdateKind::UserInput, json!({"text":content})));
        }
    }
    if !prefill.is_empty() {
        blocks.push((AgentUpdateKind::Text, json!({"text":prefill,"prefill":true})));
    }
    blocks
}

/// Only explicit metadata and established structural signatures identify
/// internal work. Text heuristics used for routing are not attribution.
fn auxiliary_origin(
    kind: RequestKind,
    reason: &str,
    exchange: &RawProxyExchange,
    body: &Value,
) -> &'static str {
    if ["clientMessageId", "client_message_id"].iter()
        .any(|key| exchange.caller.labels.contains_key(*key))
    {
        return "unknown";
    }
    match reason {
        "header_subagent" | "metadata_subagent" => "harness:subagent",
        "header_purpose_suggestion" | "metadata_purpose_suggestion" => "harness:suggestion",
        "header_purpose_check" | "metadata_purpose_check" | "tiny_max_tokens_no_tools" => {
            "harness:check"
        }
        "title_schema_no_tools" => "harness:title",
        "metadata_query_source" => match kind {
            RequestKind::Check => "harness:check",
            RequestKind::Compaction => "harness:compaction",
            RequestKind::Suggestion => "harness:suggestion",
            RequestKind::Helper => "harness:helper",
            _ => "unknown",
        },
        "header_purpose_helper" | "metadata_purpose_helper" => {
            let purpose = if reason == "header_purpose_helper" {
                header_value(&exchange.request_headers, "x-nexus-purpose")
            } else {
                body["metadata"]["purpose"].as_str()
            };
            match purpose.unwrap_or_default().trim().to_ascii_lowercase().as_str() {
                "title" => "harness:title",
                "summary" => "harness:summary",
                "subagent" => "harness:subagent",
                _ => "harness:helper",
            }
        }
        _ => "unknown",
    }
}

// Claude keeps the main system prompt and tools when it requests a summary.
// Inspect only the final user block, never an instruction replayed in history.
fn generated_compaction(
    summary: &AnthropicRequestSummary,
    request: &Value,
    prompts: &[PromptOriginRef],
) -> bool {
    // Headless Claude sends plain string content for both manual and automatic
    // compaction. last_user_text can point into history after a tool result.
    let block = summary
        .trailing_prompt_blocks
        .last()
        .map(String::as_str)
        .or_else(|| {
            let messages = request.get("messages")?.as_array()?;
            let last = messages.iter().rev().find(|msg| msg["role"] != "system")?;
            if last["role"] != "user" {
                return None;
            }
            last["content"].as_str()
        });
    let Some(text) = block.map(str::trim) else {
        return false;
    };
    if !text.starts_with("CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.")
        || !text.contains("Your task is to create a detailed summary of the conversation so far")
        || !text.contains(
            "REMINDER: Do NOT call any tools. Respond with plain text only — a <summary> block.",
        )
    {
        return false;
    }

    // A client ID can belong to the interrupted turn. An admitted copy of
    // the actual instruction, however, belongs to the person who supplied it.
    let digest = nexus_harness_core::wire::prompt_text_sha256(text);
    !prompts.iter().any(|p| {
        p.text_sha256 == digest || summary.last_user_sha256.as_ref() == Some(&p.text_sha256)
    })
}

fn classify_claude_exchange(
    exchange: &RawProxyExchange,
    format: WireFormat,
    req_json: Option<&Value>,
    summary: Option<&AnthropicRequestSummary>,
    matched_prompt: Option<&PromptOriginRef>,
    state: &AdapterLaneState,
) -> ExchangeClassification {
    let clean_path = exchange.path.split('?').next().unwrap_or(&exchange.path);
    let lower_path = clean_path.to_ascii_lowercase();

    if lower_path.contains("/responses/compact") {
        return ExchangeClassification {
            kind: RequestKind::Compaction,
            reason: "compact_endpoint",
        };
    }
    if !exchange.method.eq_ignore_ascii_case("POST") {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "non_post_method",
        };
    }
    if lower_path.contains("count_tokens")
        || lower_path.contains("/oauth/")
        || lower_path.contains("/usage")
        || lower_path.ends_with("/models")
        || lower_path.contains("/batches")
        || lower_path.contains("/event_logging")
        || lower_path.contains("/telemetry")
    {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "auxiliary_endpoint",
        };
    }
    if format != WireFormat::Anthropic {
        return ExchangeClassification {
            kind: RequestKind::Unknown,
            reason: "unsupported_wire_format",
        };
    }

    let Some(summary) = summary else {
        return ExchangeClassification {
            kind: RequestKind::Unknown,
            reason: "unparseable_request_body",
        };
    };

    // A verified client ID wins even if a real prompt resembles internal work.
    if matched_prompt.is_some_and(|origin| {
        exchange.caller.explicit_client_message_id() == Some(origin.client_message_id.as_str())
    }) {
        return ExchangeClassification {
            kind: RequestKind::Chat,
            reason: "matched_nexus_prompt",
        };
    }

    // Exact same-lane pending tool_use ID continuation also outranks structural heuristics
    // (such as dropped_tools_vs_main_lane), including while a helper is running.
    let matches_pending_tool_id = state.active_turn_id.is_some()
        && summary
            .trailing_tool_results
            .iter()
            .any(|tr| state.pending_tool_call_ids.contains(&tr.tool_use_id));
    if matches_pending_tool_id {
        return ExchangeClassification {
            kind: RequestKind::Chat,
            reason: "matched_pending_tool_result",
        };
    }

    if let Some(purpose) = header_value(&exchange.request_headers, "x-nexus-purpose") {
        match purpose.to_ascii_lowercase().as_str() {
            "compaction" => {
                return ExchangeClassification {
                    kind: RequestKind::Compaction,
                    reason: "header_purpose_compaction",
                };
            }
            "suggestion" => {
                return ExchangeClassification {
                    kind: RequestKind::Suggestion,
                    reason: "header_purpose_suggestion",
                };
            }
            "probe" | "check" => {
                return ExchangeClassification {
                    kind: RequestKind::Check,
                    reason: "header_purpose_check",
                };
            }
            "title" | "summary" | "subagent" | "helper" | "internal" => {
                return ExchangeClassification {
                    kind: RequestKind::Helper,
                    reason: "header_purpose_helper",
                };
            }
            _ => {}
        }
    }

    if header_value(&exchange.request_headers, "x-claude-code-subagent")
        .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1")
    {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "header_subagent",
        };
    }

    if let Some(ref meta) = summary.metadata {
        if meta.get("subagent").and_then(Value::as_bool) == Some(true)
            || meta.get("is_subagent").and_then(Value::as_bool) == Some(true)
            || meta.get("isSubagent").and_then(Value::as_bool) == Some(true)
        {
            return ExchangeClassification {
                kind: RequestKind::Helper,
                reason: "metadata_subagent",
            };
        }
        if let Some(purpose) = meta.get("purpose").and_then(Value::as_str) {
            match purpose.trim().to_ascii_lowercase().as_str() {
                "compaction" => {
                    return ExchangeClassification {
                        kind: RequestKind::Compaction,
                        reason: "metadata_purpose_compaction",
                    };
                }
                "suggestion" => {
                    return ExchangeClassification {
                        kind: RequestKind::Suggestion,
                        reason: "metadata_purpose_suggestion",
                    };
                }
                "probe" | "quota" | "check" => {
                    return ExchangeClassification {
                        kind: RequestKind::Check,
                        reason: "metadata_purpose_check",
                    };
                }
                "title" | "summary" | "subagent" | "helper" | "internal" => {
                    return ExchangeClassification {
                        kind: RequestKind::Helper,
                        reason: "metadata_purpose_helper",
                    };
                }
                _ => {}
            }
        }
        if let Some(qs) = meta
            .get("querySource")
            .or_else(|| meta.get("query_source"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let qsl = qs.to_ascii_lowercase();
            if qsl != "repl_main_thread" && qsl != "main" {
                let kind = if qsl.contains("compact") {
                    RequestKind::Compaction
                } else if qsl.contains("suggest") {
                    RequestKind::Suggestion
                } else if qsl.contains("probe") || qsl.contains("check") {
                    RequestKind::Check
                } else {
                    RequestKind::Helper
                };
                return ExchangeClassification {
                    kind,
                    reason: "metadata_query_source",
                };
            }
        }
    }

    if is_standalone_title_schema_request(req_json, summary) {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "title_schema_no_tools",
        };
    }

    // Text alone can identify a pending prompt only after explicit auxiliary
    // metadata and the standalone title schema have been ruled out.
    if matched_prompt.is_some() {
        return ExchangeClassification {
            kind: RequestKind::Chat,
            reason: "matched_nexus_prompt",
        };
    }

    let sys_lower = summary.system_text.to_ascii_lowercase();
    if sys_lower.contains("generate a title")
        || sys_lower.contains("short title")
        || sys_lower.contains("conversation title")
        || sys_lower.contains("title for this")
        || sys_lower.contains("write a brief title")
        || sys_lower.contains("write a concise title")
    {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "system_title",
        };
    }
    if sys_lower.contains("compact the conversation")
        || sys_lower.contains("conversation compaction")
        || sys_lower.contains("compaction summary")
        || sys_lower.contains("context compaction")
        || sys_lower.contains("summarize this conversation for compaction")
    {
        return ExchangeClassification {
            kind: RequestKind::Compaction,
            reason: "system_compaction",
        };
    }
    if sys_lower.contains("summarize the conversation")
        || sys_lower.contains("summary of the conversation")
    {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "system_summary",
        };
    }

    if !summary.has_any_messages {
        return ExchangeClassification {
            kind: RequestKind::Unknown,
            reason: "empty_conversation_body",
        };
    }

    // Structural startup / capability / quota check: tiny max_tokens, zero tools, <= 1 user turn.
    if summary.max_tokens.is_some_and(|n| n <= 16)
        && summary.tool_count == 0
        && summary.user_texts.len() <= 1
    {
        return ExchangeClassification {
            kind: RequestKind::Check,
            reason: "tiny_max_tokens_no_tools",
        };
    }

    let is_compaction_continuation = state.saw_recent_compaction
        || summary.user_texts.first().is_some_and(|t| {
            t.to_ascii_lowercase()
                .contains("this session is being continued from a previous conversation")
        });

    if let Some(ref root_fp) = state.root_first_user_sha256 {
        if summary.first_user_sha256.as_deref() != Some(root_fp.as_str())
            && !is_compaction_continuation
        {
            if state.main_awaiting_tool_result {
                return ExchangeClassification {
                    kind: RequestKind::Helper,
                    reason: "foreign_root_during_main_tool_wait",
                };
            }
            if let Some(ref main_sys) = state.main_system_head_sha256 {
                if summary.system_head_sha256.as_deref() != Some(main_sys.as_str()) {
                    return ExchangeClassification {
                        kind: RequestKind::Helper,
                        reason: "foreign_root_and_system",
                    };
                }
            }
        }
    }

    if summary
        .user_texts
        .last()
        .is_some_and(|t| t.trim_start().starts_with("[SUGGESTION MODE:"))
    {
        return ExchangeClassification {
            kind: RequestKind::Suggestion,
            reason: "suggestion_mode_envelope",
        };
    }

    if state.main_has_tools && state.main_tool_count >= 2 && summary.tool_count == 0 {
        let is_forked_post_turn = summary.first_user_sha256 == state.root_first_user_sha256
            && summary.user_texts.len() > state.completed_turn_count;
        return ExchangeClassification {
            kind: if is_forked_post_turn {
                RequestKind::Suggestion
            } else {
                RequestKind::Helper
            },
            reason: "dropped_tools_vs_main_lane",
        };
    }

    if state.main_uses_streaming && summary.stream == Some(false) && summary.tool_count == 0 {
        return ExchangeClassification {
            kind: RequestKind::Helper,
            reason: "non_streaming_no_tools_vs_main_lane",
        };
    }

    if let Some(ref main_sys) = state.main_system_head_sha256 {
        if summary.system_head_sha256.as_deref() != Some(main_sys.as_str())
            && summary.tool_count == 0
        {
            return ExchangeClassification {
                kind: RequestKind::Helper,
                reason: "different_system_no_tools",
            };
        }
    }

    ExchangeClassification {
        kind: RequestKind::Chat,
        reason: "main_generation_turn",
    }
}

// Claude replays compacted history as a user block. The native transcript
// owns its compaction record. Remove only that block before matching prompts,
// since an actual instruction may follow it in the same Messages request.
fn separate_continuation(
    summary: &mut AnthropicRequestSummary,
    recent: bool,
    prompts: &[PromptOriginRef],
) {
    const ARTIFACT: &str = "<artifact-content-authored-by-others/>";
    const PREAMBLE: &str = "This session is being continued from a previous conversation that ran out of context.";
    let Some(whole) = summary.last_user_text.as_deref() else { return };
    // The parser has removed system reminders. The artifact marker may
    // occupy a separate block or share the summary block.
    let blocks = &mut summary.trailing_prompt_blocks;
    let marker = blocks.first().is_some_and(|b| b.trim() == ARTIFACT);
    let index = usize::from(marker);
    if marker && blocks.len() == 1 {
        return;
    }
    let block = blocks.get(index).map_or(whole, String::as_str).trim_start();
    let artifact = block.strip_prefix(ARTIFACT);
    let Some(rest) = artifact.unwrap_or(block).trim_start().strip_prefix(PREAMBLE) else {
        return;
    };
    if !recent && !marker && artifact.is_none() && !rest.trim_start().starts_with("The summary below covers") {
        return;
    }
    if prompts.iter().any(|p| summary.last_user_sha256.as_ref() == Some(&p.text_sha256)) {
        return;
    }

    // Keep the full history digests for matching the next request, but
    // attribute this input only to the remaining instruction.
    if !blocks.is_empty() {
        let prefix = blocks[..=index].join("\n");
        let Some(tail) = whole.strip_prefix(&prefix) else { return };
        summary.last_user_text = tail.strip_prefix('\n').map(str::to_owned);
        blocks.drain(..=index);
    } else {
        summary.last_user_text = None;
    }
    summary.last_user_sha256 = summary.last_user_text.as_deref()
        .map(nexus_harness_core::wire::prompt_text_sha256);
}

// Try the literal wire text first. A paste may claim an admitted prompt only
// for a fresh occurrence. Keep the original history digests for replay checks.
fn pasted_prompt(
    summary: &mut AnthropicRequestSummary,
    refs: &[PromptOriginRef],
    caller: &ExchangeCaller,
    state: &AdapterLaneState,
) -> Option<PromptOriginRef> {
    let observed = match summary.trailing_prompt_blocks.as_slice() {
        [] if summary.trailing_tool_results.is_empty() => summary.last_user_text.as_deref()?,
        [block] => block,
        _ => return None,
    };
    let normalized = nexus_common::input_receipt::normalize_line_endings(observed);
    let inner = crate::native::receipt::pasted_content(normalized.trim_start_matches('\n'))?;
    let digest = nexus_harness_core::wire::prompt_text_sha256(inner);
    let origin = nexus_harness_core::wire::match_prompt_origin_ref(
        refs,
        &summary.user_message_digests,
        Some(&digest),
        caller,
        state,
    )?;
    let prompt = inner.to_owned();
    summary.last_user_text = Some(prompt.clone());
    summary.last_user_sha256 = Some(digest);
    summary.trailing_prompt_blocks = vec![prompt];
    Some(origin)
}

// After Stop, Claude can prepend its interruption marker as a separate
// text block to the next user request. Only unwrap a verified new prompt.
// Retain the original occurrence digests so a replay cannot spend another ID.
fn interrupted_followup(
    summary: &mut AnthropicRequestSummary,
    refs: &[PromptOriginRef],
    caller: &ExchangeCaller,
    state: &AdapterLaneState,
) -> Option<PromptOriginRef> {
    let [marker, prompt] = summary.trailing_prompt_blocks.as_slice() else {
        return None;
    };
    let whole = summary.last_user_text.as_deref()?;
    if !summary.trailing_tool_results.is_empty()
        || !matches!(
            marker.as_str(),
            "[Request interrupted by user]" | "[Request interrupted by user for tool use]"
        )
        || whole.split_once('\n') != Some((marker.as_str(), prompt.as_str()))
    {
        return None;
    }
    let digest = nexus_harness_core::wire::prompt_text_sha256(prompt);
    let origin = nexus_harness_core::wire::match_prompt_origin_ref(
        refs, &summary.user_message_digests, Some(&digest), caller, state,
    );
    if origin.is_none() {
        let mut candidate = summary.clone();
        candidate.trailing_prompt_blocks.remove(0);
        let origin = pasted_prompt(&mut candidate, refs, caller, state)?;
        *summary = candidate;
        return Some(origin);
    }
    summary.last_user_text = Some(prompt.clone());
    summary.last_user_sha256 = Some(digest);
    summary.trailing_prompt_blocks.remove(0);
    origin
}

fn attach_exchange_fields(
    obj: &mut Map<String, Value>,
    turn_id: &str,
    exchange: &RawProxyExchange,
) {
    obj.insert("turnId".into(), json!(turn_id));
    if !exchange.exchange_id.trim().is_empty() {
        obj.insert("exchangeId".into(), json!(exchange.exchange_id));
    }
    if let Some(step) = exchange.step_number {
        obj.insert("step".into(), json!(step));
    }
}

fn flush_coalesced_text(
    buf: &mut String,
    kind: AgentUpdateKind,
    turn_id: &str,
    exchange: &RawProxyExchange,
    out: &mut Vec<SeenRecorderPiece>,
) {
    if buf.is_empty() {
        return;
    }
    let text = std::mem::take(buf);
    let mut obj = Map::new();
    attach_exchange_fields(&mut obj, turn_id, exchange);
    obj.insert("text".into(), json!(text));
    out.push(SeenRecorderPiece {
        kind,
        data: Value::Object(obj),
    });
}

impl ModelExchangeAdapter for ClaudeExchangeAdapter {
    fn program(&self) -> &'static str {
        "claude"
    }

    fn supports_wire_format(&self, format: WireFormat) -> bool {
        format == WireFormat::Anthropic
    }

    fn translate_exchange(
        &self,
        exchange: &RawProxyExchange,
        state: &mut AdapterLaneState,
    ) -> NormalizedExchange {
        let format = detect_wire_format(&exchange.path);
        let mut caller = exchange.caller.normalized();
        if caller.program == nexus_harness_core::UNKNOWN_FIELD {
            caller.program = "claude".to_string();
        }

        let req_json = serde_json::from_slice::<Value>(&exchange.request_body).ok();
        let mut req_summary = if format == WireFormat::Anthropic {
            req_json.as_ref().and_then(summarize_anthropic_request)
        } else {
            None
        };
        if let Some(ref s) = req_summary {
            caller = caller.with_resolved_model(s.model.as_deref());
        }

        let is_compaction = exchange.method.eq_ignore_ascii_case("POST")
            && req_summary
                .as_ref()
                .zip(req_json.as_ref())
                .is_some_and(|(s, request)| generated_compaction(s, request, &exchange.prompt_refs));

        if let Some(summary) = req_summary.as_mut().filter(|_| !is_compaction) {
            separate_continuation(summary, state.saw_recent_compaction, &exchange.prompt_refs);
            let mut queued = Vec::new();
            for result in &summary.trailing_tool_results {
                if state.pending_tool_call_ids.contains(&result.tool_use_id) {
                    queued.extend(nexus_harness_core::wire::anthropic::queued_messages(
                        &result.content,
                    ).map(str::to_owned));
                }
            }
            if !queued.is_empty() {
                queued.append(&mut summary.trailing_prompt_blocks);
                let text = queued.join("\n");
                let digest = nexus_harness_core::wire::prompt_text_sha256(&text);
                summary.last_user_sha256 = Some(digest);
                summary.last_user_text = Some(text);
                summary.trailing_prompt_blocks = queued;
            }
        }

        let (classification, matched_prompt) = if is_compaction {
            (
                ExchangeClassification {
                    kind: RequestKind::Compaction,
                    reason: "generated_compaction",
                },
                None,
            )
        } else {
            let matched_prompt = req_summary.as_mut().and_then(|summary| {
                nexus_harness_core::wire::match_prompt_origin_ref(
                    &exchange.prompt_refs,
                    &summary.user_message_digests,
                    summary.last_user_sha256.as_deref(),
                    &caller,
                    state,
                )
                .or_else(|| pasted_prompt(summary, &exchange.prompt_refs, &caller, state))
                .or_else(|| interrupted_followup(summary, &exchange.prompt_refs, &caller, state))
            });

            let classification = classify_claude_exchange(
                exchange,
                format,
                req_json.as_ref(),
                req_summary.as_ref(),
                matched_prompt.as_ref(),
                state,
            );
            (classification, matched_prompt)
        };

        let matched_prompt = matched_prompt.filter(|_| classification.kind == RequestKind::Chat);
        let parsed = if format == WireFormat::Anthropic {
            parse_anthropic_response_chunks(&exchange.response_chunks)
        } else {
            Default::default()
        };
        caller = caller.with_resolved_model(parsed.model.as_deref());

        let mut events = Vec::new();
        let mut recorder_pieces = Vec::new();

        // The native transcript owns the tagged summary. Recording the wire
        // exchange as well would put its text back into history as an answer.
        if matches!(classification.kind, RequestKind::Helper | RequestKind::Suggestion
            | RequestKind::Check)
            && format == WireFormat::Anthropic
            && exchange.method.eq_ignore_ascii_case("POST")
            && classification.reason != "auxiliary_endpoint"
        {
            if let Some(body) = req_json.as_ref() {
                let origin = auxiliary_origin(
                    classification.kind,
                    classification.reason,
                    exchange,
                    body,
                );
                recorder_pieces = nexus_harness_core::wire::auxiliary::record_auxiliary_blocks(
                    exchange, origin, auxiliary_request_blocks(body, origin), &parsed.events,
                );
            }
        }

        // Determine turn attachment for primary Chat exchanges.
        let mut continuation_ids = Vec::new();
        let mut is_tool_continuation = false;
        let mut matching_pending_ids = Vec::new();
        let turn_id = if classification.kind == RequestKind::Chat {
            if let Some(ref s) = req_summary {
                for tr in &s.trailing_tool_results {
                    if state.pending_tool_call_ids.contains(&tr.tool_use_id) {
                        matching_pending_ids.push(tr.tool_use_id.clone());
                    }
                }
            }
            // Prioritize exact pending tool_use IDs even if the caller repeated ex1.prompt_refs
            // in ex2; while tool calls are pending, ignore unrelated tool-only results without
            // mutating the active turn so the real continuation can still attach.
            let exact_pending_continuation =
                state.active_turn_id.is_some() && !matching_pending_ids.is_empty();
            let unrelated_tool_only_while_pending = state.active_turn_id.is_some()
                && !state.pending_tool_call_ids.is_empty()
                && matching_pending_ids.is_empty()
                && req_summary
                    .as_ref()
                    .is_some_and(|s| s.last_message_is_tool_result);
            if unrelated_tool_only_while_pending {
                return NormalizedExchange {
                    exchange_id: exchange.exchange_id.clone(),
                    attempt: exchange.attempt,
                    step_number: exchange.step_number,
                    wire_format: format,
                    turn_id: None,
                    request_kind: RequestKind::Unknown,
                    classification_reason: "unrelated_tool_result_while_pending".to_string(),
                    caller,
                    matched_prompt: None,
                    stop_reason: parsed.stop_reason,
                    awaiting_tool_result: false,
                    incomplete: false,
                    events: Vec::new(),
                    recorder_pieces: Vec::new(),
                };
            }
            let shape_continuation = state.active_turn_id.is_some()
                && state.pending_tool_call_ids.is_empty()
                && matched_prompt.is_none()
                && req_summary
                    .as_ref()
                    .is_some_and(|s| s.last_message_is_tool_result);
            if exact_pending_continuation || shape_continuation {
                is_tool_continuation = true;
                state.active_turn_id.clone()
            } else {
                let fresh = state.mint_turn_id(&exchange.exchange_id);
                state.active_turn_id = Some(fresh.clone());
                state.pending_tool_call_ids.clear();
                state.active_turn_piece_seq = 0;
                state.main_awaiting_tool_result = false;
                state.active_turn_client_message_id = matched_prompt
                    .as_ref()
                    .map(|p| p.client_message_id.clone());
                state.active_turn_origin = matched_prompt
                    .as_ref()
                    .and_then(|p| p.turn_origin.clone());
                state.active_turn_is_meta = matched_prompt.as_ref().is_some_and(|p| p.is_meta);
                state.active_turn_wakeup_source = matched_prompt
                    .as_ref()
                    .and_then(|p| p.wakeup_source.clone());
                Some(fresh)
            }
        } else {
            None
        };

        // Emit rate-limit events from headers (visible across all request kinds for telemetry).
        for lim in anthropic_limits_from_headers(&exchange.response_headers, exchange.occurred_at_ms)
        {
            let num = state.next_number();
            events.push(stamp_event(
                lim,
                &caller,
                turn_id.as_deref(),
                num,
                None,
                None,
            ));
        }

        // Request-side events & recorder pieces for primary Chat exchanges.
        if classification.kind == RequestKind::Chat {
            if let (Some(ref tid), Some(ref summary)) = (&turn_id, &req_summary) {
                let inputs = nexus_harness_core::wire::request_inputs(
                    summary.last_user_text.as_deref(),
                    matched_prompt.as_ref(),
                    is_tool_continuation,
                    &summary.trailing_prompt_blocks,
                    &summary.user_message_digests,
                    exchange,
                    state,
                );
                // Queued envelopes precede sibling blocks in the input list.
                // Spend each admitted occurrence once, across all tool results.
                // request_inputs borrows either the joined message or the
                // exact block. Equal text in a sibling is not attribution.
                let mut blocks = summary.trailing_prompt_blocks.iter();
                if is_tool_continuation {
                    for tr in &summary.trailing_tool_results {
                        if !matching_pending_ids.is_empty() {
                            if !state.pending_tool_call_ids.remove(&tr.tool_use_id) {
                                continue;
                            }
                        } else {
                            state.pending_tool_call_ids.remove(&tr.tool_use_id);
                        }
                        let mut embedded = Vec::new();
                        let content = nexus_harness_core::wire::anthropic::separate_queued_messages(
                            &tr.content,
                            |text, offset, length| {
                                let Some(block) = blocks.next() else { return false };
                                if block != text {
                                    return false;
                                }
                                let Some(origin) = inputs.iter().find_map(|(input, origin)| {
                                    let joined = summary.last_user_text.as_deref()
                                        .is_some_and(|whole| std::ptr::eq(*input, whole));
                                    if joined || std::ptr::eq(*input, block.as_str()) {
                                        *origin
                                    } else {
                                        None
                                    }
                                }) else { return false };
                                embedded.push(json!({
                                    "clientMessageId": origin.client_message_id,
                                    "byteOffset": offset,
                                    "byteLength": length,
                                }));
                                true
                            },
                        );
                        let num = state.next_number();
                        events.push(stamp_event(
                            NormalizedEvent::ToolResult {
                                id: tr.tool_use_id.clone(),
                                content: content.clone(),
                                is_error: tr.is_error,
                            },
                            &caller,
                            Some(tid),
                            num,
                            None,
                            exchange.request_blob_ref.as_deref(),
                        ));
                        let mut obj = Map::new();
                        attach_exchange_fields(&mut obj, tid, exchange);
                        obj.insert("id".into(), json!(tr.tool_use_id));
                        obj.insert(
                            "status".into(),
                            json!(if tr.is_error { "failed" } else { "completed" }),
                        );
                        obj.insert("result".into(), json!(content));
                        if !embedded.is_empty() {
                            obj.insert("embeddedInputs".into(), Value::Array(embedded));
                        }
                        obj.insert("isError".into(), json!(tr.is_error));
                        recorder_pieces.push(SeenRecorderPiece {
                            kind: AgentUpdateKind::ToolCall,
                            data: Value::Object(obj),
                        });
                    }
                }
                for (user_text, origin) in inputs {
                    let num = state.next_number();
                    events.push(stamp_event(
                        NormalizedEvent::Message {
                            role: "user".to_string(),
                            text: user_text.to_owned(),
                            id: None,
                            model: Some(caller.model.clone()),
                        },
                        &caller,
                        Some(tid),
                        num,
                        None,
                        exchange.request_blob_ref.as_deref(),
                    ));
                    let mut obj = Map::new();
                    attach_exchange_fields(&mut obj, tid, exchange);
                    obj.insert("text".into(), json!(user_text));
                    nexus_harness_core::wire::attach_input_origin(&mut obj, origin);
                    if let Some(origin) = origin.filter(|_| is_tool_continuation) {
                        continuation_ids.push(origin.client_message_id.clone());
                    }
                    recorder_pieces.push(SeenRecorderPiece {
                        kind: AgentUpdateKind::UserInput,
                        data: Value::Object(obj),
                    });
                }
            }
        }

        // Response-side events (and coalesced finished recorder pieces for primary Chat turns).
        let mut emitted_tool_ids: BTreeSet<String> = BTreeSet::new();
        let mut saw_error_event = false;
        let mut pending_text = String::new();
        let mut pending_thinking = String::new();

        for (mut ev, orig) in parsed.events {
            // A compact response can carry billing and failure signals, but
            // its generated text is never a live assistant message.
            let orig = if classification.kind == RequestKind::Compaction {
                match ev {
                    NormalizedEvent::Usage { .. }
                    | NormalizedEvent::Limit { .. }
                    | NormalizedEvent::Error { .. } => None,
                    _ => continue,
                }
            } else {
                orig
            };
            if let NormalizedEvent::ToolCall { tool, role, .. } = &mut ev {
                *role = derive_tool_role(&caller.program, tool);
            }
            if matches!(ev, NormalizedEvent::Error { .. }) {
                saw_error_event = true;
            }

            if classification.kind == RequestKind::Chat {
                if let Some(ref tid) = turn_id {
                    match &ev {
                        NormalizedEvent::Thinking { value } => {
                            flush_coalesced_text(
                                &mut pending_text,
                                AgentUpdateKind::Text,
                                tid,
                                exchange,
                                &mut recorder_pieces,
                            );
                            pending_thinking.push_str(value);
                        }
                        NormalizedEvent::Text { value } => {
                            flush_coalesced_text(
                                &mut pending_thinking,
                                AgentUpdateKind::Thinking,
                                tid,
                                exchange,
                                &mut recorder_pieces,
                            );
                            pending_text.push_str(value);
                        }
                        NormalizedEvent::ToolCall {
                            id,
                            tool,
                            role,
                            input,
                        } => {
                            flush_coalesced_text(
                                &mut pending_thinking,
                                AgentUpdateKind::Thinking,
                                tid,
                                exchange,
                                &mut recorder_pieces,
                            );
                            flush_coalesced_text(
                                &mut pending_text,
                                AgentUpdateKind::Text,
                                tid,
                                exchange,
                                &mut recorder_pieces,
                            );
                            if !id.is_empty() {
                                emitted_tool_ids.insert(id.clone());
                                state.pending_tool_call_ids.insert(id.clone());
                            }
                            let mut obj = Map::new();
                            attach_exchange_fields(&mut obj, tid, exchange);
                            obj.insert("id".into(), json!(id));
                            obj.insert("tool".into(), json!(tool));
                            if let Some(r) = role {
                                obj.insert("role".into(), json!(r));
                            }
                            obj.insert("input".into(), input.clone());
                            obj.insert("status".into(), json!("running"));
                            recorder_pieces.push(SeenRecorderPiece {
                                kind: AgentUpdateKind::ToolCall,
                                data: Value::Object(obj),
                            });
                        }
                        NormalizedEvent::Error {
                            reason,
                            error_kind,
                            status,
                        } => {
                            flush_coalesced_text(
                                &mut pending_thinking,
                                AgentUpdateKind::Thinking,
                                tid,
                                exchange,
                                &mut recorder_pieces,
                            );
                            flush_coalesced_text(
                                &mut pending_text,
                                AgentUpdateKind::Text,
                                tid,
                                exchange,
                                &mut recorder_pieces,
                            );
                            let retry_after_ms = parse_retry_after_ms(
                                &exchange.response_headers,
                                exchange.occurred_at_ms,
                            );
                            recorder_pieces.push(SeenRecorderPiece {
                                kind: AgentUpdateKind::DeliveryStatus,
                                data: build_proxy_error_piece_data(
                                    &caller.session,
                                    Some(tid),
                                    state.active_turn_client_message_id.as_deref(),
                                    status.or(exchange.status),
                                    error_kind.as_deref(),
                                    retry_after_ms,
                                    reason,
                                    exchange.occurred_at_ms,
                                ),
                            });
                        }
                        _ => {}
                    }
                }
            }

            let num = state.next_number();
            events.push(stamp_event(
                ev,
                &caller,
                turn_id.as_deref(),
                num,
                orig,
                exchange.response_blob_ref.as_deref(),
            ));
        }

        if classification.kind == RequestKind::Chat {
            if let Some(ref tid) = turn_id {
                flush_coalesced_text(
                    &mut pending_thinking,
                    AgentUpdateKind::Thinking,
                    tid,
                    exchange,
                    &mut recorder_pieces,
                );
                flush_coalesced_text(
                    &mut pending_text,
                    AgentUpdateKind::Text,
                    tid,
                    exchange,
                    &mut recorder_pieces,
                );
            }
        }

        let http_error = exchange.status.is_some_and(|s| s >= 400);
        if http_error && !saw_error_event {
            let status = exchange.status.unwrap_or(500);
            let err_ev = status_error_event(status, &exchange.response_headers);
            let retry_after_ms =
                parse_retry_after_ms(&exchange.response_headers, exchange.occurred_at_ms);
            if classification.kind == RequestKind::Chat {
                if let Some(ref tid) = turn_id {
                    recorder_pieces.push(SeenRecorderPiece {
                        kind: AgentUpdateKind::DeliveryStatus,
                        data: build_proxy_error_piece_data(
                            &caller.session,
                            Some(tid),
                            state.active_turn_client_message_id.as_deref(),
                            Some(status),
                            error_kind_from_status(status),
                            retry_after_ms,
                            &format!("upstream HTTP error {status}"),
                            exchange.occurred_at_ms,
                        ),
                    });
                }
            }
            let num = state.next_number();
            events.push(stamp_event(
                err_ev,
                &caller,
                turn_id.as_deref(),
                num,
                None,
                exchange.response_blob_ref.as_deref(),
            ));
            saw_error_event = true;
        }

        let mut awaiting_tool_result = false;
        let incomplete = exchange.truncated
            || http_error
            || saw_error_event
            || parsed.had_malformed_data
            || (classification.kind == RequestKind::Chat && parsed.stop_reason.is_none());

        match classification.kind {
            RequestKind::Chat => {
                awaiting_tool_result = !incomplete
                    && (parsed.stop_reason.as_deref() == Some("tool_use")
                        || (!emitted_tool_ids.is_empty()
                            && parsed.stop_reason.as_deref() != Some("end_turn")));

                if let Some(ref summary) = req_summary {
                    if !http_error {
                        if let Some(ref first_fp) = summary.first_user_sha256 {
                            state.root_first_user_sha256 = Some(first_fp.clone());
                        }
                        if let Some(ref sys_fp) = summary.system_head_sha256 {
                            state.main_system_head_sha256 = Some(sys_fp.clone());
                        }
                        if summary.tool_count > 0 {
                            state.main_has_tools = true;
                            state.main_tool_count = state.main_tool_count.max(summary.tool_count);
                        }
                        if summary.stream == Some(true) {
                            state.main_uses_streaming = true;
                        }
                        state.saw_recent_compaction = false;
                    }
                }

                if !http_error && !saw_error_event {
                    for cid in continuation_ids {
                        state.consume_client_message_id(&cid);
                    }
                }
                if awaiting_tool_result {
                    for piece in &mut recorder_pieces {
                        if let Some(obj) = piece.data.as_object_mut() {
                            obj.insert("pieceSeq".into(), json!(state.next_turn_piece_seq()));
                        }
                    }
                    if !http_error && !saw_error_event {
                        if let Some(cid) = state.active_turn_client_message_id.clone() {
                            state.consume_client_message_id(&cid);
                        }
                        if let Some(ref s) = req_summary {
                            state.record_observed_user_digests(&s.user_message_digests);
                        }
                    }
                    state.main_awaiting_tool_result = true;
                } else if let Some(ref tid) = turn_id {
                    for piece in &mut recorder_pieces {
                        if let Some(obj) = piece.data.as_object_mut() {
                            obj.insert("pieceSeq".into(), json!(state.next_turn_piece_seq()));
                        }
                    }
                    let end_seq = state.next_turn_piece_seq();
                    let mut obj = Map::new();
                    attach_exchange_fields(&mut obj, tid, exchange);
                    obj.insert("pieceSeq".into(), json!(end_seq));
                    obj.insert("pieceCount".into(), json!(end_seq));
                    if let Some(ref cid) = state.active_turn_client_message_id {
                        obj.insert("clientMessageId".into(), json!(cid));
                    }
                    if let Some(ref sr) = parsed.stop_reason {
                        obj.insert("stopReason".into(), json!(sr));
                    }
                    if incomplete {
                        obj.insert("incomplete".into(), json!(true));
                    }
                    recorder_pieces.push(SeenRecorderPiece {
                        kind: AgentUpdateKind::TurnEnd,
                        data: Value::Object(obj),
                    });
                    if !http_error && !saw_error_event {
                        if let Some(cid) = state.active_turn_client_message_id.clone() {
                            state.consume_client_message_id(&cid);
                        }
                        if let Some(ref s) = req_summary {
                            state.record_observed_user_digests(&s.user_message_digests);
                        }
                    }
                    state.finish_active_turn();
                }
            }
            RequestKind::Compaction => {
                state.saw_recent_compaction = true;
                recorder_pieces.push(SeenRecorderPiece {
                    kind: AgentUpdateKind::Compaction,
                    data: json!({
                        "operationId": exchange.exchange_id,
                        "phase": "ended",
                        "source": "proxy",
                        "endedAt": exchange.occurred_at_ms,
                    }),
                });
            }
            RequestKind::Check
            | RequestKind::Suggestion
            | RequestKind::Helper
            | RequestKind::Unknown => {}
        }

        NormalizedExchange {
            exchange_id: exchange.exchange_id.clone(),
            attempt: exchange.attempt,
            step_number: exchange.step_number,
            wire_format: format,
            turn_id,
            request_kind: classification.kind,
            classification_reason: classification.reason.to_string(),
            caller,
            matched_prompt: matched_prompt.filter(|origin| {
                !is_tool_continuation || recorder_pieces.iter().any(|piece| {
                    piece.kind == AgentUpdateKind::UserInput
                        && piece.data["clientMessageId"] == origin.client_message_id
                })
            }),
            stop_reason: parsed.stop_reason,
            awaiting_tool_result,
            incomplete,
            events,
            recorder_pieces,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nexus_harness_core::wire::{prompt_text_sha256, ToolRole};

    fn claude_caller() -> ExchangeCaller {
        ExchangeCaller {
            agent: "operator-agent".into(),
            session: "s_claude_1".into(),
            program: "claude".into(),
            model: "unknown".into(),
            login: "acct-1".into(),
            labels: Default::default(),
        }
    }

    fn make_messages_req(
        system: &str,
        messages: Value,
        tools: Value,
        max_tokens: u64,
        stream: bool,
    ) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-6",
            "system": system,
            "max_tokens": max_tokens,
            "stream": stream,
            "tools": tools,
            "messages": messages,
        }))
        .unwrap()
    }

    #[test]
    fn pasted_prompt_matches_once_per_occurrence_with_and_without_images() {
        let adapter = ClaudeExchangeAdapter::new();
        let prompt = "line one\nline two";
        let reference = |id: &str, text: &str| PromptOriginRef {
            client_message_id: id.into(),
            text_sha256: nexus_harness_core::wire::prompt_text_sha256(text),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        let paste = format!("\n\n<pasted_content id=\"p1\">\n{prompt}\n</pasted_content id=\"p1\">\n");
        for content in [
            json!(paste),
            json!([{"type":"image","source":{"type":"base64","data":"AQ=="}},
                   {"type":"text","text":paste}]),
        ] {
            let user = json!({"role":"user","content":content});
            let mut request = RawProxyExchange {
                exchange_id: "paste".into(),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                caller: claude_caller(),
                request_body: make_messages_req("Test", json!([user]), json!([]), 1024, false),
                prompt_refs: vec![reference("one", prompt), reference("two", prompt)],
                response_chunks: vec![br#"{"type":"message","role":"assistant","content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn"}"#.to_vec()],
                ..Default::default()
            };
            let mut literal = request.clone();
            literal.prompt_refs.push(reference("literal", &paste));
            let exact = adapter.translate_exchange(&literal, &mut AdapterLaneState::default());
            assert_eq!(exact.matched_prompt.unwrap().client_message_id, "literal");
            let mut invalid = request.clone();
            invalid.request_body = make_messages_req(
                "Test", json!([{"role":"user","content":paste.replacen("p1", "p2", 1)}]),
                json!([]), 1024, false,
            );
            assert!(adapter.translate_exchange(&invalid, &mut AdapterLaneState::default())
                .matched_prompt.is_none());
            let mut state = AdapterLaneState::default();
            let first = adapter.translate_exchange(&request, &mut state);
            assert_eq!(first.recorder_pieces[0].data["text"], prompt);
            assert_eq!(first.recorder_pieces.last().unwrap().data["clientMessageId"], "one");
            assert!(adapter.translate_exchange(&request, &mut state).matched_prompt.is_none());
            request.exchange_id = "another".into();
            request.request_body = make_messages_req(
                "Test", json!([user, {"role":"assistant","content":"answer"}, user]),
                json!([]), 1024, false,
            );
            let second = adapter.translate_exchange(&request, &mut state);
            assert_eq!(second.matched_prompt.unwrap().client_message_id, "two");
        }
    }

    #[test]
    fn interrupted_followup_uses_only_the_next_admitted_prompt() {
        let adapter = ClaudeExchangeAdapter::new();
        let marker = "[Request interrupted by user]";
        let prompt = "try again";
        let whole = format!("{marker}\n{prompt}");
        let body = |content| make_messages_req(
            "Test",
            json!([
                {"role":"user","content":"stop this"},
                {"role":"assistant","content":"partial"},
                {"role":"user","content":content}
            ]),
            json!([]), 1024, false,
        );
        let reference = |id: &str, text: &str| PromptOriginRef {
            client_message_id: id.into(),
            text_sha256: prompt_text_sha256(text),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        let mut request = RawProxyExchange {
            exchange_id: "after-stop".into(),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            caller: claude_caller(),
            request_body: body(json!([
                {"type":"text","text":marker}, {"type":"text","text":prompt}
            ])),
            prompt_refs: vec![reference("old", prompt), reference("new", prompt)],
            response_chunks: vec![br#"{"type":"message","role":"assistant","content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn"}"#.to_vec()],
            ..Default::default()
        };
        let mut state = AdapterLaneState::default();
        state.consume_client_message_id("old");
        let out = adapter.translate_exchange(&request, &mut state);
        let inputs: Vec<_> = out.recorder_pieces.iter()
            .filter(|p| p.kind == AgentUpdateKind::UserInput).collect();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].data["clientMessageId"], "new");
        assert_eq!(inputs[0].data["text"], prompt);
        assert_eq!(out.recorder_pieces.last().unwrap().data["clientMessageId"], "new");
        assert!(adapter.translate_exchange(&request, &mut state).matched_prompt.is_none());

        let mut pasted = request.clone();
        pasted.request_body = body(json!([
            {"type":"text","text":marker},
            {"type":"text","text":"<pasted_content id=\"p1\">\ntry again\n</pasted_content id=\"p1\">"}
        ]));
        let resumed = adapter.translate_exchange(&pasted, &mut AdapterLaneState::default());
        assert_eq!(resumed.recorder_pieces[0].data["text"], prompt);
        assert_eq!(resumed.recorder_pieces[0].data["clientMessageId"], "old");

        // A matching whole message wins. A marker typed in prose stays literal.
        request.prompt_refs.push(reference("full", &whole));
        let full = adapter.translate_exchange(&request, &mut AdapterLaneState::default());
        assert_eq!(full.recorder_pieces[0].data["clientMessageId"], "full");
        assert_eq!(full.recorder_pieces[0].data["text"], whole);
        request.prompt_refs.pop();
        let mut missing = request.clone();
        missing.prompt_refs.clear();
        let unlinked = adapter.translate_exchange(&missing, &mut AdapterLaneState::default());
        assert_eq!(unlinked.recorder_pieces[0].data["text"], whole);
        assert!(unlinked.matched_prompt.is_none());
        request.request_body = body(json!([{"type":"text","text":whole}]));
        let literal = adapter.translate_exchange(&request, &mut AdapterLaneState::default());
        assert!(literal.matched_prompt.is_none());
        assert_eq!(literal.recorder_pieces[0].data["text"], whole);
    }

    #[test]
    fn continuation_summary_does_not_speak_for_the_user() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let mut request = RawProxyExchange {
            exchange_id: "resume".into(),
            method: "POST".into(),
            path: "/v1/messages".into(),
            attempt: 1,
            status: Some(200),
            caller: claude_caller(),
            response_chunks: vec![br#"{"type":"message","role":"assistant","content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn"}"#.to_vec()],
            ..Default::default()
        };
        let summary = "This session is being continued from a previous conversation that ran out of context. Summary: previous work";
        let content = json!([
            {"type":"text","text":"<system-reminder>context</system-reminder>"},
            {"type":"text","text":"<artifact-content-authored-by-others/>"},
            {"type":"text","text":summary}
        ]);
        state.saw_recent_compaction = true;
        request.request_body = make_messages_req(
            "Test", json!([{"role":"user","content":content}]), json!([]), 1024, false,
        );
        let out = adapter.translate_exchange(&request, &mut state);
        assert_eq!(out.request_kind, RequestKind::Chat);
        assert!(!out.recorder_pieces.iter().any(|p| p.kind == AgentUpdateKind::UserInput));
        assert!(!out.events.iter().any(|e| matches!(
            &e.event, NormalizedEvent::Message { role, .. } if role == "user"
        )));
        assert!(out.recorder_pieces.iter().any(|p| p.kind == AgentUpdateKind::Text && p.data["text"] == "answer"));

        let ordinary = "This session is being continued from a previous conversation about invoices. Find the total.";
        let mut combined = content.clone();
        combined.as_array_mut().unwrap().push(json!({"type":"text","text":"Find the total."}));
        for (body, recent, expected) in [
            (json!(ordinary), false, ordinary),
            (combined, true, "Find the total."),
        ] {
            let mut lane = AdapterLaneState::default();
            lane.saw_recent_compaction = recent;
            request.request_body = make_messages_req(
                "Test", json!([{"role":"user","content":body}]), json!([]), 1024, false,
            );
            let result = adapter.translate_exchange(&request, &mut lane);
            let inputs: Vec<_> = result.recorder_pieces.iter()
                .filter(|p| p.kind == AgentUpdateKind::UserInput)
                .map(|p| p.data["text"].as_str().unwrap())
                .collect();
            assert_eq!(inputs, [expected]);
        }

        request.exchange_id = "followup".into();
        request.request_body = make_messages_req(
            "Test", json!([{"role":"user","content":content},
                {"role":"assistant","content":"answer"},
                {"role":"user","content":"Please continue"}]), json!([]), 1024, false,
        );
        let next = adapter.translate_exchange(&request, &mut state);
        assert!(next.recorder_pieces.iter().any(|p| p.kind == AgentUpdateKind::UserInput && p.data["text"] == "Please continue"));
    }

    #[test]
    fn explicit_auxiliary_purpose_preserves_payload_and_respects_linked_input() {
        use nexus_harness_core::wire::prompt_text_sha256;

        let adapter = ClaudeExchangeAdapter::new();
        let text = "  Raw request\n<system-reminder>quoted</system-reminder>  ";
        let mut request = RawProxyExchange {
            exchange_id: "summary".into(),
            method: "POST".into(),
            path: "/v1/messages".into(),
            attempt: 1,
            status: Some(200),
            caller: claude_caller(),
            request_headers: vec![("x-nexus-purpose".into(), "summary".into())],
            request_body: make_messages_req(
                "Test", json!([{"role":"user","content":text}]), json!([]), 256, false,
            ),
            response_chunks: vec![br#"{"type":"message","role":"assistant","content":[{"type":"text","text":"answer"}],"stop_reason":"end_turn"}"#.to_vec()],
            ..Default::default()
        };
        let mut state = AdapterLaneState::default();
        let result = adapter.translate_exchange(&request, &mut state);
        assert!(result.turn_id.is_none());
        assert_eq!(state.completed_turn_count, 0);
        assert_eq!(result.recorder_pieces.len(), 2);
        assert_eq!(result.recorder_pieces[0].data["text"], text);
        assert_eq!(result.recorder_pieces[1].data["text"], "answer");
        for p in result.recorder_pieces {
            assert_eq!(p.data["turnOrigin"], "harness:summary");
            assert!(p.data.get("turnId").is_none());
        }
        request.prompt_refs.push(PromptOriginRef {
            client_message_id: "linked".into(),
            text_sha256: prompt_text_sha256("Raw request"),
            turn_origin: Some("operator".into()),
            ..Default::default()
        });
        request.caller.labels.insert("clientMessageId".into(), "linked".into());
        let linked = adapter.translate_exchange(&request, &mut state);
        assert_eq!(linked.request_kind, RequestKind::Chat);
        assert_eq!(linked.recorder_pieces[0].data["turnOrigin"], "operator");
    }

    fn pending_tool_fixture() -> (ClaudeExchangeAdapter, AdapterLaneState, RawProxyExchange, NormalizedExchange) {
        use nexus_harness_core::wire::{prompt_text_sha256, PromptOriginRef};

        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let mut request = RawProxyExchange {
            exchange_id: "start".into(),
            method: "POST".into(),
            path: "/v1/messages".into(),
            attempt: 1,
            status: Some(200),
            caller: claude_caller(),
            request_body: include_bytes!("../tests/fixtures/mixed/first.json").to_vec(),
            response_chunks: vec![include_bytes!("../tests/fixtures/mixed/tool.sse").to_vec()],
            ..Default::default()
        };
        let reference = |id: &str, text: &str| PromptOriginRef {
            client_message_id: id.into(),
            text_sha256: prompt_text_sha256(text),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        request.prompt_refs.push(reference("one", "LOOP_FIRST"));
        let start = adapter.translate_exchange(&request, &mut state);
        assert!(start.awaiting_tool_result);
        assert_eq!(start.recorder_pieces[0].data["clientMessageId"], "one");

        request.prompt_refs.push(reference("two", "LOOP_SECOND"));
        (adapter, state, request, start)
    }

    #[test]
    fn summary_collision_keeps_pending_id_for_real_continuation() {
        let (adapter, mut state, mut request, start) = pending_tool_fixture();
        request.exchange_id = "continuation".into();
        let mut aux = request.clone();
        aux.exchange_id = "summary".into();
        aux.request_headers.push(("x-nexus-purpose".into(), "summary".into()));
        aux.request_body = make_messages_req(
            "Test", json!([{"role":"user","content":"LOOP_SECOND"}]), json!([]), 256, false,
        );
        aux.response_chunks.clear();
        let before = state.clone();
        assert!(!before.pending_tool_call_ids.is_empty());
        let internal = adapter.translate_exchange(&aux, &mut state);
        assert_eq!(internal.request_kind, RequestKind::Helper);
        assert!(internal.turn_id.is_none() && internal.matched_prompt.is_none());
        assert_eq!(internal.recorder_pieces[0].data["turnOrigin"], "harness:summary");
        assert!(internal.recorder_pieces.iter().all(|p| p.data.get("clientMessageId").is_none()));
        assert_eq!(state.active_turn_id, before.active_turn_id);
        assert_eq!(state.active_turn_client_message_id, before.active_turn_client_message_id);
        assert_eq!(state.active_turn_piece_seq, before.active_turn_piece_seq);
        assert_eq!(state.pending_tool_call_ids, before.pending_tool_call_ids);
        assert_eq!(state.last_observed_user_tail, before.last_observed_user_tail);
        assert_eq!(state.completed_turn_count, before.completed_turn_count);
        assert!(state.main_awaiting_tool_result);
        assert!(!state.is_client_message_consumed("two"));

        let mut metadata = aux.clone();
        metadata.request_headers.clear();
        let mut body: Value = serde_json::from_slice(&metadata.request_body).unwrap();
        body["metadata"] = json!({"purpose":"summary"});
        metadata.request_body = body.to_string().into_bytes();
        let summary = adapter.translate_exchange(&metadata, &mut state);
        assert_eq!(summary.request_kind, RequestKind::Helper);
        assert!(summary.matched_prompt.is_none());
        assert_eq!(summary.recorder_pieces[0].data["turnOrigin"], "harness:summary");

        for key in ["clientMessageId", "client_message_id"] {
            let mut linked = aux.clone();
            linked.caller.labels.insert(key.into(), "two".into());
            let chat = adapter.translate_exchange(&linked, &mut before.clone());
            assert_eq!(chat.request_kind, RequestKind::Chat);
            assert_eq!(chat.recorder_pieces[0].data["clientMessageId"], "two");
        }

        request.request_body = include_bytes!("../tests/fixtures/mixed/second.json").to_vec();
        request.response_chunks.clear();
        request.truncated = true;
        let next = adapter.translate_exchange(&request, &mut state);
        assert_eq!(next.turn_id, start.turn_id);
        assert_eq!(next.recorder_pieces[0].kind, AgentUpdateKind::ToolCall);
        let inputs: Vec<_> = next.recorder_pieces.iter()
            .filter(|p| p.kind == AgentUpdateKind::UserInput).collect();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].data["clientMessageId"], "two");
        assert_eq!(inputs[0].data["text"], "LOOP_SECOND");
        assert!(state.is_client_message_consumed("two"));
    }

    #[test]
    fn interrupted_mixed_request_keeps_the_tool_and_new_input() {
        let (adapter, mut state, mut request, start) = pending_tool_fixture();
        request.exchange_id = "interrupted".into();
        request.request_body = include_bytes!("../tests/fixtures/mixed/second.json").to_vec();
        request.response_chunks.clear();
        request.truncated = true;
        let mut unlinked = request.clone();
        unlinked.prompt_refs.pop();
        let kept = adapter.translate_exchange(&unlinked, &mut state.clone());
        let body: Value = serde_json::from_slice(&request.request_body).unwrap();
        let original = body["messages"][2]["content"][0]["content"].as_str().unwrap();
        assert_eq!(kept.recorder_pieces[0].data["result"], original);
        assert!(kept.recorder_pieces[0].data.get("embeddedInputs").is_none());
        assert!(!kept.recorder_pieces.iter().any(|p| p.kind == AgentUpdateKind::UserInput));
        // Two equal envelopes, one waiting ID. The second envelope and a
        // similar ordinary reminder must remain byte-for-byte intact.
        let mut repeated = request.clone();
        let mut repeated_body = body.clone();
        let prefix = "π <system-reminder>LOOP_SECOND</system-reminder>";
        repeated_body["messages"][2]["content"][0]["content"] =
            json!(format!("{prefix}{original}{original}"));
        repeated.request_body = repeated_body.to_string().into_bytes();
        let pair = adapter.translate_exchange(&repeated, &mut state.clone());
        let pair_result = &pair.recorder_pieces[0].data;
        assert_eq!(pair_result["embeddedInputs"].as_array().unwrap().len(), 1);
        assert_eq!(pair_result["embeddedInputs"][0]["byteOffset"],
            prefix.len() + original.find("<system-reminder>").unwrap());
        let remaining = pair_result["result"].as_str().unwrap();
        assert!(remaining.starts_with(prefix) && remaining.ends_with(original));
        assert_eq!(pair.recorder_pieces.iter().filter(|p| p.kind == AgentUpdateKind::UserInput).count(), 1);
        let next = adapter.translate_exchange(&request, &mut state);
        assert_eq!(next.turn_id, start.turn_id);
        assert!(next.incomplete);
        let output = next.recorder_pieces[0].data["result"].as_str().unwrap();
        let offset = original.find("<system-reminder>").unwrap();
        let end = original.find("</system-reminder>").unwrap() + "</system-reminder>".len();
        assert_eq!(next.recorder_pieces[0].data["embeddedInputs"], json!([{
            "clientMessageId":"two", "byteOffset":offset, "byteLength":end-offset
        }]));
        assert_eq!(output, format!("{}{}", &original[..offset], &original[end..]));
        assert!(output.starts_with("(Bash completed with no output)"));
        assert!(output.contains("<total_tokens>14999980 tokens left</total_tokens>"));
        assert!(!output.contains("LOOP_SECOND"));
        assert!(next.events.iter().any(|event| matches!(
            &event.event, NormalizedEvent::ToolResult { content, .. } if content == output
        )));
        let pieces = next.recorder_pieces;
        assert_eq!(pieces.len(), 3);
        assert_eq!(pieces[0].kind, AgentUpdateKind::ToolCall);
        assert_eq!(pieces[1].kind, AgentUpdateKind::UserInput);
        assert_eq!(pieces[1].data["clientMessageId"], "two");
        assert_eq!(pieces[1].data["text"], "LOOP_SECOND");
        assert_eq!(pieces[2].kind, AgentUpdateKind::TurnEnd);
        assert_eq!(pieces[2].data["clientMessageId"], "one");
        assert!(state.is_client_message_consumed("two"));
    }

    #[test]
    fn repeated_queued_messages_count_once_per_tool_boundary() {
        let mut body: Value = serde_json::from_slice(include_bytes!(
            "../tests/fixtures/mixed/second.json"
        )).unwrap();
        let first = summarize_anthropic_request(&body).unwrap();
        assert_eq!(first.user_message_digests.len(), 2);
        let mut lane = AdapterLaneState::default();
        lane.record_observed_user_digests(&first.user_message_digests);
        let mut result = body["messages"][2].clone();
        result["content"][0]["tool_use_id"] = json!("next");
        body["messages"].as_array_mut().unwrap().push(result);
        let second = summarize_anthropic_request(&body).unwrap();
        assert!(lane.has_new_user_prompt_occurrence(&second.user_message_digests));
        assert_eq!(second.user_message_digests.len(), 3);
        assert_eq!(second.user_message_digests[2], prompt_text_sha256("LOOP_SECOND"));

        body["messages"][3]["content"][0]["content"] =
            json!("<system-reminder>LOOP_SECOND</system-reminder>");
        let notice = summarize_anthropic_request(&body).unwrap();
        assert!(!lane.has_new_user_prompt_occurrence(&notice.user_message_digests));
    }

    #[test]
    fn tool_continuation_records_only_fresh_prompts_before_interrupted_end() {
        let adapter = ClaudeExchangeAdapter::new();
        let reference = |id: &str, text: &str| PromptOriginRef {
            client_message_id: id.into(),
            text_sha256: prompt_text_sha256(text),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        for count in [1, 2] {
            let mut state = AdapterLaneState::default();
            state.active_turn_id = Some("seen-turn-first".into());
            state.active_turn_client_message_id = Some("initial".into());
            state.active_turn_piece_seq = 2;
            state.main_awaiting_tool_result = true;
            state.pending_tool_call_ids.insert("t".into());
            state.record_observed_user_digests(&[prompt_text_sha256("first")]);
            state.consume_client_message_id("initial");
            let mut content = vec![json!({"type":"tool_result","tool_use_id":"t","content":"ok"})];
            let mut refs = vec![reference("initial", "first")];
            for i in 0..count {
                content.push(json!({"type":"text","text":"again"}));
                refs.push(reference(&format!("next-{i}"), "again"));
            }
            let exchange = RawProxyExchange {
                exchange_id: "continued".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                truncated: true,
                request_body: make_messages_req(
                    "You are Claude Code.",
                    json!([
                        {"role":"user","content":"first"},
                        {"role":"assistant","content":[{"type":"tool_use","id":"t","name":"Bash","input":{}}]},
                        {"role":"user","content":content}
                    ]),
                    json!([{"name":"Bash","input_schema":{}}]),
                    4096,
                    true,
                ),
                prompt_refs: refs,
                caller: claude_caller(),
                ..Default::default()
            };
            for label in ["clientMessageId", "client_message_id"] {
                for id in ["unknown", "consumed", "wrong-text"] {
                    let mut explicit = exchange.clone();
                    explicit.caller.labels.insert(label.into(), id.into());
                    explicit.prompt_refs.push(reference("consumed", "again"));
                    explicit.prompt_refs.push(reference("wrong-text", "different"));
                    let mut lane = state.clone();
                    lane.consume_client_message_id("consumed");
                    let result = adapter.translate_exchange(&explicit, &mut lane);
                    assert!(result.recorder_pieces.iter().all(|p| p.kind != AgentUpdateKind::UserInput));
                    assert!(result.matched_prompt.is_none());
                    assert!(!lane.is_client_message_consumed("next-0"));
                }
            }
            let mut unlinked = exchange.clone();
            unlinked.prompt_refs.truncate(1);
            let unlinked = adapter.translate_exchange(&unlinked, &mut state.clone());
            assert!(unlinked.recorder_pieces.iter().all(|p| p.kind != AgentUpdateKind::UserInput));

            let mut retry = state.clone();
            let mut failed = exchange.clone();
            failed.status = Some(500);
            adapter.translate_exchange(&failed, &mut retry);
            assert!(!retry.is_client_message_consumed("next-0"));

            let mut replay = state.clone();
            let out = adapter.translate_exchange(&exchange, &mut state);
            // Repeating an old prefix must not claim a later, equal prompt.
            replay.record_observed_user_digests(&[
                prompt_text_sha256("first"),
                prompt_text_sha256(&vec!["again"; count].join("\n")),
            ]);
            let repeated = adapter.translate_exchange(&exchange, &mut replay);
            assert!(repeated.recorder_pieces.iter().all(|p| p.kind != AgentUpdateKind::UserInput));

            assert_eq!(out.turn_id.as_deref(), Some("seen-turn-first"));
            let pieces = &out.recorder_pieces;
            assert_eq!(pieces[0].kind, AgentUpdateKind::ToolCall);
            assert_eq!(pieces.iter().filter(|p| p.kind == AgentUpdateKind::UserInput).count(), count);
            for i in 0..count {
                let piece = &pieces[i + 1];
                assert_eq!(piece.kind, AgentUpdateKind::UserInput);
                assert_eq!(piece.data["clientMessageId"], format!("next-{i}"));
                assert_eq!(piece.data["text"], "again");
                assert_eq!(piece.data["pieceSeq"], i + 4);
                assert!(state.is_client_message_consumed(&format!("next-{i}")));
            }
            let end = pieces.last().unwrap();
            assert_eq!(end.kind, AgentUpdateKind::TurnEnd);
            assert_eq!(end.data["clientMessageId"], "initial");
            assert_eq!(end.data["incomplete"], true);
        }
    }

    #[test]
    fn multi_exchange_tool_turn_stitches_under_single_turn_id_without_premature_turn_end() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        let prompt_text = "List the repository root and summarize.";
        let prompt_ref = PromptOriginRef {
            client_message_id: "cm_turn_1".into(),
            text_sha256: prompt_text_sha256(prompt_text),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };

        // Exchange 1: user prompt -> thinking + Bash tool_use (stop_reason: tool_use).
        let req1 = make_messages_req(
            "You are Claude Code.",
            json!([
                {
                    "role": "user",
                    "content": [
                        { "type": "text", "text": "<system-reminder>cwd=/repo</system-reminder>" },
                        { "type": "text", "text": prompt_text }
                    ]
                }
            ]),
            json!([
                { "name": "Bash", "input_schema": {} },
                { "name": "Edit", "input_schema": {} }
            ]),
            8192,
            true,
        );
        let sse1 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_a\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":500}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Need to run ls.\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_bash_1\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"ls\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":40}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        let ex1 = RawProxyExchange {
            exchange_id: "ex-1".into(),
            attempt: 1,
            step_number: Some(1),
            method: "POST".into(),
            path: "/v1/messages?beta=true".into(),
            status: Some(200),
            request_body: req1,
            response_chunks: sse1.as_bytes().chunks(23).map(|c| c.to_vec()).collect(),
            prompt_refs: vec![prompt_ref],
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_000_000,
            ..Default::default()
        };

        let out1 = adapter.translate_exchange(&ex1, &mut state);
        assert_eq!(out1.request_kind, RequestKind::Chat);
        assert_eq!(out1.classification_reason, "matched_nexus_prompt");
        assert!(out1.awaiting_tool_result);
        assert!(!out1.incomplete);
        let tid = out1.turn_id.clone().expect("turn id must be assigned");
        assert!(
            out1.recorder_pieces
                .iter()
                .all(|p| p.kind != AgentUpdateKind::TurnEnd),
            "tool_use exchange must not emit premature TurnEnd"
        );
        assert_eq!(out1.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(out1.recorder_pieces[0].data["pieceSeq"], 1);
        assert_eq!(out1.recorder_pieces[0].data["text"], prompt_text);
        assert_eq!(out1.recorder_pieces[0].data["clientMessageId"], "cm_turn_1");
        assert_eq!(out1.recorder_pieces[1].kind, AgentUpdateKind::Thinking);
        assert_eq!(out1.recorder_pieces[1].data["pieceSeq"], 2);
        assert_eq!(out1.recorder_pieces[2].kind, AgentUpdateKind::ToolCall);
        assert_eq!(out1.recorder_pieces[2].data["pieceSeq"], 3);
        assert_eq!(out1.recorder_pieces[2].data["role"], "shell");
        assert!(out1.events.iter().any(|e| matches!(
            &e.event,
            NormalizedEvent::ToolCall { id, tool, role, .. }
            if id == "toolu_bash_1" && tool == "Bash" && *role == Some(ToolRole::Shell)
        )));

        // Interleaved subagent/helper request while main lane awaits tool_result must NOT hijack
        // the active turn or emit primary recorder pieces.
        let helper_req = make_messages_req(
            "You are a helper subagent.",
            json!([{ "role": "user", "content": "Inspect git status separately." }]),
            json!([{ "name": "Read", "input_schema": {} }]),
            2048,
            true,
        );
        let helper_ex = RawProxyExchange {
            exchange_id: "ex-helper".into(),
            attempt: 1,
            step_number: Some(2),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: helper_req,
            response_chunks: vec![br#"{"type":"message","id":"msg_h","role":"assistant","model":"claude-haiku-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":2}}"#.to_vec()],
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_001_000,
            ..Default::default()
        };
        let helper_out = adapter.translate_exchange(&helper_ex, &mut state);
        assert_eq!(helper_out.request_kind, RequestKind::Helper);
        assert_eq!(helper_out.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(helper_out.recorder_pieces[0].data["turnOrigin"], "unknown");
        assert!(helper_out.recorder_pieces.iter().all(|p| p.data.get("turnId").is_none()));
        assert!(helper_out
            .events
            .iter()
            .any(|e| matches!(e.event, NormalizedEvent::Usage { .. })));

        // Exchange 2: tool_result continuation -> final assistant text (stop_reason: end_turn).
        let req2 = make_messages_req(
            "You are Claude Code.",
            json!([
                { "role": "user", "content": prompt_text },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_bash_1", "name": "Bash", "input": { "command": "ls" } }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_bash_1", "content": "Cargo.toml\nREADME.md" }] }
            ]),
            json!([
                { "name": "Bash", "input_schema": {} },
                { "name": "Edit", "input_schema": {} }
            ]),
            8192,
            true,
        );
        let sse2 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_b\",\"model\":\"claude-sonnet-4-6\",\"usage\":{\"input_tokens\":600}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Found \"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Cargo.toml and README.md.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":12}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n"
        );
        let ex2 = RawProxyExchange {
            exchange_id: "ex-2".into(),
            attempt: 1,
            step_number: Some(3),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: req2,
            response_chunks: vec![sse2.as_bytes().to_vec()],
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_002_000,
            ..Default::default()
        };

        let out2 = adapter.translate_exchange(&ex2, &mut state);
        assert_eq!(out2.request_kind, RequestKind::Chat);
        assert_eq!(out2.turn_id.as_deref(), Some(tid.as_str()));
        assert!(!out2.awaiting_tool_result);
        assert!(!out2.incomplete);
        let kinds: Vec<AgentUpdateKind> = out2.recorder_pieces.iter().map(|p| p.kind).collect();
        assert_eq!(
            kinds,
            vec![
                AgentUpdateKind::ToolCall,
                AgentUpdateKind::Text,
                AgentUpdateKind::TurnEnd
            ]
        );
        assert_eq!(out2.recorder_pieces[0].data["id"], "toolu_bash_1");
        assert_eq!(out2.recorder_pieces[0].data["pieceSeq"], 4);
        assert_eq!(out2.recorder_pieces[0].data["status"], "completed");
        assert_eq!(out2.recorder_pieces[0].data["result"], "Cargo.toml\nREADME.md");
        assert_eq!(out2.recorder_pieces[1].data["pieceSeq"], 5);
        assert_eq!(
            out2.recorder_pieces[1].data["text"],
            "Found Cargo.toml and README.md."
        );
        assert_eq!(out2.recorder_pieces[2].data["pieceSeq"], 6);
        assert_eq!(out2.recorder_pieces[2].data["pieceCount"], 6);
        assert_eq!(out2.recorder_pieces[2].data["stopReason"], "end_turn");
        assert!(state.active_turn_id.is_none());
        assert_eq!(state.completed_turn_count, 1);

        // Post-turn suggestion call (zero tools, forked post-turn) stays out of primary history.
        let suggest_req = make_messages_req(
            "You are Claude Code.",
            json!([
                { "role": "user", "content": prompt_text },
                { "role": "assistant", "content": "Found Cargo.toml and README.md." },
                { "role": "user", "content": "[SUGGESTION MODE: Suggest what the user might type next]" }
            ]),
            json!([]),
            128,
            false,
        );
        let suggest_ex = RawProxyExchange {
            exchange_id: "ex-suggest".into(),
            attempt: 1,
            step_number: Some(4),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: suggest_req,
            response_chunks: vec![br#"{"type":"message","id":"msg_s","role":"assistant","model":"claude-haiku-4-5","content":[{"type":"text","text":"Run tests"}],"stop_reason":"end_turn","usage":{"input_tokens":50,"output_tokens":3}}"#.to_vec()],
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_003_000,
            ..Default::default()
        };
        let suggest_out = adapter.translate_exchange(&suggest_ex, &mut state);
        assert_eq!(suggest_out.request_kind, RequestKind::Suggestion);
        assert_eq!(suggest_out.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(suggest_out.recorder_pieces[0].data["turnOrigin"], "unknown");
        assert!(suggest_out.recorder_pieces.iter().all(|p| p.data.get("turnId").is_none()));
    }

    #[test]
    fn quota_check_classified_as_check_unless_matched_by_prompt_ref() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        // Sanitized real Claude Code startup quota-check shape: billing header,
        // zero tools, max_tokens: 1, single user message "quota".
        let probe_req = serde_json::to_vec(&json!({
            "model": "claude-haiku-4-5",
            "system": [
                { "type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.358.272; cc_entrypoint=cli;" }
            ],
            "max_tokens": 1,
            "stream": false,
            "tools": [],
            "messages": [{ "role": "user", "content": "quota" }]
        }))
        .unwrap();
        let probe_ex = RawProxyExchange {
            exchange_id: "ex-probe".into(),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: probe_req.clone(),
            response_chunks: vec![br#"{"type":"message","id":"msg_p","role":"assistant","model":"claude-haiku-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}"#.to_vec()],
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_004_000,
            ..Default::default()
        };
        let out_probe = adapter.translate_exchange(&probe_ex, &mut state);
        assert_eq!(out_probe.request_kind, RequestKind::Check);
        // No turn attached, no foreground user/message events, and no active turn started.
        assert!(out_probe.turn_id.is_none());
        assert!(state.active_turn_id.is_none());
        assert!(state.root_first_user_sha256.is_none());
        assert_eq!(state.completed_turn_count, 0);
        assert!(out_probe.events.iter().all(|e| e.turn_id.is_none()));
        assert!(!out_probe.events.iter().any(|e| matches!(
            &e.event, NormalizedEvent::Message { role, .. } if role == "user"
        )));
        // Complete recording is retained with harness:check origin and no turnId.
        assert_eq!(out_probe.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(out_probe.recorder_pieces[0].data["turnOrigin"], "harness:check");
        assert!(out_probe.recorder_pieces.iter().all(|p| p.data.get("turnId").is_none()));
        assert!(out_probe.recorder_pieces.iter().any(|p| p.kind == AgentUpdateKind::Text));

        // Same tiny body, but delivered by Nexus with a matching prompt ref -> primary Chat!
        let real_ex = RawProxyExchange {
            exchange_id: "ex-real-quota".into(),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: probe_req,
            response_chunks: vec![br#"{"type":"message","id":"msg_q","role":"assistant","model":"claude-haiku-4-5","content":[{"type":"text","text":"Your quota is 80%."}],"stop_reason":"end_turn"}"#.to_vec()],
            prompt_refs: vec![PromptOriginRef {
                client_message_id: "cm_quota".into(),
                text_sha256: prompt_text_sha256("quota"),
                turn_origin: Some("operator".into()),
                is_meta: false,
                wakeup_source: None,
            }],
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_005_000,
            ..Default::default()
        };
        let out_real = adapter.translate_exchange(&real_ex, &mut state);
        assert_eq!(out_real.request_kind, RequestKind::Chat);
        assert!(!out_real.events.is_empty());
        assert_eq!(out_real.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(out_real.recorder_pieces[0].data["clientMessageId"], "cm_quota");
    }

    #[test]
    fn truncated_or_http_error_exchange_marks_turn_end_incomplete_and_emits_proxy_error() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        let req = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": "Explain the architecture." }]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let ex = RawProxyExchange {
            exchange_id: "ex-429".into(),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(429),
            response_headers: vec![("retry-after".into(), "30".into())],
            request_body: req,
            response_chunks: Vec::new(),
            caller: claude_caller(),
            occurred_at_ms: 1_798_600_006_000,
            ..Default::default()
        };
        let out = adapter.translate_exchange(&ex, &mut state);
        assert_eq!(out.request_kind, RequestKind::Chat);
        assert!(out.incomplete);
        assert!(out.recorder_pieces.iter().any(|p| {
            p.kind == AgentUpdateKind::DeliveryStatus
                && p.data["kind"] == "proxy_error"
                && p.data["errorKind"] == "rate_limit"
                && p.data["retryAfterMs"] == 30_000
        }));
        assert!(out.recorder_pieces.iter().any(|p| {
            p.kind == AgentUpdateKind::TurnEnd && p.data["incomplete"] == true
        }));
    }

    #[test]
    fn new_turn_after_unclosed_tool_use_resets_piece_seq() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let req1 = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": "Run a tool." }]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let resp1 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_a\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_a\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"cmd\\\":\\\"ls\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-a".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req1,
                response_chunks: vec![resp1.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![PromptOriginRef {
                    text_sha256: prompt_text_sha256("Run a tool."),
                    client_message_id: "cm_1".into(),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                occurred_at_ms: 1_798_600_007_000,
                ..Default::default()
            },
            &mut state,
        );
        assert!(state.main_awaiting_tool_result);
        assert_eq!(out1.recorder_pieces.last().unwrap().data["pieceSeq"], 2);

        // New user prompt arrives before any tool_result -> must start fresh at pieceSeq 1.
        let req2 = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": "Never mind, say hi." }]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let resp2 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_b\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi!\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-b".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req2,
                response_chunks: vec![resp2.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![PromptOriginRef {
                    text_sha256: prompt_text_sha256("Never mind, say hi."),
                    client_message_id: "cm_2".into(),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                occurred_at_ms: 1_798_600_008_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out2.recorder_pieces.len(), 3);
        assert_eq!(out2.recorder_pieces[0].data["pieceSeq"], 1);
        assert_eq!(out2.recorder_pieces[1].data["pieceSeq"], 2);
        assert_eq!(out2.recorder_pieces[2].data["pieceSeq"], 3);
        assert_eq!(out2.recorder_pieces[2].data["pieceCount"], 3);
        assert!(!state.main_awaiting_tool_result);
    }

    #[test]
    fn repeated_prompt_refs_still_continue_exact_pending_tool_and_reject_unrelated_id() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let shared_ref = PromptOriginRef {
            text_sha256: prompt_text_sha256("Run a tool."),
            client_message_id: "cm_repeat".into(),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        let req1 = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": "Run a tool." }]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let resp1 = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_r1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_expected\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"cmd\\\":\\\"pwd\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-r1".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req1,
                response_chunks: vec![resp1.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![shared_ref.clone()],
                occurred_at_ms: 1_798_600_009_000,
                ..Default::default()
            },
            &mut state,
        );
        let turn1 = out1.recorder_pieces[0].data["turnId"].as_str().unwrap().to_string();
        assert_eq!(turn1, "seen-turn-ex-r1");

        // Unrelated tool_result ID while toolu_expected is pending must NOT stitch onto turn1.
        let req_unrelated = make_messages_req(
            "You are Claude Code.",
            json!([
                { "role": "user", "content": "Run a tool." },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_other", "name": "Bash", "input": {} }] },
                { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_other", "content": "oops" }] }
            ]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let resp_done = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_r2\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Done.\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        // Run ex-r1 -> ex-unrel -> ex-r2 on the SAME state without cloning:
        // unrelated tool-only result while toolu_expected is pending must be ignored
        // with zero state mutation so ex-r2 still attaches cleanly to turn1.
        let out_unrelated = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-unrel".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req_unrelated,
                response_chunks: vec![resp_done.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![shared_ref.clone()],
                occurred_at_ms: 1_798_600_009_500,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_unrelated.request_kind, RequestKind::Unknown);
        assert_eq!(
            out_unrelated.classification_reason,
            "unrelated_tool_result_while_pending"
        );
        assert!(out_unrelated.events.is_empty());
        assert!(out_unrelated.recorder_pieces.is_empty());
        assert_eq!(state.active_turn_id.as_deref(), Some(turn1.as_str()));
        assert!(state.pending_tool_call_ids.contains("toolu_expected"));

        // Repeating ex1.prompt_refs (and duplicating toolu_expected in trailing results)
        // on exact pending tool_use continuation MUST keep turn1, emit exactly ONE
        // ToolCall result (no duplicate UserInput or duplicate ToolCall), and finish cleanly.
        let req2 = make_messages_req(
            "You are Claude Code.",
            json!([
                { "role": "user", "content": "Run a tool." },
                { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_expected", "name": "Bash", "input": {} }] },
                {
                    "role": "user",
                    "content": [
                        { "type": "tool_result", "tool_use_id": "toolu_expected", "content": "/repo" },
                        { "type": "tool_result", "tool_use_id": "toolu_expected", "content": "/repo" }
                    ]
                }
            ]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-r2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req2,
                response_chunks: vec![resp_done.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![shared_ref],
                occurred_at_ms: 1_798_600_010_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out2.recorder_pieces[0].kind, AgentUpdateKind::ToolCall);
        assert_eq!(out2.recorder_pieces[0].data["turnId"], turn1);
        assert_eq!(out2.recorder_pieces[0].data["id"], "toolu_expected");
        assert_eq!(
            out2.recorder_pieces
                .iter()
                .filter(|p| p.kind == AgentUpdateKind::ToolCall)
                .count(),
            1
        );
        assert!(!out2
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::UserInput));
    }

    #[test]
    fn compressed_gzip_exchange_decodes_cleanly_into_adapter() {
        use nexus_harness_core::wire::{
            content_encoding_from_headers, decompress_body, DEFAULT_MAX_DECOMPRESSED_BYTES,
        };
        let b64 = "H4sIAAAAAAAAA4WRO27DMBBEe55CmFoKUhgpWKdzkSMQtHYhGJGXgrgy/IHubtCfWIRlpSLIGe6bwfKeRW2x4xh9wy6q79WQV2+LM/TYMSwyEeXjDnvGlpIeG9eckhCIW1jUrR+IqxhEWKtV9YVxNIZvqDqIsqjbtKH+nQfOWFBiK8QH2M8y11OM+z/lQzJeD4v3UOJW/TL0asmgt5cc9me7I7+5DsRU/Kw/liqH7r/GoZuwn4Mem5gtkImYBE7jXM8+BoEFCzkdepkGfG74NdpUw2jMBdaakxUyAgAA";
        let mut gz = Vec::new();
        let (mut buf, mut bits): (u32, u8) = (0, 0);
        for b in b64.bytes() {
            let v = match b {
                b'A'..=b'Z' => b - b'A',
                b'a'..=b'z' => b - b'a' + 26,
                b'0'..=b'9' => b - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                b'=' => continue,
                _ => panic!("bad b64"),
            };
            buf = (buf << 6) | u32::from(v);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                gz.push(((buf >> bits) & 0xff) as u8);
            }
        }
        let headers = vec![("Content-Encoding".to_string(), "gzip".to_string())];
        let decoded = decompress_body(
            &gz,
            content_encoding_from_headers(&headers),
            DEFAULT_MAX_DECOMPRESSED_BYTES,
        )
        .expect("gzip fixture must decode");

        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let out = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-gz".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: make_messages_req(
                    "You are Claude Code.",
                    json!([{ "role": "user", "content": "Say ok" }]),
                    json!([]),
                    64,
                    true,
                ),
                response_headers: headers,
                response_chunks: vec![decoded],
                caller: claude_caller(),
                occurred_at_ms: 1_798_600_012_000,
                ..Default::default()
            },
            &mut state,
        );
        assert!(!out.incomplete);
        assert!(out
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::Text && p.data["text"] == "Decoded OK."));
        assert!(out.recorder_pieces.iter().any(|p| {
            p.kind == AgentUpdateKind::TurnEnd
                && p.data["pieceSeq"] == p.data["pieceCount"]
        }));
    }

    #[test]
    fn malformed_sse_data_followed_by_end_turn_marks_incomplete() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let req = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": "Hi" }]),
            json!([]),
            128,
            true,
        );
        let resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_bad\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {broken json\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let out = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-bad-sse".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req,
                response_chunks: vec![resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_600_011_000,
                ..Default::default()
            },
            &mut state,
        );
        assert!(out.incomplete);
        assert!(out.recorder_pieces.iter().any(|p| {
            p.kind == AgentUpdateKind::TurnEnd && p.data["incomplete"] == true
        }));
    }

    #[test]
    fn cold_start_uncorrelated_title_call_stays_auxiliary_before_first_main_turn() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        // Real Claude Code 2.1.358 auxiliary title call arriving FIRST on a cold lane
        // (sanitized bytes: zero tools, single user message, output_config json_schema with
        // only required string `title`, no title wording in system).
        let title_req = serde_json::to_vec(&json!({
            "model": "claude-haiku-5-5",
            "system": [
                { "type": "text", "text": "x-anthropic-billing-header: cc_version=2.1.358.272; cc_entrypoint=cli;" },
                { "type": "text", "text": "You are Claude Code." }
            ],
            "max_tokens": 128000,
            "stream": true,
            "tools": [],
            "output_config": {
                "effort": "medium",
                "format": {
                    "type": "json_schema",
                    "schema": {
                        "type": "object",
                        "properties": { "title": { "type": "string" } },
                        "required": ["title"],
                        "additionalProperties": false
                    }
                }
            },
            "messages": [
                {
                    "role": "user",
                    "content": [{
                        "type": "text",
                        "text": "<tools-used-before-summary>unreadable-tools-used-before-summary</tools-used-before-summary>\n<session>\nRun ONE and TWO using Bash.\n</session>\n\nWrite the title in the predominant language of the session."
                    }]
                }
            ]
        }))
        .unwrap();
        let title_resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_title\",\"model\":\"claude-haiku-5-5\",\"usage\":{\"input_tokens\":420}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"{\\\"title\\\": \\\"Bash echo proxy test\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":12}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let title_out = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "3f99be1b77aceb17057c281ee629727c".into(),
                attempt: 1,
                step_number: Some(1_000_000_003),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: title_req,
                response_chunks: vec![title_resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_634_353_583,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(title_out.request_kind, RequestKind::Helper);
        assert_eq!(title_out.classification_reason, "title_schema_no_tools");
        assert!(title_out.turn_id.is_none());
        assert_eq!(title_out.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(title_out.recorder_pieces[0].data["turnOrigin"], "harness:title");
        assert!(title_out.recorder_pieces.iter().all(|p| p.data.get("turnId").is_none()));
        assert!(
            title_out
                .events
                .iter()
                .all(|e| e.turn_id.is_none()),
            "auxiliary events must not attach to a primary turn id"
        );
        assert!(
            title_out
                .events
                .iter()
                .any(|e| matches!(e.event, NormalizedEvent::Usage { .. })),
            "auxiliary call usage must be retained"
        );
        assert!(state.root_first_user_sha256.is_none());
        assert!(state.main_system_head_sha256.is_none());
        assert!(!state.main_has_tools);
        assert_eq!(state.completed_turn_count, 0);

        // Real main turn arriving next still records cleanly as turn 1.
        let main_prompt = "Run echo ONE and echo TWO, then reply REAL_PROXY_OK.";
        let main_req = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": main_prompt }]),
            json!([
                { "name": "Bash", "input_schema": {} },
                { "name": "Edit", "input_schema": {} }
            ]),
            8192,
            true,
        );
        let main_resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_main\",\"model\":\"claude-haiku-5-5\",\"usage\":{\"input_tokens\":22000}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"REAL_PROXY_OK\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":8}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let main_out = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ac1737d08084f11f3f0ff2c3b27e336f".into(),
                attempt: 1,
                step_number: Some(1_000_000_004),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: main_req,
                response_chunks: vec![main_resp.as_bytes().to_vec()],
                prompt_refs: vec![PromptOriginRef {
                    client_message_id: "cm_real_1".into(),
                    text_sha256: prompt_text_sha256(main_prompt),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                caller: claude_caller(),
                occurred_at_ms: 1_798_634_353_900,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(main_out.request_kind, RequestKind::Chat);
        assert_eq!(main_out.classification_reason, "matched_nexus_prompt");
        assert_eq!(main_out.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(main_out.recorder_pieces[1].kind, AgentUpdateKind::Text);
        assert_eq!(main_out.recorder_pieces[2].kind, AgentUpdateKind::TurnEnd);
        assert_eq!(state.completed_turn_count, 1);
    }

    #[test]
    fn exact_pending_tool_result_continues_turn_even_with_empty_tools() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        let prompt_text = "Inspect the directory.";
        let ex1 = RawProxyExchange {
            exchange_id: "ex-t1".into(),
            attempt: 1,
            step_number: Some(1),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: make_messages_req(
                "You are Claude Code.",
                json!([{ "role": "user", "content": prompt_text }]),
                json!([
                    { "name": "Bash", "input_schema": {} },
                    { "name": "Edit", "input_schema": {} }
                ]),
                8192,
                true,
            ),
            response_chunks: vec![concat!(
                "event: message_start\n",
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_t1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
                "event: content_block_start\n",
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_bash_1\",\"name\":\"Bash\",\"input\":{}}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"ls\\\"}\"}}\n\n",
                "event: content_block_stop\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "event: message_delta\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
                "event: message_stop\n",
                "data: {\"type\":\"message_stop\"}\n\n",
            )
            .as_bytes()
            .to_vec()],
            prompt_refs: vec![PromptOriginRef {
                client_message_id: "cm_t1".into(),
                text_sha256: prompt_text_sha256(prompt_text),
                turn_origin: Some("operator".into()),
                is_meta: false,
                wakeup_source: None,
            }],
            caller: claude_caller(),
            occurred_at_ms: 1_798_640_000_000,
            ..Default::default()
        };
        let out1 = adapter.translate_exchange(&ex1, &mut state);
        let tid = out1.turn_id.expect("turn id assigned");
        assert!(out1.awaiting_tool_result);
        assert!(state.pending_tool_call_ids.contains("toolu_bash_1"));

        // Exact pending tool_result with tools: [] and no prompt_refs must still continue
        // the original turn instead of being dropped by dropped_tools_vs_main_lane.
        let ex2 = RawProxyExchange {
            exchange_id: "ex-t2".into(),
            attempt: 1,
            step_number: Some(2),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: make_messages_req(
                "You are Claude Code.",
                json!([
                    { "role": "user", "content": prompt_text },
                    { "role": "assistant", "content": [{ "type": "tool_use", "id": "toolu_bash_1", "name": "Bash", "input": { "command": "ls" } }] },
                    { "role": "user", "content": [{ "type": "tool_result", "tool_use_id": "toolu_bash_1", "content": "Cargo.toml" }] }
                ]),
                json!([]),
                8192,
                true,
            ),
            response_chunks: vec![concat!(
                "event: message_start\n",
                "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_t2\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
                "event: content_block_delta\n",
                "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Done.\"}}\n\n",
                "event: message_delta\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
                "event: message_stop\n",
                "data: {\"type\":\"message_stop\"}\n\n",
            )
            .as_bytes()
            .to_vec()],
            caller: claude_caller(),
            occurred_at_ms: 1_798_640_001_000,
            ..Default::default()
        };
        let out2 = adapter.translate_exchange(&ex2, &mut state);
        assert_eq!(out2.request_kind, RequestKind::Chat);
        assert_eq!(out2.classification_reason, "matched_pending_tool_result");
        assert_eq!(out2.turn_id.as_deref(), Some(tid.as_str()));
        assert!(!out2.awaiting_tool_result);
        assert!(out2
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd && p.data["turnId"] == tid));
        assert!(state.active_turn_id.is_none());
        assert!(state.pending_tool_call_ids.is_empty());
        assert_eq!(state.completed_turn_count, 1);
    }

    #[test]
    fn toolless_agent_turn_stays_chat_both_unlinked_and_when_prompt_ref_arrives() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        let prompt_text = "Summarize this paragraph in one sentence.";
        let req = make_messages_req(
            "You are a writing assistant with no tools.",
            json!([{ "role": "user", "content": prompt_text }]),
            json!([]),
            512,
            true,
        );
        let resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_tl1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"One sentence.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        // Unlinked (no prompt_refs ever arrives) -> kept as an unlinked Chat turn, not dropped.
        let unlinked = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-tl-unlinked".into(),
                attempt: 1,
                step_number: Some(1),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req.clone(),
                response_chunks: vec![resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_641_000_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(unlinked.request_kind, RequestKind::Chat);
        assert_eq!(unlinked.classification_reason, "main_generation_turn");
        assert_eq!(unlinked.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(unlinked.recorder_pieces[0].data["turnOrigin"], "unknown");
        assert_eq!(unlinked.recorder_pieces[0].data["text"], prompt_text);
        assert!(unlinked.recorder_pieces[0].data.get("clientMessageId").is_none());
        assert!(unlinked
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd));

        // Exercise the linked case on a fresh lane. Reusing the committed
        // history above would be a replay, which must never claim a pending ID.
        let linked = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-tl-linked".into(),
                attempt: 1,
                step_number: Some(2),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req,
                response_chunks: vec![resp.as_bytes().to_vec()],
                prompt_refs: vec![PromptOriginRef {
                    client_message_id: "cm_tl_1".into(),
                    text_sha256: prompt_text_sha256(prompt_text),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                caller: claude_caller(),
                occurred_at_ms: 1_798_641_001_000,
                ..Default::default()
            },
            &mut AdapterLaneState::default(),
        );
        assert_eq!(linked.request_kind, RequestKind::Chat);
        assert_eq!(linked.classification_reason, "matched_nexus_prompt");
        assert_eq!(linked.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(linked.recorder_pieces[0].data["clientMessageId"], "cm_tl_1");
    }

    #[test]
    fn equal_text_prompts_certify_a_then_b_and_failed_upstream_send_does_not_consume_ref() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let same_hash = prompt_text_sha256("continue");
        let ref_a = PromptOriginRef {
            client_message_id: "cm_equal_a".into(),
            text_sha256: same_hash.clone(),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        let ref_b = PromptOriginRef {
            client_message_id: "cm_equal_b".into(),
            text_sha256: same_hash,
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        let req = make_messages_req(
            "You are Claude Code.",
            json!([{ "role": "user", "content": "continue" }]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let ok_resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_eq\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        // 1. Failed upstream HTTP 500 for prompt A must NOT consume cm_equal_a.
        let out_err = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-eq-err".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(500),
                request_body: req.clone(),
                response_chunks: vec![b"{\"error\":{\"type\":\"api_error\"}}".to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![ref_a.clone()],
                occurred_at_ms: 1_798_600_020_000,
                ..Default::default()
            },
            &mut state,
        );
        assert!(out_err.incomplete);
        assert!(!state.is_client_message_consumed("cm_equal_a"));

        // 2. Successful retry for prompt A consumes and certifies cm_equal_a.
        let out_a = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-eq-a".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req.clone(),
                response_chunks: vec![ok_resp.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![ref_a.clone()],
                occurred_at_ms: 1_798_600_021_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_a.recorder_pieces[0].data["clientMessageId"], "cm_equal_a");
        assert_eq!(
            out_a.recorder_pieces.last().unwrap().data["clientMessageId"],
            "cm_equal_a"
        );
        assert!(state.is_client_message_consumed("cm_equal_a"));

        // 3. Historical replay of the exact same single-user request while B is pending MUST NOT
        //    match or consume B (only newly introduced user prompt occurrences count).
        let out_hist = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-eq-hist".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req.clone(),
                response_chunks: vec![ok_resp.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![ref_a.clone(), ref_b.clone()],
                occurred_at_ms: 1_798_600_021_500,
                ..Default::default()
            },
            &mut state,
        );
        assert!(out_hist.matched_prompt.is_none());
        assert!(!state.is_client_message_consumed("cm_equal_b"));

        // 4. Explicit consumed A or explicit missing ID while B is pending MUST NOT fall through
        //    to same-text B even on a newly appended user message.
        let req2 = make_messages_req(
            "You are Claude Code.",
            json!([
                { "role": "user", "content": "continue" },
                { "role": "assistant", "content": "ok" },
                { "role": "user", "content": "continue" }
            ]),
            json!([{ "name": "Bash", "input_schema": {} }]),
            4096,
            true,
        );
        let mut caller_explicit_a = claude_caller();
        caller_explicit_a
            .labels
            .insert("clientMessageId".into(), "cm_equal_a".into());
        let mut probe_state_a = state.clone();
        let out_exp_a = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-eq-exp-a".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req2.clone(),
                response_chunks: vec![ok_resp.as_bytes().to_vec()],
                caller: caller_explicit_a,
                prompt_refs: vec![ref_a.clone(), ref_b.clone()],
                occurred_at_ms: 1_798_600_021_700,
                ..Default::default()
            },
            &mut probe_state_a,
        );
        assert!(out_exp_a.matched_prompt.is_none());
        assert!(!probe_state_a.is_client_message_consumed("cm_equal_b"));

        let mut caller_explicit_missing = claude_caller();
        caller_explicit_missing
            .labels
            .insert("clientMessageId".into(), "cm_missing".into());
        let mut probe_state_missing = state.clone();
        let out_exp_missing = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-eq-exp-missing".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req2.clone(),
                response_chunks: vec![ok_resp.as_bytes().to_vec()],
                caller: caller_explicit_missing,
                prompt_refs: vec![ref_a.clone(), ref_b.clone()],
                occurred_at_ms: 1_798_600_021_800,
                ..Default::default()
            },
            &mut probe_state_missing,
        );
        assert!(out_exp_missing.matched_prompt.is_none());
        assert!(!probe_state_missing.is_client_message_consumed("cm_equal_b"));

        // 5. Subsequent newly introduced equal-text prompt B (with oldest-first refs [A, B]) must
        //    certify cm_equal_b.
        let out_b = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-eq-b".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req2,
                response_chunks: vec![ok_resp.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![ref_a, ref_b],
                occurred_at_ms: 1_798_600_022_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_b.recorder_pieces[0].data["clientMessageId"], "cm_equal_b");
        assert_eq!(
            out_b.recorder_pieces.last().unwrap().data["clientMessageId"],
            "cm_equal_b"
        );
        assert!(state.is_client_message_consumed("cm_equal_b"));
    }

    #[test]
    fn quoted_or_historical_title_tag_stays_chat_turn() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_q1\",\"model\":\"claude-sonnet-4-6\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Explained.\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        // Quoted tag inside a real user message -> Chat turn, never dropped.
        let quoted_req = make_messages_req(
            "You are Claude Code.",
            json!([{
                "role": "user",
                "content": "Explain <tools-used-before-summary>unreadable-tools-used-before-summary</tools-used-before-summary>"
            }]),
            json!([]),
            512,
            true,
        );
        let quoted = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-quoted-tag".into(),
                attempt: 1,
                step_number: Some(1),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: quoted_req,
                response_chunks: vec![resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_642_000_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(quoted.request_kind, RequestKind::Chat);
        assert!(quoted
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd));

        // Standalone envelope in an older message followed by a real turn -> Chat turn.
        let history_req = make_messages_req(
            "You are Claude Code.",
            json!([
                {
                    "role": "user",
                    "content": "<tools-used-before-summary>unreadable-tools-used-before-summary</tools-used-before-summary>"
                },
                { "role": "assistant", "content": "Noted." },
                { "role": "user", "content": "Continue" }
            ]),
            json!([]),
            512,
            true,
        );
        let mut hist_state = AdapterLaneState::default();
        let history = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-history-tag".into(),
                attempt: 1,
                step_number: Some(2),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: history_req,
                response_chunks: vec![resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_642_001_000,
                ..Default::default()
            },
            &mut hist_state,
        );
        assert_eq!(history.request_kind, RequestKind::Chat);
        assert_eq!(history.recorder_pieces[0].kind, AgentUpdateKind::UserInput);
        assert_eq!(history.recorder_pieces[0].data["text"], "Continue");
        assert!(history
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd));
    }

    #[test]
    fn linked_title_schema_chat_and_multi_field_schema_stay_chat_turn() {
        let adapter = ClaudeExchangeAdapter::new();
        let resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_t1\",\"model\":\"claude-haiku-5-5\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"{\\\"title\\\":\\\"User asked\\\"}\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        let user_prompt = "Return a JSON object with a title for this note.";
        let title_schema_req = serde_json::to_vec(&json!({
            "model": "claude-haiku-5-5",
            "system": "You are Claude Code.",
            "max_tokens": 1024,
            "stream": true,
            "tools": [],
            "output_config": {
                "format": {
                    "type": "json_schema",
                    "schema": {
                        "type": "object",
                        "properties": { "title": { "type": "string" } },
                        "required": ["title"],
                        "additionalProperties": false
                    }
                }
            },
            "messages": [{ "role": "user", "content": user_prompt }]
        }))
        .unwrap();

        // Linked prompt carrying the same title-only json_schema MUST stay a Chat turn.
        let mut linked_state = AdapterLaneState::default();
        let mut title_request = RawProxyExchange {
            exchange_id: "ex-linked-title-schema".into(),
            attempt: 1,
            step_number: Some(1),
            method: "POST".into(),
            path: "/v1/messages".into(),
            status: Some(200),
            request_body: title_schema_req,
            response_chunks: vec![resp.as_bytes().to_vec()],
            caller: claude_caller(),
            prompt_refs: vec![PromptOriginRef {
                client_message_id: "cm_title_user".into(),
                text_sha256: nexus_harness_core::wire::prompt_text_sha256(user_prompt),
                turn_origin: Some("operator".into()),
                is_meta: false,
                wakeup_source: None,
            }],
            occurred_at_ms: 1_798_649_200_000,
            ..Default::default()
        };
        let unlinked = adapter.translate_exchange(&title_request, &mut linked_state);
        assert_eq!(unlinked.request_kind, RequestKind::Helper);
        assert!(unlinked.matched_prompt.is_none());
        assert_eq!(unlinked.recorder_pieces[0].data["turnOrigin"], "harness:title");
        assert!(!linked_state.is_client_message_consumed("cm_title_user"));
        title_request.caller.labels.insert("clientMessageId".into(), "cm_title_user".into());
        let linked = adapter.translate_exchange(&title_request, &mut linked_state);
        assert_eq!(linked.request_kind, RequestKind::Chat);
        assert_eq!(linked.recorder_pieces[0].data["clientMessageId"], "cm_title_user");

        // Unlinked schema with more than just `title` MUST stay a Chat turn.
        let multi_field_req = serde_json::to_vec(&json!({
            "model": "claude-haiku-5-5",
            "system": "You are Claude Code.",
            "max_tokens": 1024,
            "stream": true,
            "tools": [],
            "output_config": {
                "format": {
                    "type": "json_schema",
                    "schema": {
                        "type": "object",
                        "properties": {
                            "title": { "type": "string" },
                            "summary": { "type": "string" }
                        },
                        "required": ["title"],
                        "additionalProperties": false
                    }
                }
            },
            "messages": [{ "role": "user", "content": user_prompt }]
        }))
        .unwrap();
        let mut multi_state = AdapterLaneState::default();
        let multi = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-multi-field-schema".into(),
                attempt: 1,
                step_number: Some(1),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: multi_field_req,
                response_chunks: vec![resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_649_201_000,
                ..Default::default()
            },
            &mut multi_state,
        );
        assert_eq!(multi.request_kind, RequestKind::Chat);
    }

    #[test]
    fn positive_main_metadata_and_omitted_tools_with_title_schema_stay_chat_turn() {
        let adapter = ClaudeExchangeAdapter::new();
        let resp = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_m1\",\"model\":\"claude-haiku-5-5\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"{\\\"title\\\":\\\"Real turn\\\"}\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        let schema_block = json!({
            "format": {
                "type": "json_schema",
                "schema": {
                    "type": "object",
                    "properties": { "title": { "type": "string" } },
                    "required": ["title"],
                    "additionalProperties": false
                }
            }
        });

        for query_source in ["main", "repl_main_thread"] {
            let main_meta_req = serde_json::to_vec(&json!({
                "model": "claude-haiku-5-5",
                "system": "You are Claude Code.",
                "max_tokens": 1024,
                "stream": true,
                "tools": [],
                "metadata": { "querySource": query_source },
                "output_config": schema_block,
                "messages": [{ "role": "user", "content": "Return a JSON title." }]
            }))
            .unwrap();
            let mut state = AdapterLaneState::default();
            let out = adapter.translate_exchange(
                &RawProxyExchange {
                    exchange_id: format!("ex-main-{query_source}"),
                    attempt: 1,
                    step_number: Some(1),
                    method: "POST".into(),
                    path: "/v1/messages".into(),
                    status: Some(200),
                    request_body: main_meta_req,
                    response_chunks: vec![resp.as_bytes().to_vec()],
                    caller: claude_caller(),
                    occurred_at_ms: 1_798_649_202_000,
                    ..Default::default()
                },
                &mut state,
            );
            assert_eq!(out.request_kind, RequestKind::Chat);
            assert!(out
                .recorder_pieces
                .iter()
                .any(|p| p.kind == AgentUpdateKind::TurnEnd));
        }

        // Omitted `tools` key (as distinct from explicit `"tools": []`) stays Chat.
        let omitted_tools_req = serde_json::to_vec(&json!({
            "model": "claude-haiku-5-5",
            "system": "You are Claude Code.",
            "max_tokens": 1024,
            "stream": true,
            "output_config": schema_block,
            "messages": [{ "role": "user", "content": "Return a JSON title." }]
        }))
        .unwrap();
        let mut omitted_state = AdapterLaneState::default();
        let omitted = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-omitted-tools".into(),
                attempt: 1,
                step_number: Some(1),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: omitted_tools_req,
                response_chunks: vec![resp.as_bytes().to_vec()],
                caller: claude_caller(),
                occurred_at_ms: 1_798_649_203_000,
                ..Default::default()
            },
            &mut omitted_state,
        );
        assert_eq!(omitted.request_kind, RequestKind::Chat);
    }

    #[test]
    fn trailing_system_messages_after_tool_results_continue_active_turn() {
        let adapter = ClaudeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let prompt = "Run echo ONE and echo TWO using Bash, then reply with exactly STAGE_PROOF_ONE_OK.";
        let prompt_ref = PromptOriginRef {
            client_message_id: "bus:m_stage_one".into(),
            text_sha256: nexus_harness_core::wire::prompt_text_sha256(prompt),
            turn_origin: Some("human".into()),
            is_meta: false,
            wakeup_source: None,
        };

        let tool_call_request = serde_json::to_vec(&json!({
            "model": "claude-haiku-5-5",
            "system": [{ "type": "text", "text": "You are Claude Code." }],
            "max_tokens": 128000,
            "stream": true,
            "tools": [{ "name": "Bash" }, { "name": "Read" }],
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": prompt }] },
                { "role": "system", "content": [{ "type": "text", "text": "# Environment" }] }
            ]
        }))
        .unwrap();
        let tool_call_response = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s1\",\"model\":\"claude-haiku-5-5\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_one\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"echo ONE\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_two\",\"name\":\"Bash\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"command\\\":\\\"echo TWO\\\"}\"}}\n\n",
            "event: content_block_stop\n",
            "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        let out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-step-1".into(),
                attempt: 1,
                step_number: Some(1_000_000_005),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: tool_call_request,
                response_chunks: vec![tool_call_response.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![prompt_ref.clone()],
                occurred_at_ms: 1_798_649_223_000,
                ..Default::default()
            },
            &mut state,
        );
        let turn_id = out1.turn_id.clone().expect("step 1 must mint turn id");
        assert!(state.pending_tool_call_ids.contains("toolu_one"));
        assert!(state.pending_tool_call_ids.contains("toolu_two"));

        // Sanitized real Claude Code 2.1.358 Step 2 shape: trailing `role: "system"`
        // (`<total_tokens>`) plus a second trailing `role: "system"` message after `tool_result`.
        let tool_result_request = serde_json::to_vec(&json!({
            "model": "claude-haiku-5-5",
            "system": [{ "type": "text", "text": "You are Claude Code." }],
            "max_tokens": 128000,
            "stream": true,
            "tools": [{ "name": "Bash" }, { "name": "Read" }],
            "messages": [
                { "role": "user", "content": [{ "type": "text", "text": prompt }] },
                { "role": "system", "content": [{ "type": "text", "text": "# Environment" }] },
                { "role": "assistant", "content": [
                    { "type": "tool_use", "id": "toolu_one", "name": "Bash", "input": { "command": "echo ONE" } },
                    { "type": "tool_use", "id": "toolu_two", "name": "Bash", "input": { "command": "echo TWO" } }
                ]},
                { "role": "user", "content": [
                    { "type": "tool_result", "tool_use_id": "toolu_one", "content": "ONE", "is_error": false },
                    { "type": "tool_result", "tool_use_id": "toolu_two", "content": "TWO", "is_error": false }
                ]},
                { "role": "system", "content": [{ "type": "text", "text": "<total_tokens>14965979 tokens left</total_tokens>" }] },
                { "role": "system", "content": [{ "type": "text", "text": "<runtime_note>ok</runtime_note>" }] }
            ]
        }))
        .unwrap();
        let final_answer_response = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_s2\",\"model\":\"claude-haiku-5-5\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"STAGE_PROOF_ONE_OK\"}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );

        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "ex-step-2".into(),
                attempt: 1,
                step_number: Some(1_000_000_006),
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: tool_result_request,
                response_chunks: vec![final_answer_response.as_bytes().to_vec()],
                caller: claude_caller(),
                prompt_refs: vec![prompt_ref],
                occurred_at_ms: 1_798_649_224_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out2.request_kind, RequestKind::Chat);
        assert_eq!(out2.turn_id.as_deref(), Some(turn_id.as_str()));
        assert!(state.pending_tool_call_ids.is_empty());
        assert!(out2
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::Text && p.data["text"] == "STAGE_PROOF_ONE_OK"));
        assert!(out2
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd));
    }
}
