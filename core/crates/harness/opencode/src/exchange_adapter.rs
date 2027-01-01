//! OpenCode per-program [`ModelExchangeAdapter`] supporting Anthropic Messages and OpenAI
//! Responses / Chat Completions wire formats.

use nexus_contracts::AgentUpdateKind;
use nexus_harness_core::wire::{
    anthropic_limits_from_headers, derive_tool_role, detect_wire_format, error_kind_from_status,
    openai_limits_from_headers, openai_status_error_event, parse_anthropic_response_chunks,
    parse_openai_response_chunks, parse_retry_after_ms, stamp_event, summarize_anthropic_request,
    summarize_openai_request, AdapterLaneState, ExchangeCaller, ModelExchangeAdapter,
    NormalizedEvent, NormalizedExchange, PromptOriginRef, RawProxyExchange, RequestKind,
    SeenRecorderPiece, WireFormat,
};
use serde_json::{json, Map, Value};

/// Translates OpenCode HTTP exchanges (Anthropic Messages, OpenAI Responses, or OpenAI Chat
/// Completions) into normalized one-shape events and ordered `"seen"` recorder pieces.
#[derive(Debug, Default)]
pub struct OpenCodeExchangeAdapter;

impl OpenCodeExchangeAdapter {
    pub fn new() -> Self {
        Self
    }
}

struct CommonToolResult {
    id: String,
    content: String,
    is_error: bool,
}

struct CommonRequestSummary {
    title_helper: bool,
    model: Option<String>,
    user_message_digests: Vec<String>,
    last_user_text: Option<String>,
    last_user_sha256: Option<String>,
    last_message_is_tool_result: bool,
    trailing_prompt_blocks: Vec<String>,
    trailing_tool_results: Vec<CommonToolResult>,
}

struct CommonResponseParse {
    model: Option<String>,
    stop_reason: Option<String>,
    finish_ok: bool,
    had_malformed_data: bool,
    events: Vec<(NormalizedEvent, Option<Value>)>,
}

fn attach_exchange_fields(obj: &mut Map<String, Value>, turn_id: &str, ex: &RawProxyExchange) {
    obj.insert("turnId".into(), json!(turn_id));
    obj.insert("exchangeId".into(), json!(ex.exchange_id));
    obj.insert("attempt".into(), json!(ex.attempt));
    obj.insert("source".into(), json!("seen"));
    if let Some(step) = ex.step_number {
        obj.insert("stepNumber".into(), json!(step));
    }
}

fn flush_coalesced_text(
    buf: &mut String,
    kind: AgentUpdateKind,
    turn_id: &str,
    exchange: &RawProxyExchange,
    pieces: &mut Vec<SeenRecorderPiece>,
) {
    if buf.is_empty() {
        return;
    }
    let text = std::mem::take(buf);
    let mut obj = Map::new();
    attach_exchange_fields(&mut obj, turn_id, exchange);
    obj.insert("text".into(), json!(text));
    pieces.push(SeenRecorderPiece {
        kind,
        data: Value::Object(obj),
    });
}

// OpenCode sends the original prompt to its title agent too. Identify the
// helper by its system instruction and separate preamble, never the prompt.
fn is_title_helper(request: &Value) -> bool {
    const SYSTEM: &str = "You are a title generator. You output ONLY a thread title. Nothing else.";
    const PREAMBLE: &str = "Generate a title for this conversation:";
    if !request["tools"].is_null() && !request["tools"].as_array().is_some_and(Vec::is_empty) {
        return false;
    }
    let Some(messages) = request["messages"].as_array() else {
        return false;
    };
    messages.len() >= 3
        && messages[0]["role"] == "system"
        && messages[0]["content"].as_str().is_some_and(|s| s.starts_with(SYSTEM))
        && messages[1]["role"] == "user"
        && messages[1]["content"].as_str().is_some_and(|s| s.trim() == PREAMBLE)
        && messages[2]["role"] == "user"
}

fn summarize_request(format: WireFormat, body: &[u8]) -> Option<CommonRequestSummary> {
    let val = serde_json::from_slice::<Value>(body).ok()?;
    match format {
        WireFormat::Anthropic => {
            let s = summarize_anthropic_request(&val)?;
            Some(CommonRequestSummary {
                title_helper: false,
                model: s.model,
                user_message_digests: s.user_message_digests,
                last_user_text: s.last_user_text,
                last_user_sha256: s.last_user_sha256,
                last_message_is_tool_result: s.last_message_is_tool_result,
                trailing_prompt_blocks: s.trailing_prompt_blocks,
                trailing_tool_results: s
                    .trailing_tool_results
                    .into_iter()
                    .map(|tr| CommonToolResult {
                        id: tr.tool_use_id,
                        content: tr.content,
                        is_error: tr.is_error,
                    })
                    .collect(),
            })
        }
        WireFormat::OpenAiResponses | WireFormat::OpenAiChat => {
            let s = summarize_openai_request(&val)?;
            Some(CommonRequestSummary {
                title_helper: format == WireFormat::OpenAiChat && is_title_helper(&val),
                model: s.model,
                user_message_digests: s.user_message_digests,
                last_user_text: s.last_user_text,
                last_user_sha256: s.last_user_sha256,
                last_message_is_tool_result: s.last_message_is_tool_result,
                trailing_prompt_blocks: s.trailing_prompt_blocks,
                trailing_tool_results: s
                    .trailing_tool_results
                    .into_iter()
                    .map(|tr| CommonToolResult {
                        id: tr.call_id,
                        content: tr.content,
                        is_error: false,
                    })
                    .collect(),
            })
        }
        _ => None,
    }
}

fn parse_response(format: WireFormat, chunks: &[Vec<u8>]) -> CommonResponseParse {
    match format {
        WireFormat::Anthropic => {
            let p = parse_anthropic_response_chunks(chunks);
            let finish_ok = matches!(
                p.stop_reason.as_deref(),
                Some("end_turn" | "tool_use" | "stop_sequence")
            );
            CommonResponseParse {
                model: p.model,
                stop_reason: p.stop_reason,
                finish_ok,
                had_malformed_data: p.had_malformed_data,
                events: p.events,
            }
        }
        WireFormat::OpenAiResponses => {
            let p = parse_openai_response_chunks(chunks);
            let finish_ok = p.finish_reason.as_deref() == Some("completed");
            CommonResponseParse {
                model: p.model,
                stop_reason: p.finish_reason,
                finish_ok,
                had_malformed_data: p.had_malformed_data,
                events: p.events,
            }
        }
        WireFormat::OpenAiChat => {
            let p = parse_openai_response_chunks(chunks);
            let finish_ok = matches!(p.finish_reason.as_deref(), Some("stop" | "tool_calls"))
                && !p.has_incomplete_choice()
                && !p.has_unfinished_choice()
                && !p.had_unfinished_tool_calls;
            CommonResponseParse {
                model: p.model,
                stop_reason: p.finish_reason,
                finish_ok,
                had_malformed_data: p.had_malformed_data,
                events: p.events,
            }
        }
        _ => CommonResponseParse {
            model: None,
            stop_reason: None,
            finish_ok: false,
            had_malformed_data: false,
            events: Vec::new(),
        },
    }
}

impl ModelExchangeAdapter for OpenCodeExchangeAdapter {
    fn program(&self) -> &'static str {
        "opencode"
    }

    fn supports_wire_format(&self, format: WireFormat) -> bool {
        matches!(
            format,
            WireFormat::Anthropic | WireFormat::OpenAiResponses | WireFormat::OpenAiChat
        )
    }

    fn translate_exchange(
        &self,
        exchange: &RawProxyExchange,
        state: &mut AdapterLaneState,
    ) -> NormalizedExchange {
        let format = detect_wire_format(&exchange.path);
        let mut caller: ExchangeCaller = exchange.caller.clone();
        if caller.program.trim().is_empty() {
            caller.program = "opencode".to_string();
        }
        let supported = self.supports_wire_format(format);
        let req_summary = if supported {
            summarize_request(format, &exchange.request_body)
        } else {
            None
        };
        if supported && req_summary.is_none() {
            return NormalizedExchange {
                exchange_id: exchange.exchange_id.clone(),
                attempt: exchange.attempt,
                step_number: exchange.step_number,
                wire_format: format,
                turn_id: None,
                request_kind: RequestKind::Unknown,
                classification_reason: "malformed_request_body".to_string(),
                caller,
                matched_prompt: None,
                stop_reason: None,
                awaiting_tool_result: false,
                incomplete: false,
                events: Vec::new(),
                recorder_pieces: Vec::new(),
            };
        }
        if let Some(ref s) = req_summary {
            caller = caller.with_resolved_model(s.model.as_deref());
        }

        let title_helper = req_summary.as_ref().is_some_and(|s| s.title_helper);
        let matched_prompt: Option<PromptOriginRef> = if title_helper {
            None
        } else {
            nexus_harness_core::wire::match_prompt_origin_ref(
                &exchange.prompt_refs,
                req_summary
                    .as_ref()
                    .map_or(&[][..], |s| s.user_message_digests.as_slice()),
                req_summary.as_ref().and_then(|s| s.last_user_sha256.as_deref()),
                &caller,
                state,
            )
        };

        let classification_kind = if title_helper {
            RequestKind::Helper
        } else if supported {
            RequestKind::Chat
        } else {
            RequestKind::Unknown
        };
        let classification_reason = if !supported {
            "unsupported_opencode_wire_format"
        } else if title_helper {
            "opencode_title"
        } else if matched_prompt.is_some() {
            "matched_nexus_prompt"
        } else {
            "opencode_primary_chat"
        };

        let parsed = parse_response(format, &exchange.response_chunks);
        caller = caller.with_resolved_model(parsed.model.as_deref());

        let mut events = Vec::new();
        let mut recorder_pieces = Vec::new();
        let mut continuation_ids = Vec::new();
        let mut is_tool_continuation = false;
        let mut matching_pending_ids = Vec::new();

        let turn_id = if classification_kind == RequestKind::Chat {
            if let Some(ref s) = req_summary {
                for tr in &s.trailing_tool_results {
                    if !tr.id.trim().is_empty() && state.pending_tool_call_ids.contains(&tr.id) {
                        matching_pending_ids.push(tr.id.clone());
                    }
                }
            }
            let has_pending =
                state.active_turn_id.is_some() && !state.pending_tool_call_ids.is_empty();
            let exact_pending_continuation =
                state.active_turn_id.is_some() && !matching_pending_ids.is_empty();
            let repeated_results = format == WireFormat::OpenAiResponses
                && !exact_pending_continuation
                && state.last_observed_user_count > 0
                && req_summary.as_ref().is_some_and(|s| {
                    !s.trailing_tool_results.is_empty()
                        && !state.has_new_user_prompt_occurrence(&s.user_message_digests)
                });
            let unmatched_tool_while_pending = has_pending
                && !exact_pending_continuation
                && req_summary
                    .as_ref()
                    .is_some_and(|s| s.last_message_is_tool_result);
            let unmatched_tool_idle = !has_pending
                && !exact_pending_continuation
                && matched_prompt.is_none()
                && req_summary
                    .as_ref()
                    .is_some_and(|s| s.last_message_is_tool_result);
            if repeated_results || unmatched_tool_while_pending || unmatched_tool_idle {
                let reason = if unmatched_tool_while_pending {
                    "unrelated_tool_result_while_pending"
                } else {
                    "unmatched_tool_result"
                };
                return NormalizedExchange {
                    exchange_id: exchange.exchange_id.clone(),
                    attempt: exchange.attempt,
                    step_number: exchange.step_number,
                    wire_format: format,
                    turn_id: None,
                    request_kind: RequestKind::Unknown,
                    classification_reason: reason.to_string(),
                    caller,
                    matched_prompt: None,
                    stop_reason: parsed.stop_reason,
                    awaiting_tool_result: false,
                    incomplete: false,
                    events: Vec::new(),
                    recorder_pieces: Vec::new(),
                };
            }
            if exact_pending_continuation {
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

        let limits = match format {
            WireFormat::Anthropic => {
                anthropic_limits_from_headers(&exchange.response_headers, exchange.occurred_at_ms)
            }
            WireFormat::OpenAiResponses | WireFormat::OpenAiChat => {
                openai_limits_from_headers(&exchange.response_headers, exchange.occurred_at_ms)
            }
            _ => Vec::new(),
        };
        for lim in limits {
            let num = state.next_number();
            events.push(stamp_event(lim, &caller, turn_id.as_deref(), num, None, None));
        }

        if classification_kind == RequestKind::Chat {
            if let (Some(ref tid), Some(ref summary)) = (&turn_id, &req_summary) {
                if is_tool_continuation {
                    for tr in &summary.trailing_tool_results {
                        if !matching_pending_ids.is_empty() {
                            if !state.pending_tool_call_ids.remove(&tr.id) {
                                continue;
                            }
                        } else {
                            state.pending_tool_call_ids.remove(&tr.id);
                        }
                        let num = state.next_number();
                        events.push(stamp_event(
                            NormalizedEvent::ToolResult {
                                id: tr.id.clone(),
                                content: tr.content.clone(),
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
                        obj.insert("id".into(), json!(tr.id));
                        obj.insert("status".into(), json!(if tr.is_error { "failed" } else { "completed" }));
                        obj.insert("result".into(), json!(tr.content));
                        obj.insert("isError".into(), json!(tr.is_error));
                        recorder_pieces.push(SeenRecorderPiece {
                            kind: AgentUpdateKind::ToolCall,
                            data: Value::Object(obj),
                        });
                    }
                }
                let inputs = nexus_harness_core::wire::request_inputs(
                    summary.last_user_text.as_deref(),
                    matched_prompt.as_ref(),
                    is_tool_continuation,
                    &summary.trailing_prompt_blocks,
                    &summary.user_message_digests,
                    exchange,
                    state,
                );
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

        let mut pending_text = String::new();
        let mut pending_thinking = String::new();
        let mut emitted_tool_ids = Vec::new();
        let mut seen_tool_ids = std::collections::BTreeSet::new();
        let mut saw_invalid_tool_call_id = false;
        let mut saw_error_event = false;

        for (mut ev, orig) in parsed.events {
            if let NormalizedEvent::ToolCall { id, tool, role, .. } = &mut ev {
                *role = derive_tool_role(&caller.program, tool);
                if id.trim().is_empty() {
                    saw_invalid_tool_call_id = true;
                    continue;
                }
                if state.pending_tool_call_ids.contains(id.as_str())
                    || !seen_tool_ids.insert(id.clone())
                {
                    continue;
                }
            }
            if classification_kind == RequestKind::Chat {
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
                            input,
                            ..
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
                            if !id.trim().is_empty() {
                                emitted_tool_ids.push(id.clone());
                            }
                            let mut obj = Map::new();
                            attach_exchange_fields(&mut obj, tid, exchange);
                            obj.insert("id".into(), json!(id));
                            obj.insert("name".into(), json!(tool));
                            obj.insert("input".into(), input.clone());
                            obj.insert("status".into(), json!("running"));
                            recorder_pieces.push(SeenRecorderPiece {
                                kind: AgentUpdateKind::ToolCall,
                                data: Value::Object(obj),
                            });
                        }
                        NormalizedEvent::Error {
                            status,
                            error_kind,
                            reason,
                        } => {
                            saw_error_event = true;
                            let mut obj = Map::new();
                            attach_exchange_fields(&mut obj, tid, exchange);
                            obj.insert("kind".into(), json!("proxy_error"));
                            obj.insert("reason".into(), json!(reason));
                            if let Some(s) = status.or(exchange.status) {
                                obj.insert("status".into(), json!(s));
                            }
                            if let Some(ref ek) = error_kind {
                                obj.insert("errorKind".into(), json!(ek));
                            }
                            if let Some(ra) = parse_retry_after_ms(
                                &exchange.response_headers,
                                exchange.occurred_at_ms,
                            ) {
                                obj.insert("retryAfterMs".into(), json!(ra));
                            }
                            recorder_pieces.push(SeenRecorderPiece {
                                kind: AgentUpdateKind::DeliveryStatus,
                                data: Value::Object(obj),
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

        if classification_kind == RequestKind::Chat {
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
            let err_ev = openai_status_error_event(status, &exchange.response_headers);
            if classification_kind == RequestKind::Chat {
                if let Some(ref tid) = turn_id {
                    let mut obj = Map::new();
                    attach_exchange_fields(&mut obj, tid, exchange);
                    obj.insert("kind".into(), json!("proxy_error"));
                    obj.insert("status".into(), json!(status));
                    if let Some(ek) = error_kind_from_status(status) {
                        obj.insert("errorKind".into(), json!(ek));
                    }
                    if let Some(ra) = parse_retry_after_ms(
                        &exchange.response_headers,
                        exchange.occurred_at_ms,
                    ) {
                        obj.insert("retryAfterMs".into(), json!(ra));
                    }
                    recorder_pieces.push(SeenRecorderPiece {
                        kind: AgentUpdateKind::DeliveryStatus,
                        data: Value::Object(obj),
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

        let tool_stop_without_ids =
            matches!(parsed.stop_reason.as_deref(), Some("tool_use" | "tool_calls"))
                && emitted_tool_ids.is_empty()
                && !(is_tool_continuation && !state.pending_tool_call_ids.is_empty());

        let incomplete = exchange.truncated
            || http_error
            || saw_error_event
            || parsed.had_malformed_data
            || saw_invalid_tool_call_id
            || tool_stop_without_ids
            || (classification_kind == RequestKind::Chat && !parsed.finish_ok);

        if !incomplete {
            for id in &emitted_tool_ids {
                state.pending_tool_call_ids.insert(id.clone());
            }
        }

        let awaiting_tool_result = classification_kind == RequestKind::Chat
            && !incomplete
            && (matches!(parsed.stop_reason.as_deref(), Some("tool_use" | "tool_calls"))
                || !emitted_tool_ids.is_empty()
                || (is_tool_continuation && !state.pending_tool_call_ids.is_empty()));

        if classification_kind == RequestKind::Chat {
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

        NormalizedExchange {
            exchange_id: exchange.exchange_id.clone(),
            attempt: exchange.attempt,
            step_number: exchange.step_number,
            wire_format: format,
            turn_id,
            request_kind: classification_kind,
            classification_reason: classification_reason.to_string(),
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

    fn opencode_caller() -> ExchangeCaller {
        ExchangeCaller {
            program: "opencode".into(),
            session: "s_oc".into(),
            agent: "oc-agent".into(),
            model: "unknown".into(),
            ..Default::default()
        }
    }

    #[test]
    fn responses_custom_call_keeps_the_input_on_its_tool_turn() {
        let output = json!({"type":"response.output_item.done","item":{
            "type":"custom_tool_call","name":"apply_patch","input":"patch","call_id":"call_test"
        }});
        let end = json!({"type":"response.completed","response":{"status":"completed"}});
        let tool = format!("data: {output}\n\ndata: {end}\n\n");
        let second = json!({"input":[
            {"role":"user","content":"LOOP_FIRST"},
            {"type":"custom_tool_call","call_id":"call_test","name":"apply_patch","input":"patch"},
            {"type":"custom_tool_call_output","call_id":"call_test","output":"done"},
            {"role":"user","content":"LOOP_SECOND"}
        ]});
        replay_mixed_request(
            "/v1/responses",
            br#"{"input":[{"role":"user","content":"LOOP_FIRST"}]}"#,
            tool.as_bytes(),
            second.to_string().as_bytes(),
        );
    }

    #[test]
    fn interrupted_mixed_request_keeps_the_tool_and_new_input() {
        replay_mixed_request(
            "/v1/messages",
            include_bytes!("../tests/fixtures/mixed/first.json"),
            include_bytes!("../tests/fixtures/mixed/tool.sse"),
            include_bytes!("../tests/fixtures/mixed/second.json"),
        );
        replay_mixed_request(
            "/v1/chat/completions",
            include_bytes!("../tests/fixtures/mixed/chat-first.json"),
            include_bytes!("../tests/fixtures/mixed/chat-tool.sse"),
            include_bytes!("../tests/fixtures/mixed/chat-second.json"),
        );
    }

    fn replay_mixed_request(path: &str, first: &[u8], tool: &[u8], second: &[u8]) {
        use nexus_harness_core::wire::{prompt_text_sha256, PromptOriginRef};

        let adapter = OpenCodeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let mut request = RawProxyExchange {
            exchange_id: "start".into(),
            method: "POST".into(),
            path: path.into(),
            attempt: 1,
            status: Some(200),
            caller: opencode_caller(),
            request_body: first.to_vec(),
            response_chunks: vec![tool.to_vec()],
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

        request.exchange_id = "interrupted".into();
        request.prompt_refs.push(reference("two", "LOOP_SECOND"));
        request.request_body = second.to_vec();
        request.response_chunks.clear();
        request.truncated = true;
        let next = adapter.translate_exchange(&request, &mut state);
        assert_eq!(next.turn_id, start.turn_id);
        assert!(next.incomplete);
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
    fn handles_opencode_chat_completions_and_anthropic_tool_continuation() {
        let adapter = OpenCodeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        assert!(adapter.supports_wire_format(WireFormat::Anthropic));
        assert!(adapter.supports_wire_format(WireFormat::OpenAiChat));
        assert!(!adapter.supports_wire_format(WireFormat::Google));

        let mut request = RawProxyExchange {
            exchange_id: "title".into(),
            attempt: 1,
            method: "POST".into(),
            path: "/v1/chat/completions".into(),
            status: Some(200),
            caller: opencode_caller(),
            prompt_refs: vec![PromptOriginRef {
                client_message_id: "initial-prompt:s_oc".into(),
                text_sha256: prompt_text_sha256("Run pwd"),
                turn_origin: None,
                is_meta: false,
                wakeup_source: None,
            }],
            request_body: serde_json::to_vec(&json!({
                "model": "deepseek-v4-flash",
                "messages": [
                    {"role":"system","content":"You are a title generator. You output ONLY a thread title. Nothing else.\n\n<task>"},
                    {"role":"user","content":"Generate a title for this conversation:\n"},
                    {"role":"user","content":"Run pwd"}
                ]
            })).unwrap(),
            response_chunks: vec![b"data: {\"choices\":[{\"delta\":{\"content\":\"Directory\"},\"finish_reason\":\"stop\"}]}\n\n".to_vec()],
            ..Default::default()
        };
        let title = adapter.translate_exchange(&request, &mut state);
        assert_eq!(title.request_kind, RequestKind::Helper);
        assert!(title.turn_id.is_none() && title.matched_prompt.is_none());
        assert!(title.recorder_pieces.is_empty());

        let req_chat = serde_json::to_vec(&json!({
            "model": "deepseek-v4-flash",
            "stream": true,
            "messages": [{ "role": "user", "content": "Run pwd" }]
        }))
        .unwrap();
        let resp_chat = concat!(
            "data: {\"id\":\"chatcmpl-1\",\"model\":\"deepseek-v4-flash\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_1\",\"function\":{\"name\":\"bash\",\"arguments\":\"{\\\"cmd\\\":\\\"pwd\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
            "data: [DONE]\n\n",
        );
        request.exchange_id = "oc-1".into();
        request.request_body = req_chat;
        request.response_chunks = vec![resp_chat.as_bytes().to_vec()];
        let out1 = adapter.translate_exchange(&request, &mut state);
        assert_eq!(
            out1.recorder_pieces[0].data["clientMessageId"],
            "initial-prompt:s_oc"
        );
        request.prompt_refs.clear();
        let unlinked = adapter.translate_exchange(&request, &mut AdapterLaneState::default());
        assert_eq!(unlinked.recorder_pieces[0].data["turnOrigin"], "unknown");
        assert_eq!(out1.recorder_pieces[0].data["text"], "Run pwd");
        assert!(out1.awaiting_tool_result);
        assert!(out1.events.iter().any(|e| matches!(
            &e.event,
            NormalizedEvent::ToolCall { role: Some(ToolRole::Shell), tool, .. } if tool == "bash"
        )));

        // Unrelated tool-only result must not disturb active turn.
        let req_unrel = serde_json::to_vec(&json!({
            "model": "deepseek-v4-flash",
            "messages": [{ "role": "tool", "tool_call_id": "tc_other", "content": "nope" }]
        }))
        .unwrap();
        let out_unrel = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-unrel".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: req_unrel,
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_unrel.request_kind, RequestKind::Unknown);
        assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-oc-1"));

        // Malformed JSON request with 200 response must not clear pending tc_1.
        let out_bad_req = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-bad-req".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: b"{not-json".to_vec(),
                response_chunks: vec![
                    b"data: {\"id\":\"chatcmpl-bad\",\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n".to_vec(),
                ],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_bad_req.request_kind, RequestKind::Unknown);
        assert_eq!(out_bad_req.classification_reason, "malformed_request_body");
        assert!(out_bad_req.events.is_empty());
        assert!(out_bad_req.recorder_pieces.is_empty());
        assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-oc-1"));
        assert!(state.pending_tool_call_ids.contains("tc_1"));

        // Replayed original user message + matching prompt_refs + unrelated trailing tool B
        // must still be rejected while tc_1 is pending.
        let req_replay_unrel = serde_json::to_vec(&json!({
            "model": "deepseek-v4-flash",
            "messages": [
                { "role": "user", "content": "Run pwd" },
                { "role": "tool", "tool_call_id": "tc_other", "content": "unrelated" }
            ]
        }))
        .unwrap();
        let out_replay_unrel = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-replay-unrel".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: req_replay_unrel,
                prompt_refs: vec![PromptOriginRef {
                    client_message_id: "cm_oc_1".into(),
                    text_sha256: prompt_text_sha256("Run pwd"),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_replay_unrel.request_kind, RequestKind::Unknown);
        assert_eq!(
            out_replay_unrel.classification_reason,
            "unrelated_tool_result_while_pending"
        );
        assert!(out_replay_unrel.events.is_empty());
        assert!(out_replay_unrel.recorder_pieces.is_empty());
        assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-oc-1"));
        assert!(state.pending_tool_call_ids.contains("tc_1"));

        // Padded tool_call_id " tc_1 " must not consume opaque pending ID "tc_1".
        let req_padded = serde_json::to_vec(&json!({
            "model": "deepseek-v4-flash",
            "messages": [{ "role": "tool", "tool_call_id": " tc_1 ", "content": "wrong" }]
        }))
        .unwrap();
        let out_padded = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-padded".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: req_padded,
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_padded.request_kind, RequestKind::Unknown);
        assert!(out_padded.events.is_empty());
        assert!(out_padded.recorder_pieces.is_empty());
        assert!(state.pending_tool_call_ids.contains("tc_1"));

        // Matching tool result completes turn with exact pieceSeq/pieceCount.
        let req_res = serde_json::to_vec(&json!({
            "model": "deepseek-v4-flash",
            "messages": [
                { "role": "user", "content": "Run pwd" },
                { "role": "tool", "tool_call_id": "tc_1", "content": "/workspace" },
                { "role": "tool", "tool_call_id": "tc_1", "content": "/workspace" }
            ]
        }))
        .unwrap();
        let resp_res = "data: {\"id\":\"chatcmpl-2\",\"choices\":[{\"delta\":{\"content\":\"/workspace\"},\"finish_reason\":\"stop\"}]}\n\n";
        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: req_res,
                response_chunks: vec![resp_res.as_bytes().to_vec()],
                prompt_refs: vec![PromptOriginRef {
                    client_message_id: "cm_oc_1".into(),
                    text_sha256: prompt_text_sha256("Run pwd"),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out2.turn_id.as_deref(), Some("seen-turn-oc-1"));
        assert_eq!(
            out2.recorder_pieces
                .iter()
                .filter(|p| p.kind == AgentUpdateKind::ToolCall)
                .count(),
            1
        );
        let end = out2.recorder_pieces.last().unwrap();
        assert_eq!(end.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(end.data["pieceSeq"], 5);
        assert_eq!(end.data["pieceCount"], 5);
        assert!(state.active_turn_id.is_none());
    }

    #[test]
    fn suppresses_blank_anthropic_tool_id_rejects_unrelated_result_and_covers_responses() {
        let adapter = OpenCodeExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        // Anthropic tool_use with blank ID must suppress the call, mark incomplete, and clear lane.
        let req_anth = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-5",
            "messages": [{ "role": "user", "content": "Run task" }]
        }))
        .unwrap();
        let resp_anth_bad = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-sonnet-4-5\"}}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"   \",\"name\":\"bash\",\"input\":{}}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        let out_bad = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-anth-bad".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req_anth,
                response_chunks: vec![resp_anth_bad.as_bytes().to_vec()],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out_bad.incomplete);
        assert!(!out_bad.awaiting_tool_result);
        assert!(state.active_turn_id.is_none());
        assert!(state.pending_tool_call_ids.is_empty());
        assert!(!out_bad
            .events
            .iter()
            .any(|e| matches!(e.event, NormalizedEvent::ToolCall { .. })));
        assert!(!out_bad
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::ToolCall));

        // Follow-up unrelated Chat tool result must remain isolated (Unknown, zero mutation).
        let req_unrel_chat = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "messages": [{ "role": "tool", "tool_call_id": "tc_unrelated", "content": "x" }]
        }))
        .unwrap();
        let out_unrel = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-unrel-after-bad".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: req_unrel_chat,
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_unrel.request_kind, RequestKind::Unknown);
        assert!(out_unrel.events.is_empty());
        assert!(out_unrel.recorder_pieces.is_empty());
        assert!(state.active_turn_id.is_none());

        // OpenAI Responses round-trip via OpenCode adapter.
        let req_resp1 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [{ "role": "user", "content": "Check status" }]
        }))
        .unwrap();
        let resp_resp1 = concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"model\":\"gpt-5.4\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"fc_oc_1\",\"name\":\"bash\",\"arguments\":\"{\\\"cmd\\\":\\\"date\\\"}\"}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\"}}\n\n",
        );
        let r_out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-resp-1".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/responses".into(),
                status: Some(200),
                request_body: req_resp1,
                response_chunks: vec![resp_resp1.as_bytes().to_vec()],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(r_out1.awaiting_tool_result);
        assert!(state.pending_tool_call_ids.contains("fc_oc_1"));

        let req_resp2 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [{ "type": "function_call_output", "call_id": "fc_oc_1", "output": "Wed" }]
        }))
        .unwrap();
        let resp_resp2 = concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Today is Wed\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\"}}\n\n",
        );
        let r_out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-resp-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/responses".into(),
                status: Some(200),
                request_body: req_resp2,
                response_chunks: vec![resp_resp2.as_bytes().to_vec()],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(r_out2.turn_id.as_deref(), Some("seen-turn-oc-resp-1"));
        assert!(!r_out2.awaiting_tool_result);
        assert!(!r_out2.incomplete);
        let r_end = r_out2.recorder_pieces.last().unwrap();
        assert_eq!(r_end.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(r_end.data["pieceCount"], r_end.data["pieceSeq"]);
        assert!(state.active_turn_id.is_none());

        // Anthropic pending anth_1 -> padded " anth_1 " -> blank/missing tool-only -> exact anth_1.
        let req_a1 = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-5",
            "messages": [{ "role": "user", "content": "Check anth" }]
        }))
        .unwrap();
        let resp_a1 = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_a1\",\"model\":\"claude-sonnet-4-5\"}}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"anth_1\",\"name\":\"bash\",\"input\":{\"cmd\":\"ls\"}}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        let a_out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-a-1".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req_a1,
                response_chunks: vec![resp_a1.as_bytes().to_vec()],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(a_out1.awaiting_tool_result);
        assert!(state.pending_tool_call_ids.contains("anth_1"));

        for (ex_id, content) in [
            (
                "oc-a-padded",
                json!([{ "type": "tool_result", "tool_use_id": " anth_1 ", "content": "bad" }]),
            ),
            (
                "oc-a-blank",
                json!([{ "type": "tool_result", "tool_use_id": "   ", "content": "bad" }]),
            ),
            (
                "oc-a-missing",
                json!([{ "type": "tool_result", "content": "bad" }]),
            ),
        ] {
            let req = serde_json::to_vec(&json!({
                "model": "claude-sonnet-4-5",
                "messages": [{ "role": "user", "content": content }]
            }))
            .unwrap();
            let out = adapter.translate_exchange(
                &RawProxyExchange {
                    exchange_id: ex_id.into(),
                    attempt: 1,
                    method: "POST".into(),
                    path: "/v1/messages".into(),
                    status: Some(200),
                    request_body: req,
                    caller: opencode_caller(),
                    ..Default::default()
                },
                &mut state,
            );
            assert_eq!(out.request_kind, RequestKind::Unknown, "{ex_id}");
            assert!(out.events.is_empty(), "{ex_id}");
            assert!(out.recorder_pieces.is_empty(), "{ex_id}");
            assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-oc-a-1"));
            assert!(state.pending_tool_call_ids.contains("anth_1"));
        }

        let req_a_exact = serde_json::to_vec(&json!({
            "model": "claude-sonnet-4-5",
            "messages": [{
                "role": "user",
                "content": [{ "type": "tool_result", "tool_use_id": "anth_1", "content": "ok" }]
            }]
        }))
        .unwrap();
        let resp_a_done = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_a2\",\"model\":\"claude-sonnet-4-5\"}}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"done\"}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        let a_out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "oc-a-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/messages".into(),
                status: Some(200),
                request_body: req_a_exact,
                response_chunks: vec![resp_a_done.as_bytes().to_vec()],
                caller: opencode_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(a_out2.turn_id.as_deref(), Some("seen-turn-oc-a-1"));
        assert!(!a_out2.incomplete);
        assert!(!a_out2.awaiting_tool_result);
        assert!(state.active_turn_id.is_none());
    }
}
