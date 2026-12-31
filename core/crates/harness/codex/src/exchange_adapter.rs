//! Codex per-program [`ModelExchangeAdapter`] over OpenAI Responses & Chat Completions.

use nexus_contracts::AgentUpdateKind;
use nexus_harness_core::wire::{
    derive_tool_role, detect_wire_format, error_kind_from_status, openai_limits_from_headers,
    openai_status_error_event, parse_openai_response_chunks, parse_retry_after_ms, stamp_event,
    summarize_openai_request, AdapterLaneState, ExchangeCaller, ModelExchangeAdapter,
    NormalizedEvent, NormalizedExchange, PromptOriginRef, RawProxyExchange, RequestKind,
    SeenRecorderPiece, WireFormat,
};
use serde_json::{json, Map, Value};

/// Translates Codex HTTP exchanges (OpenAI Responses & Chat Completions) into
/// normalized one-shape events and ordered `seen` recorder pieces.
#[derive(Debug, Default)]
pub struct CodexExchangeAdapter;

impl CodexExchangeAdapter {
    pub fn new() -> Self {
        Self
    }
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

impl ModelExchangeAdapter for CodexExchangeAdapter {
    fn program(&self) -> &'static str {
        "codex"
    }

    fn supports_wire_format(&self, format: WireFormat) -> bool {
        matches!(format, WireFormat::OpenAiResponses | WireFormat::OpenAiChat)
    }

    fn translate_exchange(
        &self,
        exchange: &RawProxyExchange,
        state: &mut AdapterLaneState,
    ) -> NormalizedExchange {
        let format = detect_wire_format(&exchange.path);
        let mut caller: ExchangeCaller = exchange.caller.clone();
        if caller.program.trim().is_empty() {
            caller.program = "codex".to_string();
        }
        let is_openai = matches!(
            format,
            WireFormat::OpenAiResponses | WireFormat::OpenAiChat
        );

        let req_json = serde_json::from_slice::<Value>(&exchange.request_body).ok();
        let req_summary = if is_openai {
            req_json.as_ref().and_then(summarize_openai_request)
        } else {
            None
        };
        if let Some(ref s) = req_summary {
            caller = caller.with_resolved_model(s.model.as_deref());
        }

        let matched_prompt: Option<PromptOriginRef> =
            nexus_harness_core::wire::match_prompt_origin_ref(
                &exchange.prompt_refs,
                req_summary
                    .as_ref()
                    .map_or(&[][..], |s| s.user_message_digests.as_slice()),
                req_summary.as_ref().and_then(|s| s.last_user_sha256.as_deref()),
                &caller,
                state,
            );

        let classification_kind = if !is_openai {
            RequestKind::Unknown
        } else {
            RequestKind::Chat
        };
        let classification_reason = if !is_openai {
            "non_openai_wire_format"
        } else if matched_prompt.is_some() {
            "matched_nexus_prompt"
        } else {
            "openai_primary_chat"
        };

        let parsed = if is_openai {
            parse_openai_response_chunks(&exchange.response_chunks)
        } else {
            Default::default()
        };
        caller = caller.with_resolved_model(parsed.model.as_deref());

        let mut events = Vec::new();
        let mut recorder_pieces = Vec::new();

        let mut continuation_ids = Vec::new();
        let mut is_tool_continuation = false;
        let mut matching_pending_ids = Vec::new();
        let turn_id = if classification_kind == RequestKind::Chat {
            if let Some(ref s) = req_summary {
                for tr in &s.trailing_tool_results {
                    if state.pending_tool_call_ids.contains(&tr.call_id) {
                        matching_pending_ids.push(tr.call_id.clone());
                    }
                }
            }
            let exact_pending_continuation =
                state.active_turn_id.is_some() && !matching_pending_ids.is_empty();
            let repeated_results = format == WireFormat::OpenAiResponses
                && !exact_pending_continuation
                && state.last_observed_user_count > 0
                && req_summary.as_ref().is_some_and(|s| {
                    !s.trailing_tool_results.is_empty()
                        && !state.has_new_user_prompt_occurrence(&s.user_message_digests)
                });
            let unrelated_tool_only_while_pending = state.active_turn_id.is_some()
                && !state.pending_tool_call_ids.is_empty()
                && matching_pending_ids.is_empty()
                && req_summary
                    .as_ref()
                    .is_some_and(|s| s.last_message_is_tool_result);
            if repeated_results || unrelated_tool_only_while_pending {
                return NormalizedExchange {
                    exchange_id: exchange.exchange_id.clone(),
                    attempt: exchange.attempt,
                    step_number: exchange.step_number,
                    wire_format: format,
                    turn_id: None,
                    request_kind: RequestKind::Unknown,
                    classification_reason: if repeated_results {
                        "repeated_tool_results"
                    } else {
                        "unrelated_tool_result_while_pending"
                    }.to_string(),
                    caller,
                    matched_prompt: None,
                    stop_reason: parsed.finish_reason,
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

        for lim in openai_limits_from_headers(&exchange.response_headers, exchange.occurred_at_ms) {
            let num = state.next_number();
            events.push(stamp_event(lim, &caller, turn_id.as_deref(), num, None, None));
        }

        if classification_kind == RequestKind::Chat {
            if let (Some(ref tid), Some(ref summary)) = (&turn_id, &req_summary) {
                if is_tool_continuation {
                    for tr in &summary.trailing_tool_results {
                        if !matching_pending_ids.is_empty() {
                            if !state.pending_tool_call_ids.remove(&tr.call_id) {
                                continue;
                            }
                        } else {
                            state.pending_tool_call_ids.remove(&tr.call_id);
                        }
                        let num = state.next_number();
                        events.push(stamp_event(
                            NormalizedEvent::ToolResult {
                                id: tr.call_id.clone(),
                                content: tr.content.clone(),
                                is_error: false,
                            },
                            &caller,
                            Some(tid),
                            num,
                            None,
                            exchange.request_blob_ref.as_deref(),
                        ));
                        let mut obj = Map::new();
                        attach_exchange_fields(&mut obj, tid, exchange);
                        obj.insert("id".into(), json!(tr.call_id));
                        obj.insert("status".into(), json!("completed"));
                        obj.insert("result".into(), json!(tr.content));
                        obj.insert("isError".into(), json!(false));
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
                    if let Some(origin) = origin {
                        origin.attach_to_input(&mut obj);
                        if is_tool_continuation {
                            continuation_ids.push(origin.client_message_id.clone());
                        }
                    } else if format == WireFormat::OpenAiResponses {
                        obj.insert("turnOrigin".into(), json!("unknown"));
                    }
                    recorder_pieces.push(SeenRecorderPiece {
                        kind: AgentUpdateKind::UserInput,
                        data: Value::Object(obj),
                    });
                }
            }
        }

        let finish_ok = match format {
            WireFormat::OpenAiResponses => parsed.finish_reason.as_deref() == Some("completed"),
            WireFormat::OpenAiChat => {
                matches!(parsed.finish_reason.as_deref(), Some("stop" | "tool_calls"))
                    && !parsed.has_incomplete_choice()
                    && !parsed.has_unfinished_choice()
                    && !parsed.had_unfinished_tool_calls
            }
            _ => false,
        };

        let mut pending_text = String::new();
        let mut pending_thinking = String::new();
        let mut emitted_tool_ids = Vec::new();
        let mut seen_tool_ids = std::collections::BTreeSet::new();
        let mut saw_error_event = false;

        for (mut ev, orig) in parsed.events {
            if let NormalizedEvent::ToolCall { id, tool, role, .. } = &mut ev {
                *role = derive_tool_role(&caller.program, tool);
                if !id.is_empty()
                    && (state.pending_tool_call_ids.contains(id)
                        || !seen_tool_ids.insert(id.clone()))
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
                            if !id.is_empty() {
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

        let incomplete = exchange.truncated
            || http_error
            || saw_error_event
            || parsed.had_malformed_data
            || (classification_kind == RequestKind::Chat && !finish_ok);

        if !incomplete {
            for id in &emitted_tool_ids {
                state.pending_tool_call_ids.insert(id.clone());
            }
        }

        let awaiting_tool_result = classification_kind == RequestKind::Chat
            && !incomplete
            && (parsed.finish_reason.as_deref() == Some("tool_calls")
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
                if let Some(ref fr) = parsed.finish_reason {
                    obj.insert("stopReason".into(), json!(fr));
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
            stop_reason: parsed.finish_reason,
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
    use nexus_harness_core::wire::prompt_text_sha256;

    fn codex_caller() -> ExchangeCaller {
        ExchangeCaller {
            program: "codex".into(),
            session: "s_codex".into(),
            agent: "codex-agent".into(),
            model: "unknown".into(),
            ..Default::default()
        }
    }

    #[test]
    fn interleaved_outputs_keep_new_inputs_and_never_replay_an_old_one() {
        for order in 0..3 {
            let mut lane = AdapterLaneState::default();
            lane.active_turn_id = Some("original".into());
            lane.active_turn_client_message_id = Some("one".into());
            lane.pending_tool_call_ids
                .extend(["a".to_owned(), "b".to_owned()]);
            lane.record_observed_user_digests(&[prompt_text_sha256("start")]);
            let adapter = CodexExchangeAdapter::new();
            let output =
                json!([{"stdout":"hi","stderr":"","outcome":{"type":"exit","exit_code":0}}]);
            let mut tail = vec![
                json!({"type":"shell_call_output","call_id":"a","output":output}),
                json!({"type":"custom_tool_call_output","call_id":"b","output":"saved"}),
            ];
            tail.insert(order, json!({"role":"user","content":"next"}));
            tail.insert(order + 1, json!({"role":"user","content":"unmatched"}));
            let mut input = vec![
                json!({"role":"user","content":"start"}),
                json!({"type":"custom_tool_call","call_id":"b","name":"apply_patch"}),
            ];
            input.extend(tail);
            let mut request = RawProxyExchange {
                exchange_id: "interleave".into(),
                method: "POST".into(),
                path: "/v1/responses".into(),
                status: Some(200),
                caller: codex_caller(),
                request_body: json!({"input":input}).to_string().into_bytes(),
                prompt_refs: vec![PromptOriginRef {
                    client_message_id: "two".into(),
                    text_sha256: prompt_text_sha256("next"),
                    turn_origin: None,
                    is_meta: false,
                    wakeup_source: None,
                }],
                response_chunks: vec![
                    b"data: {\"type\":\"response.completed\",\"response\":{}}\n\n".to_vec(),
                ],
                ..Default::default()
            };
            let result = adapter.translate_exchange(&request, &mut lane);
            let pieces = result.recorder_pieces;
            assert_eq!(pieces.len(), 5);
            assert!(pieces.iter().all(|p| p.data["turnId"] == "original"));
            assert_eq!(pieces[0].data["id"], "a");
            assert_eq!(pieces[0].data["result"], output.to_string());
            assert_eq!(pieces[1].data["id"], "b");
            assert_eq!(pieces[2].data["clientMessageId"], "two");
            assert_eq!(pieces[3].data["text"], "unmatched");
            assert_eq!(pieces[3].data["turnOrigin"], "unknown");
            assert!(pieces[3].data.get("clientMessageId").is_none());
            assert_eq!(pieces[4].data["clientMessageId"], "one");
            request.exchange_id = "retry".into();
            assert!(adapter
                .translate_exchange(&request, &mut lane)
                .recorder_pieces
                .is_empty());
        }
    }

    #[test]
    fn twenty_tool_steps_keep_both_inputs_once_on_the_same_turn() {
        let adapter = CodexExchangeAdapter::new();
        let mut lane = AdapterLaneState::default();
        let mut history = vec![json!({"type":"message","role":"user","content":"first"})];
        let mut request = RawProxyExchange {
            path: "/v1/responses".into(),
            method: "POST".into(),
            attempt: 1,
            status: Some(200),
            caller: codex_caller(),
            ..Default::default()
        };
        let mut pieces = Vec::new();
        for step in 0..=20 {
            if step < 2 {
                let text = ["first", "second"][step];
                request.prompt_refs.push(PromptOriginRef {
                    client_message_id: format!("sent-{step}"),
                    text_sha256: prompt_text_sha256(text),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                });
                if step == 1 {
                    history.push(json!({"type":"message","role":"user","content":text}));
                }
            }
            request.exchange_id = format!("step-{step}");
            request.request_body = json!({"input":history,"stream":true})
                .to_string()
                .into_bytes();
            let mut output = Vec::new();
            let mut sse = String::new();
            if step < 20 {
                let id = format!("tool-{step}");
                let item = if step % 2 == 0 {
                    json!({"type":"function_call","call_id":id,"name":"exec_command","arguments":"{}"})
                } else {
                    json!({"type":"custom_tool_call","call_id":id,"name":"apply_patch","input":"patch"})
                };
                sse.push_str(&format!(
                    "data: {}\n\n",
                    json!({"type":"response.output_item.done","item":item})
                ));
                let kind = format!("{}_output", item["type"].as_str().unwrap());
                output.push(item.clone());
                history.push(item);
                history.push(json!({"type":kind,"call_id":id,"output":format!("result-{step}")}));
            }
            sse.push_str(&format!(
                "data: {}\n\n",
                json!({"type":"response.completed","response":{"output":output}})
            ));
            request.response_chunks = vec![sse.into_bytes()];
            let result = adapter.translate_exchange(&request, &mut lane);
            pieces.extend(result.recorder_pieces);
        }
        let inputs: Vec<_> = pieces
            .iter()
            .filter(|p| p.kind == AgentUpdateKind::UserInput)
            .map(|p| (&p.data["clientMessageId"], &p.data["text"]))
            .collect();
        let calls = pieces
            .iter()
            .filter(|p| p.kind == AgentUpdateKind::ToolCall)
            .collect::<Vec<_>>();
        let ends = pieces
            .iter()
            .filter(|p| p.kind == AgentUpdateKind::TurnEnd)
            .count();
        assert_eq!((inputs.len(), calls.len(), ends), (2, 40, 1));
        assert!(pieces
            .iter()
            .all(|p| p.data["turnId"] == "seen-turn-step-0"));
        for (i, text) in ["first", "second"].iter().enumerate() {
            assert_eq!(inputs[i].0, &json!(format!("sent-{i}")));
            assert_eq!(inputs[i].1, &json!(text));
        }
        for (i, pair) in calls.chunks_exact(2).enumerate() {
            assert_eq!(pair[0].data["id"], format!("tool-{i}"));
            assert_eq!(pair[1].data["id"], pair[0].data["id"]);
            assert_eq!(pair[1].data["result"], format!("result-{i}"));
        }
    }

    #[test]
    fn interrupted_mixed_request_keeps_the_tool_and_new_input() {
        use nexus_harness_core::wire::{prompt_text_sha256, PromptOriginRef};

        let adapter = CodexExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let mut request = RawProxyExchange {
            exchange_id: "start".into(),
            method: "POST".into(),
            path: "/v1/responses".into(),
            attempt: 1,
            status: Some(200),
            caller: codex_caller(),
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

        request.exchange_id = "interrupted".into();
        request.prompt_refs.push(reference("two", "LOOP_SECOND"));
        request.request_body = include_bytes!("../tests/fixtures/mixed/second.json").to_vec();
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
    fn stitches_codex_responses_function_call_turn_and_ignores_unrelated_output() {
        let adapter = CodexExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let p_ref = PromptOriginRef {
            client_message_id: "cm_cx_1".into(),
            text_sha256: prompt_text_sha256("Check repo"),
            turn_origin: Some("operator".into()),
            is_meta: false,
            wakeup_source: None,
        };
        let req1 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "stream": true,
            "input": [{ "role": "user", "content": "Check repo" }],
            "tools": [{ "type": "function", "name": "shell" }]
        }))
        .unwrap();
        let resp1 = concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-5.4\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"ls\\\"}\"}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\",\"usage\":{\"input_tokens\":10,\"output_tokens\":5}}}\n\n",
        );
        let out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-1".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/backend-api/codex/responses".into(),
                status: Some(200),
                request_body: req1.clone(),
                response_chunks: vec![resp1.as_bytes().to_vec()],
                prompt_refs: vec![p_ref.clone()],
                caller: codex_caller(),
                occurred_at_ms: 1_798_600_100_000,
                ..Default::default()
            },
            &mut state,
        );
        assert!(out1.awaiting_tool_result);
        assert_eq!(out1.turn_id.as_deref(), Some("seen-turn-cx-1"));
        assert!(!out1
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd));
        assert_eq!(out1.recorder_pieces[0].data["pieceSeq"], 1);
        assert_eq!(out1.recorder_pieces[1].data["pieceSeq"], 2);

        // Unrelated function_call_output on SAME state must be ignored with zero mutation.
        let req_unrel = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [{ "type": "function_call_output", "call_id": "call_other", "output": "x" }]
        }))
        .unwrap();
        let out_unrel = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-unrel".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/backend-api/codex/responses".into(),
                status: Some(200),
                request_body: req_unrel,
                response_chunks: Vec::new(),
                caller: codex_caller(),
                occurred_at_ms: 1_798_600_100_500,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_unrel.request_kind, RequestKind::Unknown);
        assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-cx-1"));

        // Follow-up with repeated prompt_refs + duplicate call_1 output attaches cleanly.
        let req2 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [
                { "role": "user", "content": "Check repo" },
                { "type": "function_call_output", "call_id": "call_1", "output": "README.md" },
                { "type": "function_call_output", "call_id": "call_1", "output": "README.md" }
            ]
        }))
        .unwrap();
        let resp2 = concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Found README.md.\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\"}}\n\n",
        );
        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/backend-api/codex/responses".into(),
                status: Some(200),
                request_body: req2,
                response_chunks: vec![resp2.as_bytes().to_vec()],
                prompt_refs: vec![p_ref],
                caller: codex_caller(),
                occurred_at_ms: 1_798_600_101_000,
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out2.turn_id.as_deref(), Some("seen-turn-cx-1"));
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
        let end = out2.recorder_pieces.last().unwrap();
        assert_eq!(end.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(end.data["pieceSeq"], 5);
        assert_eq!(end.data["pieceCount"], 5);
        assert!(state.active_turn_id.is_none());
    }

    #[test]
    fn keeps_outstanding_parallel_calls_dedups_repeated_done_and_ends_length_incomplete() {
        let adapter = CodexExchangeAdapter::new();
        let mut state = AdapterLaneState::default();

        // Duplicate output_item.done for call_a must emit only one event and one running piece.
        let req1 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [{ "role": "user", "content": "Run two tools" }]
        }))
        .unwrap();
        let resp1 = concat!(
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_a\",\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"a\\\"}\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_a\",\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"a\\\"}\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_b\",\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"b\\\"}\"}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\"}}\n\n",
        );
        let out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-par-1".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/backend-api/codex/responses".into(),
                status: Some(200),
                request_body: req1.clone(),
                response_chunks: vec![resp1.as_bytes().to_vec()],
                caller: codex_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out1.awaiting_tool_result);
        assert_eq!(
            out1.events
                .iter()
                .filter(|e| matches!(e.event, NormalizedEvent::ToolCall { .. }))
                .count(),
            2
        );
        assert_eq!(
            out1.recorder_pieces
                .iter()
                .filter(|p| p.kind == AgentUpdateKind::ToolCall)
                .count(),
            2
        );
        assert!(state.pending_tool_call_ids.contains("call_a"));
        assert!(state.pending_tool_call_ids.contains("call_b"));

        // Answering only call_a with response.completed must keep call_b pending (no TurnEnd).
        let req2 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [{ "type": "function_call_output", "call_id": "call_a", "output": "ok-a" }]
        }))
        .unwrap();
        let resp2 = "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\"}}\n\n";
        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-par-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/backend-api/codex/responses".into(),
                status: Some(200),
                request_body: req2,
                response_chunks: vec![resp2.as_bytes().to_vec()],
                caller: codex_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out2.awaiting_tool_result);
        assert!(!out2
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::TurnEnd));
        assert!(!state.pending_tool_call_ids.contains("call_a"));
        assert!(state.pending_tool_call_ids.contains("call_b"));

        // Answering call_b finishes the turn completely.
        let req3 = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "input": [{ "type": "function_call_output", "call_id": "call_b", "output": "ok-b" }]
        }))
        .unwrap();
        let out3 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-par-3".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/backend-api/codex/responses".into(),
                status: Some(200),
                request_body: req3,
                response_chunks: vec![resp2.as_bytes().to_vec()],
                caller: codex_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(!out3.awaiting_tool_result);
        assert!(!out3.incomplete);
        let end = out3.recorder_pieces.last().unwrap();
        assert_eq!(end.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(end.data["pieceCount"], end.data["pieceSeq"]);
        assert!(state.active_turn_id.is_none());

        // finish_reason=length with partial tool JSON must end incomplete with no pending IDs.
        let req_len = serde_json::to_vec(&json!({
            "model": "gpt-5.4",
            "messages": [{ "role": "user", "content": "Big command" }]
        }))
        .unwrap();
        let resp_len = "data: {\"id\":\"cmpl-len\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_cut\",\"function\":{\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\":\\\"trunc\"}}]},\"finish_reason\":\"length\"}]}\n\n";
        let out_len = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "cx-len".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1/chat/completions".into(),
                status: Some(200),
                request_body: req_len.clone(),
                response_chunks: vec![resp_len.as_bytes().to_vec()],
                caller: codex_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out_len.incomplete);
        assert!(!out_len.awaiting_tool_result);
        assert!(state.pending_tool_call_ids.is_empty());
        assert!(state.active_turn_id.is_none());
        let len_end = out_len.recorder_pieces.last().unwrap();
        assert_eq!(len_end.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(len_end.data["incomplete"], true);

        // Multi-choice both orders (length then stop; stop then length) and missing finish stay incomplete.
        for (ex_id, chunks) in [
            (
                "cx-mc-1",
                vec![
                    "data: {\"id\":\"mc1\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_mc1\",\"function\":{\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\"\"}}]},\"finish_reason\":\"length\"}]}\n\n".as_bytes().to_vec(),
                    "data: {\"id\":\"mc1\",\"choices\":[{\"index\":1,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n".as_bytes().to_vec(),
                ],
            ),
            (
                "cx-mc-2",
                vec![
                    "data: {\"id\":\"mc2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n".as_bytes().to_vec(),
                    "data: {\"id\":\"mc2\",\"choices\":[{\"index\":1,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_mc2\",\"function\":{\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\"\"}}]},\"finish_reason\":\"length\"}]}\n\n".as_bytes().to_vec(),
                ],
            ),
            (
                "cx-mc-eof",
                vec![
                    "data: {\"id\":\"mc3\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_mc3\",\"function\":{\"name\":\"shell\",\"arguments\":\"{\\\"cmd\\\"\"}}]}}]}\n\n".as_bytes().to_vec(),
                ],
            ),
        ] {
            let out = adapter.translate_exchange(
                &RawProxyExchange {
                    exchange_id: ex_id.into(),
                    attempt: 1,
                    method: "POST".into(),
                    path: "/v1/chat/completions".into(),
                    status: Some(200),
                    request_body: req_len.clone(),
                    response_chunks: chunks,
                    caller: codex_caller(),
                    ..Default::default()
                },
                &mut state,
            );
            assert!(out.incomplete, "{ex_id} must be incomplete");
            assert!(!out.awaiting_tool_result, "{ex_id} must not await tool");
            assert!(state.pending_tool_call_ids.is_empty(), "{ex_id} leaked pending");
            assert_eq!(out.recorder_pieces.last().unwrap().data["incomplete"], true);
        }

        // Non-success Responses statuses (queued, in_progress, cancelled, failed with usage).
        for status_val in ["queued", "in_progress", "cancelled", "failed"] {
            let body = serde_json::to_vec(&json!({
                "id": format!("resp_{status_val}"),
                "object": "response",
                "status": status_val,
                "model": "gpt-5.4",
                "error": if status_val == "failed" {
                    json!({ "code": "rate_limit", "message": "boom" })
                } else {
                    Value::Null
                },
                "output": [{
                    "type": "function_call",
                    "call_id": format!("fc_{status_val}"),
                    "name": "shell",
                    "arguments": "{}"
                }],
                "usage": { "input_tokens": 5, "output_tokens": 2 }
            }))
            .unwrap();
            let out = adapter.translate_exchange(
                &RawProxyExchange {
                    exchange_id: format!("cx-st-{status_val}"),
                    attempt: 1,
                    method: "POST".into(),
                    path: "/backend-api/codex/responses".into(),
                    status: Some(200),
                    request_body: req1.clone(),
                    response_chunks: vec![body],
                    caller: codex_caller(),
                    ..Default::default()
                },
                &mut state,
            );
            assert!(out.incomplete, "{status_val} must be incomplete");
            assert!(!out.awaiting_tool_result, "{status_val} must not await");
            assert!(state.pending_tool_call_ids.is_empty(), "{status_val} leaked pending");
            assert_eq!(out.recorder_pieces.last().unwrap().data["incomplete"], true);
            if status_val == "failed" {
                assert!(out.events.iter().any(|e| matches!(
                    &e.event,
                    NormalizedEvent::Error { error_kind: Some(k), .. } if k == "rate_limit"
                )));
                assert!(out
                    .events
                    .iter()
                    .any(|e| matches!(e.event, NormalizedEvent::Usage { .. })));
            }
        }
    }
}
