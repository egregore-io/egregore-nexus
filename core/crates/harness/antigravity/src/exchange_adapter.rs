//! Antigravity (`agy`) per-program [`ModelExchangeAdapter`] over Google Generative AI / Cloud Code.

use nexus_contracts::AgentUpdateKind;
use nexus_harness_core::wire::{
    derive_tool_role, detect_wire_format, error_kind_from_status, google_limits_from_headers,
    google_status_error_event, parse_google_response_chunks, parse_retry_after_ms, stamp_event,
    summarize_google_request, AdapterLaneState, ExchangeCaller, ModelExchangeAdapter,
    NormalizedEvent, NormalizedExchange, PromptOriginRef, RawProxyExchange, RequestKind,
    SeenRecorderPiece, WireFormat,
};
use serde_json::{json, Map, Value};

/// Translates Antigravity HTTP exchanges (Google `generateContent` / `streamGenerateContent`)
/// into normalized one-shape events and ordered `"seen"` recorder pieces.
#[derive(Debug, Default)]
pub struct AntigravityExchangeAdapter;

impl AntigravityExchangeAdapter {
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

impl ModelExchangeAdapter for AntigravityExchangeAdapter {
    fn program(&self) -> &'static str {
        "agy"
    }

    fn supports_wire_format(&self, format: WireFormat) -> bool {
        format == WireFormat::Google
    }

    fn translate_exchange(
        &self,
        exchange: &RawProxyExchange,
        state: &mut AdapterLaneState,
    ) -> NormalizedExchange {
        let format = detect_wire_format(&exchange.path);
        let mut caller: ExchangeCaller = exchange.caller.clone();
        if caller.program.trim().is_empty() {
            caller.program = "agy".to_string();
        }
        let is_google = format == WireFormat::Google;
        let req_json = serde_json::from_slice::<Value>(&exchange.request_body).ok();
        let req_summary = if is_google {
            req_json
                .as_ref()
                .and_then(|v| summarize_google_request(v, Some(&exchange.path)))
        } else {
            None
        };
        if is_google && req_summary.is_none() {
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

        let classification_kind = if is_google {
            RequestKind::Chat
        } else {
            RequestKind::Unknown
        };
        let classification_reason = if !is_google {
            "non_google_wire_format"
        } else if matched_prompt.is_some() {
            "matched_nexus_prompt"
        } else {
            "google_primary_chat"
        };

        let parsed = if is_google {
            parse_google_response_chunks(&exchange.response_chunks)
        } else {
            Default::default()
        };
        caller = caller.with_resolved_model(parsed.model.as_deref());

        let mut events = Vec::new();
        let mut recorder_pieces = Vec::new();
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
            if unmatched_tool_while_pending || unmatched_tool_idle {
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
                    stop_reason: parsed.finish_reason,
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

        for lim in google_limits_from_headers(&exchange.response_headers, exchange.occurred_at_ms) {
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
                        } else if !tr.id.is_empty() {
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
                        if !tr.name.is_empty() {
                            obj.insert("name".into(), json!(tr.name));
                        }
                        obj.insert(
                            "status".into(),
                            json!(if tr.is_error { "failed" } else { "completed" }),
                        );
                        obj.insert("result".into(), json!(tr.content));
                        obj.insert("isError".into(), json!(tr.is_error));
                        recorder_pieces.push(SeenRecorderPiece {
                            kind: AgentUpdateKind::ToolCall,
                            data: Value::Object(obj),
                        });
                    }
                } else if let Some(ref user_text) = summary.last_user_text {
                    let num = state.next_number();
                    events.push(stamp_event(
                        NormalizedEvent::Message {
                            role: "user".to_string(),
                            text: user_text.clone(),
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
                    if let Some(ref cid) = state.active_turn_client_message_id {
                        obj.insert("clientMessageId".into(), json!(cid));
                    }
                    recorder_pieces.push(SeenRecorderPiece {
                        kind: AgentUpdateKind::UserInput,
                        data: Value::Object(obj),
                    });
                }
            }
        }

        let finish_ok = parsed.has_primary_stop();

        let mut pending_text = String::new();
        let mut pending_thinking = String::new();
        let mut emitted_tool_call = false;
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
                            emitted_tool_call = true;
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
            let err_ev = google_status_error_event(status, &exchange.response_headers);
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
            || saw_invalid_tool_call_id
            || (classification_kind == RequestKind::Chat && !finish_ok);

        if !incomplete {
            for id in &emitted_tool_ids {
                state.pending_tool_call_ids.insert(id.clone());
            }
        }

        let awaiting_tool_result = classification_kind == RequestKind::Chat
            && !incomplete
            && (emitted_tool_call
                || (is_tool_continuation && !state.pending_tool_call_ids.is_empty()));

        if classification_kind == RequestKind::Chat {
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
            matched_prompt,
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
    use nexus_harness_core::wire::{prompt_text_sha256, ToolRole};

    fn agy_caller() -> ExchangeCaller {
        ExchangeCaller {
            program: "agy".into(),
            session: "s_agy".into(),
            agent: "agy-agent".into(),
            model: "unknown".into(),
            ..Default::default()
        }
    }

    #[test]
    fn stitches_antigravity_function_call_turn_with_tool_role_and_dedup() {
        let adapter = AntigravityExchangeAdapter::new();
        let mut state = AdapterLaneState::default();
        let req1 = serde_json::to_vec(&json!({
            "contents": [{ "role": "user", "parts": [{ "text": "List dir" }] }]
        }))
        .unwrap();
        let resp1 = format!(
            "data: {}\n\n",
            json!({
                "response": {
                    "modelVersion": "gemini-2.5-pro",
                    "candidates": [{
                        "content": {
                            "parts": [
                                { "thought": true, "text": "inspect" },
                                { "functionCall": { "id": "fc_1", "name": "run_command", "args": { "cmd": "ls" } } }
                            ]
                        },
                        "finishReason": "STOP"
                    }]
                }
            })
        );
        let out1 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-1".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req1,
                response_chunks: vec![resp1.into_bytes()],
                prompt_refs: vec![PromptOriginRef {
                    client_message_id: "cm_agy_1".into(),
                    text_sha256: prompt_text_sha256("List dir"),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out1.awaiting_tool_result);
        assert!(out1.events.iter().any(|e| matches!(
            &e.event,
            NormalizedEvent::ToolCall { role: Some(ToolRole::Shell), tool, .. } if tool == "run_command"
        )));

        let req_unrel = serde_json::to_vec(&json!({
            "contents": [{ "role": "user", "parts": [{ "functionResponse": { "id": "fc_other", "name": "run_command", "response": "x" } }] }]
        }))
        .unwrap();
        let out_unrel = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-unrel".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req_unrel,
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_unrel.request_kind, RequestKind::Unknown);
        assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-agy-1"));

        // Malformed request body, unusable generateContent shapes, replayed prompt_refs +
        // unrelated functionResponse (including whitespace-only text), and padded ID must all
        // leave fc_1 pending with zero output.
        for (ex_id, body, refs) in [
            ("agy-bad-json", b"{not-json".to_vec(), Vec::new()),
            ("agy-empty-obj", b"{}".to_vec(), Vec::new()),
            (
                "agy-bad-wrapper",
                serde_json::to_vec(&json!({ "request": "bad" })).unwrap(),
                Vec::new(),
            ),
            (
                "agy-empty-contents",
                serde_json::to_vec(&json!({ "contents": [] })).unwrap(),
                Vec::new(),
            ),
            (
                "agy-empty-parts",
                serde_json::to_vec(&json!({ "contents": [{ "role": "user", "parts": [] }] }))
                    .unwrap(),
                Vec::new(),
            ),
            (
                "agy-empty-part-obj",
                serde_json::to_vec(&json!({ "contents": [{ "role": "user", "parts": [{}] }] }))
                    .unwrap(),
                Vec::new(),
            ),
            (
                "agy-null-fr",
                serde_json::to_vec(&json!({ "contents": [{ "role": "user", "parts": [{ "functionResponse": null }] }] }))
                    .unwrap(),
                Vec::new(),
            ),
            (
                "agy-replay-unrel",
                serde_json::to_vec(&json!({
                    "contents": [
                        { "role": "user", "parts": [{ "text": "List dir" }] },
                        { "role": "user", "parts": [
                            { "functionResponse": { "id": "fc_other", "name": "run_command", "response": "x" } },
                            { "text": "   " }
                        ] }
                    ]
                }))
                .unwrap(),
                vec![PromptOriginRef {
                    client_message_id: "cm_agy_1".into(),
                    text_sha256: prompt_text_sha256("List dir"),
                    turn_origin: Some("operator".into()),
                    is_meta: false,
                    wakeup_source: None,
                }],
            ),
            (
                "agy-padded",
                serde_json::to_vec(&json!({
                    "contents": [{ "role": "user", "parts": [{ "functionResponse": { "id": " fc_1 ", "name": "run_command", "response": "x" } }] }]
                }))
                .unwrap(),
                Vec::new(),
            ),
        ] {
            let out = adapter.translate_exchange(
                &RawProxyExchange {
                    exchange_id: ex_id.into(),
                    attempt: 1,
                    method: "POST".into(),
                    path: "/v1internal:streamGenerateContent".into(),
                    status: Some(200),
                    request_body: body,
                    prompt_refs: refs,
                    caller: agy_caller(),
                    ..Default::default()
                },
                &mut state,
            );
            assert_eq!(out.request_kind, RequestKind::Unknown, "{ex_id}");
            assert!(out.events.is_empty(), "{ex_id}");
            assert!(out.recorder_pieces.is_empty(), "{ex_id}");
            assert_eq!(state.active_turn_id.as_deref(), Some("seen-turn-agy-1"), "{ex_id}");
            assert!(state.pending_tool_call_ids.contains("fc_1"), "{ex_id}");
        }

        let req2 = serde_json::to_vec(&json!({
            "contents": [
                { "role": "user", "parts": [{ "text": "List dir" }] },
                { "role": "user", "parts": [
                    { "functionResponse": { "id": "fc_1", "name": "run_command", "response": "README.md" } },
                    { "functionResponse": { "id": "fc_1", "name": "run_command", "response": "README.md" } }
                ]}
            ]
        }))
        .unwrap();
        let resp2 = format!(
            "data: {}\n\n",
            json!({
                "response": {
                    "modelVersion": "gemini-2.5-pro",
                    "candidates": [{
                        "content": { "parts": [{ "text": "README.md" }] },
                        "finishReason": "STOP"
                    }],
                    "usageMetadata": { "promptTokenCount": 50, "candidatesTokenCount": 5 }
                }
            })
        );
        let out2 = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req2,
                response_chunks: vec![resp2.into_bytes()],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out2.turn_id.as_deref(), Some("seen-turn-agy-1"));
        assert_eq!(
            out2.recorder_pieces
                .iter()
                .filter(|p| p.kind == AgentUpdateKind::ToolCall)
                .count(),
            1
        );
        let end = out2.recorder_pieces.last().unwrap();
        assert_eq!(end.kind, AgentUpdateKind::TurnEnd);
        assert_eq!(end.data["pieceCount"], end.data["pieceSeq"]);
        assert!(state.active_turn_id.is_none());

        // Blank-ID functionCall must be suppressed, mark incomplete, and leave no pending state.
        let req_blank = serde_json::to_vec(&json!({
            "contents": [{ "role": "user", "parts": [{ "text": "Run" }] }]
        }))
        .unwrap();
        let resp_blank = format!(
            "data: {}\n\n",
            json!({
                "response": {
                    "modelVersion": "gemini-2.5-pro",
                    "candidates": [{
                        "content": { "parts": [{ "functionCall": { "id": "   ", "name": "run_command", "args": {} } }] },
                        "finishReason": "STOP"
                    }]
                }
            })
        );
        let out_blank = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-blank".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req_blank,
                response_chunks: vec![resp_blank.into_bytes()],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out_blank.incomplete);
        assert!(!out_blank.awaiting_tool_result);
        assert!(state.active_turn_id.is_none());
        assert!(state.pending_tool_call_ids.is_empty());
        assert!(!out_blank
            .events
            .iter()
            .any(|e| matches!(e.event, NormalizedEvent::ToolCall { .. })));
        assert!(!out_blank
            .recorder_pieces
            .iter()
            .any(|p| p.kind == AgentUpdateKind::ToolCall));

        // Split A+B across consecutive functionResponse contents, exact A with text, and
        // multi-candidate index 0 MAX_TOKENS -> index 1 STOP.
        let req_ab = serde_json::to_vec(&json!({
            "contents": [{ "role": "user", "parts": [{ "text": "Two tools" }] }]
        }))
        .unwrap();
        let resp_ab = format!(
            "data: {}\n\n",
            json!({
                "response": {
                    "modelVersion": "gemini-2.5-pro",
                    "candidates": [{
                        "index": 0,
                        "content": { "parts": [
                            { "functionCall": { "id": "A", "name": "run_command", "args": { "cmd": "a" } } },
                            { "functionCall": { "id": "B", "name": "run_command", "args": { "cmd": "b" } } }
                        ] },
                        "finishReason": "STOP"
                    }]
                }
            })
        );
        let out_ab = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-ab".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req_ab,
                response_chunks: vec![resp_ab.into_bytes()],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert!(out_ab.awaiting_tool_result);
        assert!(state.pending_tool_call_ids.contains("A"));
        assert!(state.pending_tool_call_ids.contains("B"));

        let req_split_ab = serde_json::to_vec(&json!({
            "contents": [
                { "role": "user", "parts": [{ "text": "Two tools" }] },
                { "role": "user", "parts": [{ "functionResponse": { "id": "A", "name": "run_command", "response": "1" } }] },
                { "role": "user", "parts": [
                    { "functionResponse": { "id": "B", "name": "run_command", "response": { "error": "exit 1" } } },
                    { "text": "note" }
                ] }
            ]
        }))
        .unwrap();
        let resp_ab_done = format!(
            "data: {}\n\n",
            json!({
                "candidates": [{
                    "index": 0,
                    "content": { "parts": [{ "text": "both done" }] },
                    "finishReason": "STOP"
                }]
            })
        );
        let out_split = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-ab-2".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req_split_ab,
                response_chunks: vec![resp_ab_done.into_bytes()],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_split.turn_id.as_deref(), Some("seen-turn-agy-ab"));
        assert!(!out_split.incomplete);
        assert!(state.active_turn_id.is_none());
        let trs: Vec<_> = out_split
            .events
            .iter()
            .filter_map(|e| match &e.event {
                NormalizedEvent::ToolResult { id, content, is_error } => {
                    Some((id.as_str(), *is_error, content.clone()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(trs.len(), 2);
        assert_eq!((trs[0].0, trs[0].1), ("A", false));
        assert_eq!((trs[1].0, trs[1].1), ("B", true));
        assert!(trs[1].2.contains("exit 1"));
        let tr_pieces: Vec<_> = out_split
            .recorder_pieces
            .iter()
            .filter(|p| p.kind == AgentUpdateKind::ToolCall)
            .collect();
        assert_eq!(tr_pieces.len(), 2);
        assert_eq!(tr_pieces[0].data["status"], "completed");
        assert_eq!(tr_pieces[0].data["isError"], false);
        assert_eq!(tr_pieces[1].data["status"], "failed");
        assert_eq!(tr_pieces[1].data["isError"], true);

        // Exact A accompanied by nonblank text still attaches to A's turn.
        let req_a_txt = serde_json::to_vec(&json!({
            "contents": [{ "role": "user", "parts": [{ "text": "One tool" }] }]
        }))
        .unwrap();
        let resp_a_txt = format!(
            "data: {}\n\n",
            json!({
                "candidates": [{
                    "index": 0,
                    "content": { "parts": [{ "functionCall": { "id": "A_txt", "name": "run_command", "args": {} } }] },
                    "finishReason": "STOP"
                }]
            })
        );
        adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-at".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req_a_txt,
                response_chunks: vec![resp_a_txt.into_bytes()],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        let req_a_res_txt = serde_json::to_vec(&json!({
            "contents": [{
                "role": "user",
                "parts": [
                    { "functionResponse": { "id": "A_txt", "name": "run_command", "response": "ok" } },
                    { "text": "here is the result" }
                ]
            }]
        }))
        .unwrap();
        let resp_mc = concat!(
            "data: {\"candidates\":[{\"index\":0,\"content\":{\"parts\":[{\"text\":\"cut\"}]},\"finishReason\":\"MAX_TOKENS\"}]}\n\n",
            "data: {\"candidates\":[{\"index\":1,\"content\":{\"parts\":[{\"text\":\"alt\"}]},\"finishReason\":\"STOP\"}]}\n\n",
        );
        let out_mc = adapter.translate_exchange(
            &RawProxyExchange {
                exchange_id: "agy-mc".into(),
                attempt: 1,
                method: "POST".into(),
                path: "/v1internal:streamGenerateContent".into(),
                status: Some(200),
                request_body: req_a_res_txt,
                response_chunks: vec![resp_mc.as_bytes().to_vec()],
                caller: agy_caller(),
                ..Default::default()
            },
            &mut state,
        );
        assert_eq!(out_mc.turn_id.as_deref(), Some("seen-turn-agy-at"));
        assert!(out_mc.incomplete);
        assert!(!out_mc.awaiting_tool_result);
        assert!(state.active_turn_id.is_none());
    }
}
