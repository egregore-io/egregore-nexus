use nexus_harness_claude::native::message_delta::parse_message_display_jsonl;
use nexus_harness_claude::native::transcript::{
    parse_transcript_jsonl, parse_transcript_line, ClaudeToolUpdate, CompactionPhase, TurnBoundary,
};
use serde_json::json;

fn response_usage_fixture() -> serde_json::Value {
    json!({"type":"assistant","isSidechain":false,"sessionId":"native-root","uuid":"block-one",
      "timestamp":"2026-09-15T00:00:00Z","message":{"type":"message","role":"assistant","id":"api-response",
      "model":"claude-native","stop_reason":"end_turn","usage":{"input_tokens":120,"output_tokens":30,
      "cache_read_input_tokens":80,"cache_creation_input_tokens":20,"output_tokens_details":{"thinking_tokens":12}}}})
}

#[test]
fn native_response_usage_preserves_separate_response_counters_not_block_totals() {
    use nexus_contracts::telemetry::{
        NativeTelemetryUpdate, NativeTelemetryValue, TokenUsageScope,
    };
    use nexus_harness_claude::native::model_reporting::parse_response_model;
    let mut row = response_usage_fixture();
    for input in [120, 120, 12, 0] {
        row["message"]["usage"]["input_tokens"] = json!(input);
        let record = parse_response_model(&row).unwrap();
        let NativeTelemetryUpdate::Usage {
            value: NativeTelemetryValue::Observed(usage),
            ..
        } = record.usage.unwrap().update("native-root", 10)
        else {
            panic!("native usage")
        };
        assert_eq!(usage.scope, TokenUsageScope::LastResponse);
        assert_eq!(usage.input_tokens.unwrap().get(), input);
        assert_eq!(usage.output_tokens.unwrap().get(), 30);
        assert_eq!(usage.cache_read_tokens.unwrap().get(), 80);
        assert_eq!(usage.cache_write_tokens.unwrap().get(), 20);
        assert_eq!(usage.reasoning_tokens.unwrap().get(), 12);
        assert!(
            usage.total_tokens.is_none()
                && usage.native_turn_id.is_none()
                && usage.reset_id.is_none()
                && usage.model.is_none()
        );
        assert!(
            usage.metadata.native_reported_at.is_none(),
            "content-block creation is not final usage time"
        );
    }
}

#[test]
fn native_response_usage_excludes_partial_aborted_synthetic_and_zeroed_compaction() {
    use nexus_harness_claude::native::model_reporting::parse_response_model;
    for (pointer, value) in [
        ("/message/stop_reason", json!(null)),
        ("/isAbortedMidStream", json!(true)),
        ("/isApiErrorMessage", json!(true)),
    ] {
        let mut row = response_usage_fixture();
        if pointer.starts_with("/message/") {
            row["message"]["stop_reason"] = value;
        } else {
            row[pointer.trim_start_matches('/')] = value;
        }
        assert!(
            parse_response_model(&row).unwrap().usage.is_none(),
            "{pointer}"
        );
    }
    let mut row = response_usage_fixture();
    for field in [
        "input_tokens",
        "output_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
    ] {
        row["message"]["usage"][field] = json!(0);
    }
    assert!(
        parse_response_model(&row).unwrap().usage.is_none(),
        "compaction zeros main fields but can retain thinking"
    );
    row["message"]["model"] = json!("<synthetic>");
    assert!(parse_response_model(&row).is_none());
    row = response_usage_fixture();
    row["isSidechain"] = json!(true);
    assert!(parse_response_model(&row).is_none());
}

#[test]
fn native_response_usage_rejects_malformed_and_unsafe_without_salvaging_partial_counters() {
    use nexus_contracts::telemetry::{NativeTelemetryUpdate, NativeTelemetryValue};
    use nexus_harness_claude::native::model_reporting::parse_response_model;
    for bad in [
        json!(-1),
        json!(0.5),
        json!("120"),
        json!(9007199254740992_u64),
        json!(null),
    ] {
        let mut row = response_usage_fixture();
        row["message"]["usage"]["input_tokens"] = bad;
        assert!(matches!(
            parse_response_model(&row)
                .unwrap()
                .usage
                .unwrap()
                .update("native-root", 10),
            NativeTelemetryUpdate::Usage {
                value: NativeTelemetryValue::Invalid,
                ..
            }
        ));
    }
    let mut row = response_usage_fixture();
    row["message"]["usage"]
        .as_object_mut()
        .unwrap()
        .remove("output_tokens_details");
    let NativeTelemetryUpdate::Usage {
        value: NativeTelemetryValue::Observed(usage),
        ..
    } = parse_response_model(&row)
        .unwrap()
        .usage
        .unwrap()
        .update("native-root", 10)
    else {
        panic!("optional reasoning")
    };
    assert!(usage.reasoning_tokens.is_none());
}

#[test]
fn message_display_records_produce_text_deltas_in_order() {
    let jsonl = [
        r#"{"event":"MessageDisplay","payload":{"session_id":"claude-s","transcript_path":"/tmp/t.jsonl","hook_event_name":"MessageDisplay","prompt_id":"prompt-1","turn_id":"turn-1","message_id":"msg-1","index":0,"delta":"Hel","final":false}}"#,
        r#"{"hook_event_name":"MessageDisplay","session_id":"claude-s","prompt_id":"prompt-1","turn_id":"turn-1","message_id":"msg-1","index":1,"delta":"lo","final":true}"#,
    ]
    .join("\n");

    let deltas = parse_message_display_jsonl(&jsonl);

    assert_eq!(deltas.len(), 2);
    assert_eq!(deltas[0].session_id.as_deref(), Some("claude-s"));
    assert_eq!(deltas[0].transcript_path.as_deref(), Some("/tmp/t.jsonl"));
    assert_eq!(deltas[0].turn_id.as_deref(), Some("turn-1"));
    assert_eq!(deltas[0].prompt_id.as_deref(), Some("prompt-1"));
    assert_eq!(deltas[0].message_id.as_deref(), Some("msg-1"));
    assert_eq!(deltas[0].index, Some(0));
    assert_eq!(deltas[0].delta, "Hel");
    assert!(!deltas[0].final_chunk);
    assert_eq!(deltas[1].index, Some(1));
    assert_eq!(deltas[1].delta, "lo");
    assert!(deltas[1].final_chunk);
}

#[test]
fn message_display_parser_accepts_pretty_wrapped_object_stream() {
    let jsonl = r#"
{
  "event": "MessageDisplay",
  "payload": {
    "session_id": "claude-s",
    "hook_event_name": "MessageDisplay",
    "turn_id": "turn-1",
    "message_id": "msg-1",
    "index": 0,
    "final": false,
    "delta": "Hel"
  }
}
{
  "event": "MessageDisplay",
  "payload": {
    "session_id": "claude-s",
    "hook_event_name": "MessageDisplay",
    "turn_id": "turn-1",
    "message_id": "msg-1",
    "index": 1,
    "final": true,
    "delta": "lo"
  }
}
"#;

    let deltas = parse_message_display_jsonl(jsonl);

    assert_eq!(deltas.len(), 2);
    assert_eq!(deltas[0].delta, "Hel");
    assert_eq!(deltas[1].delta, "lo");
    assert!(deltas[1].final_chunk);
}

#[test]
fn message_display_parser_stops_before_partial_trailing_object() {
    let jsonl = r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"done"}}{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","delta":"partial"#;

    let deltas = parse_message_display_jsonl(jsonl);

    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].delta, "done");
}

#[test]
fn message_display_parser_skips_non_delta_records() {
    let jsonl = [
        r#"{"event":"Stop","payload":{"hook_event_name":"Stop","delta":"ignored"}}"#,
        "not-json",
        r#"{"event":"MessageDisplay","payload":{"hook_event_name":"MessageDisplay","index":0}}"#,
    ]
    .join("\n");

    let deltas = parse_message_display_jsonl(&jsonl);

    assert!(deltas.is_empty());
}

#[test]
fn transcript_parser_accepts_pretty_wrapped_hook_object_stream() {
    let jsonl = r#"
{
  "event": "Stop",
  "payload": {
    "session_id": "claude-s",
    "transcript_path": "/tmp/claude-s.jsonl",
    "hook_event_name": "Stop",
    "reason": "end_turn"
  }
}
"#;

    let records = parse_transcript_jsonl(jsonl);

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].session_id.as_deref(), Some("claude-s"));
    assert_eq!(
        records[0].transcript_path.as_deref(),
        Some("/tmp/claude-s.jsonl")
    );
    assert_eq!(
        records[0].boundary,
        Some(TurnBoundary::Stop {
            reason: Some("end_turn".into()),
            last_assistant_message: None,
            producer_turn_id: None,
        })
    );
}

#[test]
fn user_prompt_submit_records_recover_prompt_text() {
    let record = parse_transcript_line(
        r#"{"event":"UserPromptSubmit","payload":{"session_id":"claude-s","transcript_path":"/tmp/claude-s.jsonl","hook_event_name":"UserPromptSubmit","prompt_id":"p_123","prompt":"hello from web"}}"#,
    )
    .unwrap();

    assert_eq!(record.session_id.as_deref(), Some("claude-s"));
    assert_eq!(
        record.transcript_path.as_deref(),
        Some("/tmp/claude-s.jsonl")
    );
    let prompt = record.user_prompt.unwrap();
    assert_eq!(prompt.prompt_id.as_deref(), Some("p_123"));
    assert_eq!(prompt.text, "hello from web");
}

#[test]
fn transcript_records_recover_session_id_and_assistant_text() {
    let mode = r#"{"type":"mode","mode":"normal","sessionId":"claude-session"}"#;
    let assistant = r#"{"type":"assistant","sessionId":"claude-session","message":{"id":"msg-a","role":"assistant","content":[{"type":"thinking","thinking":"hidden"},{"type":"text","text":"first"},{"type":"text","text":" second"}],"stop_reason":"end_turn"}}"#;

    let records = parse_transcript_jsonl(&format!("{mode}\n{assistant}"));

    assert_eq!(records[0].session_id.as_deref(), Some("claude-session"));
    assert!(records[0].assistant_text.is_empty());
    assert_eq!(records[1].session_id.as_deref(), Some("claude-session"));
    assert_eq!(records[1].assistant_message_id.as_deref(), Some("msg-a"));
    assert_eq!(records[1].assistant_text.len(), 2);
    assert_eq!(
        records[1].assistant_text[0].message_id.as_deref(),
        Some("msg-a")
    );
    assert_eq!(records[1].assistant_text[0].text, "first");
    assert_eq!(records[1].assistant_text[1].text, " second");
    assert_eq!(
        records[1].boundary,
        Some(TurnBoundary::Stop {
            reason: Some("end_turn".into()),
            last_assistant_message: None,
            producer_turn_id: None,
        })
    );
}

#[test]
fn transcript_thinking_only_record_preserves_model_message_identity() {
    let record = parse_transcript_line(
        r#"{"type":"assistant","uuid":"row-thinking","message":{"id":"msg-model","role":"assistant","content":[{"type":"thinking","thinking":"hidden"}],"stop_reason":"end_turn"}}"#,
    )
    .unwrap();

    assert_eq!(record.assistant_message_id.as_deref(), Some("msg-model"));
    assert!(record.assistant_text.is_empty());
    assert!(record.boundary.is_some());
}

#[test]
fn transcript_records_recover_tool_use_and_result_updates() {
    let assistant = r#"{"type":"assistant","sessionId":"claude-session","message":{"id":"msg-a","role":"assistant","content":[{"type":"tool_use","id":"toolu_123","name":"Read","input":{"file_path":"README.md"}}]}}"#;
    let user = r#"{"type":"user","sessionId":"claude-session","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_123","content":"README contents"}]}}"#;

    let records = parse_transcript_jsonl(&format!("{assistant}\n{user}"));

    assert_eq!(
        records[0].tool_updates,
        vec![ClaudeToolUpdate::Start {
            id: "toolu_123".into(),
            name: "Read".into(),
            input: Some(json!({ "file_path": "README.md" })),
        }]
    );
    assert_eq!(
        records[1].tool_updates,
        vec![ClaudeToolUpdate::Result {
            id: "toolu_123".into(),
            content: Some("README contents".into()),
            is_error: None,
        }]
    );
}

#[test]
fn hook_records_recover_pre_and_post_tool_use_updates() {
    let pre = parse_transcript_line(
        r#"{"event":"PreToolUse","payload":{"hook_event_name":"PreToolUse","session_id":"claude-s","tool_use_id":"toolu_edit","tool_name":"Edit","tool_input":{"file_path":"README.md"}}}"#,
    )
    .unwrap();
    let post = parse_transcript_line(
        r#"{"hook_event_name":"PostToolUse","session_id":"claude-s","toolUseId":"toolu_edit","status":"failed","error":"permission denied"}"#,
    )
    .unwrap();

    assert_eq!(
        pre.tool_updates,
        vec![ClaudeToolUpdate::Start {
            id: "toolu_edit".into(),
            name: "Edit".into(),
            input: Some(json!({ "file_path": "README.md" })),
        }]
    );
    assert_eq!(
        post.tool_updates,
        vec![ClaudeToolUpdate::Result {
            id: "toolu_edit".into(),
            content: None,
            is_error: Some(true),
        }]
    );
}

#[test]
fn stop_hook_records_recover_turn_boundary() {
    let record = parse_transcript_line(
        r#"{"event":"Stop","payload":{"session_id":"claude-s","hook_event_name":"Stop","last_assistant_message":"done"}}"#,
    )
    .unwrap();

    assert_eq!(record.session_id.as_deref(), Some("claude-s"));
    assert_eq!(
        record.boundary,
        Some(TurnBoundary::Stop {
            reason: None,
            last_assistant_message: Some("done".into()),
            producer_turn_id: None,
        })
    );
}

#[test]
fn stop_failure_hook_records_recover_failed_boundary() {
    let record = parse_transcript_line(
        r#"{"hook_event_name":"StopFailure","session_id":"claude-s","error":"rate_limit","error_details":{"retry_after_ms":1000},"last_assistant_message":"partial"}"#,
    )
    .unwrap();

    assert_eq!(record.session_id.as_deref(), Some("claude-s"));
    assert_eq!(
        record.boundary,
        Some(TurnBoundary::StopFailure {
            error: Some("rate_limit".into()),
            error_details: Some(r#"{"retry_after_ms":1000}"#.into()),
            last_assistant_message: Some("partial".into()),
            producer_turn_id: None,
        })
    );
}

#[test]
fn compaction_hook_records_recover_markers() {
    let pre = parse_transcript_line(
        r#"{"event":"PreCompact","payload":{"session_id":"claude-s","hook_event_name":"PreCompact","trigger":"manual","custom_instructions":"keep nexus notes"}}"#,
    )
    .unwrap();
    let post = parse_transcript_line(
        r#"{"hook_event_name":"PostCompact","session_id":"claude-s","trigger":"auto","compact_summary":"summary text"}"#,
    )
    .unwrap();

    let pre_marker = pre.compaction.unwrap();
    assert_eq!(pre_marker.phase, CompactionPhase::Pre);
    assert_eq!(pre_marker.trigger.as_deref(), Some("manual"));
    assert_eq!(
        pre_marker.custom_instructions.as_deref(),
        Some("keep nexus notes")
    );
    assert_eq!(pre_marker.summary, None);

    let post_marker = post.compaction.unwrap();
    assert_eq!(post_marker.phase, CompactionPhase::Post);
    assert_eq!(post_marker.trigger.as_deref(), Some("auto"));
    assert_eq!(post_marker.summary.as_deref(), Some("summary text"));
}

#[test]
fn transcript_summary_record_recovers_compaction_marker() {
    let record = parse_transcript_line(
        r#"{"type":"summary","sessionId":"claude-s","summary":"compacted conversation"}"#,
    )
    .unwrap();

    assert_eq!(record.session_id.as_deref(), Some("claude-s"));
    let marker = record.compaction.unwrap();
    assert_eq!(marker.phase, CompactionPhase::Transcript);
    assert_eq!(marker.summary.as_deref(), Some("compacted conversation"));
}
#[test]
fn response_model_retains_native_identity_time_and_thinking_only_evidence() {
    use nexus_contracts::model_report::{ModelEvidenceField, ModelEvidenceValue};
    use nexus_harness_claude::native::model_reporting::{parse_response_model, profile};
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../nexus/tests/fixtures/model_reporting/native.json"
    ))
    .unwrap();
    let mut raw = fixture["rows"]["claude.headed"]["events"][0]["payload"].clone();
    for content in [
        serde_json::json!([]),
        serde_json::json!([{"type":"thinking","thinking":"private"}]),
    ] {
        raw["message"]["content"] = content;
        let record = parse_response_model(&raw).expect("native root assistant model");
        let update = record.update(1);
        assert_eq!(update.field, ModelEvidenceField::ResponseReported);
        assert_eq!(update.native_session_id, "native-root");
        let ModelEvidenceValue::Observed(observation) = update.value else {
            panic!("observed native response")
        };
        assert_eq!(observation.model_id, "fixture-response-model");
        assert_eq!(
            observation.native_message_id.as_deref(),
            Some("fixture-response")
        );
        assert_eq!(observation.native_reported_at, Some(1788912000000));
        assert_eq!(observation.observed_at, 1);
        assert!(observation.provider_id.is_none());
        assert!(observation.native_turn_id.is_none());
    }
    assert_eq!(
        profile().response_reported(),
        nexus_contracts::ModelEvidenceCapability::Supported
    );
    assert_eq!(
        profile().configured(),
        nexus_contracts::ModelEvidenceCapability::Supported
    );
}

#[test]
fn response_model_excludes_child_synthetic_and_conflicting_native_identity() {
    use nexus_harness_claude::native::model_reporting::parse_response_model;
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../nexus/tests/fixtures/model_reporting/native.json"
    ))
    .unwrap();
    let root = fixture["rows"]["claude.headed"]["events"][0]["payload"].clone();
    assert!(parse_response_model(&root).is_some());
    assert!(
        parse_response_model(&fixture["rows"]["claude.headed"]["events"][1]["payload"]).is_none()
    );
    for (path, value) in [
        ("/isSidechain", serde_json::json!(true)),
        ("/isSidechain", serde_json::Value::Null),
        ("/message/model", serde_json::json!("<synthetic>")),
        ("/message/id", serde_json::json!(" ")),
        ("/message/role", serde_json::json!("user")),
    ] {
        let mut raw = root.clone();
        *raw.pointer_mut(path).unwrap() = value;
        assert!(parse_response_model(&raw).is_none(), "reject {path}");
    }
    let mut raw = root;
    raw["session_id"] = serde_json::json!("foreign");
    assert!(parse_response_model(&raw).is_none());
}

#[test]
fn response_model_distinguishes_missing_malformed_and_opaque_model() {
    use nexus_contracts::model_report::ModelEvidenceValue;
    use nexus_harness_claude::native::model_reporting::parse_response_model;
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../nexus/tests/fixtures/model_reporting/native.json"
    ))
    .unwrap();
    let mut raw = fixture["rows"]["claude.headed"]["events"][0]["payload"].clone();
    raw["message"].as_object_mut().unwrap().remove("model");
    assert!(matches!(
        parse_response_model(&raw).unwrap().update(1).value,
        ModelEvidenceValue::Unknown(_)
    ));
    for invalid in [
        serde_json::Value::Null,
        serde_json::json!(" "),
        serde_json::json!(3),
    ] {
        raw["message"]["model"] = invalid;
        assert!(matches!(
            parse_response_model(&raw).unwrap().update(1).value,
            ModelEvidenceValue::Invalid(_)
        ));
    }
    raw["message"]["model"] = serde_json::json!("opaque/unlisted model");
    raw.as_object_mut().unwrap().remove("timestamp");
    let ModelEvidenceValue::Observed(observation) =
        parse_response_model(&raw).unwrap().update(1).value
    else {
        panic!("opaque")
    };
    assert_eq!(observation.model_id, "opaque/unlisted model");
    assert!(observation.native_reported_at.is_none());
    raw["timestamp"] = serde_json::json!("not a native timestamp");
    assert!(matches!(
        parse_response_model(&raw).unwrap().update(1).value,
        ModelEvidenceValue::Invalid(_)
    ));
}

#[test]
fn post_model_switch_correlates_only_explicit_user_selections() {
    use nexus_harness_claude::native::transcript::parse_hook_record;
    for (source, expected) in [
        ("command", true),
        ("picker", true),
        ("auto", false),
        ("resume", false),
    ] {
        let hook = parse_hook_record(
            &serde_json::json!({"event":"PostModelSwitch","payload":{
                "hook_event_name":"PostModelSwitch","session_id":"root","source":source,
                "requested_model":"opus","to_model":"resolved-opaque-id"
            }}),
            25,
        );
        assert_eq!(hook.model_switch.is_some(), expected);
    }
}

#[test]
fn overflowed_composer_masks_quoted_dialogs_and_preserves_native_queue() {
    use nexus_harness_claude::native::input_recovery::{blocking_dialog, native_queue_entries};

    let screen = "\
❯ queued task
  ⎿  Queued · ctrl+enter to send now

✶ Caramelizing…
─── ↑ 4 more ───────────────────────────────────────────────────
  do you want to proceed?
  ❯ 1. Yes
    2. No
────────────────────────────────────────────────────────────────
  ⏵⏵ bypass permissions on (shift+tab to cycle)";

    assert_eq!(blocking_dialog(screen), None);
    assert_eq!(native_queue_entries(screen), vec!["queued task"]);

    let real_dialog_below_overflow = format!("{screen}\nEnter to select");
    assert!(blocking_dialog(&real_dialog_below_overflow).is_some());
}

/// T-1008 / T-984: Claude Code's request snapshots in the transcript are not conversation. A blob
/// written after a compaction repeats the last reply with no id; it must not parse as a reply,
/// tool call or prompt, while the real records around it still do.
#[test]
fn api_request_snapshot_records_are_not_conversation() {
    let reply = "The scan is running in the background.";
    let jsonl = [
        json!({"type": "assistant", "sessionId": "owned", "isSidechain": false,
            "message": {"type": "message", "role": "assistant", "id": "msg_real",
                "content": [{"type": "text", "text": reply}]}}),
        json!({"type": "api-request-shape", "timestamp": "2026-12-04T16:15:32.258Z"}),
        json!({"type": "api-request-blob", "sessionId": "owned", "hash": "h1",
            "message": {"role": "user", "content": "This session is being continued from a previous conversation."}}),
        json!({"type": "api-request-blob", "sessionId": "owned", "hash": "h2",
            "message": {"role": "assistant", "content": [
                {"type": "text", "text": reply},
                {"type": "tool_use", "id": "toolu_old", "name": "Bash", "input": {"command": "du"}}]}}),
        json!({"type": "api-request-blob", "sessionId": "owned", "hash": "h3",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_old", "content": "ok"}]}}),
        json!({"type": "api-request", "sessionId": "owned", "timestamp": "2026-12-04T16:15:32.258Z"}),
        json!({"type": "assistant", "sessionId": "owned", "isSidechain": false,
            "message": {"type": "message", "role": "assistant", "id": "msg_next",
                "content": [{"type": "text", "text": "New reply."}]}}),
    ]
    .iter()
    .map(|value| value.to_string())
    .collect::<Vec<_>>()
    .join("\n");

    let records = parse_transcript_jsonl(&jsonl);
    let texts: Vec<(Option<String>, String)> = records
        .iter()
        .flat_map(|record| record.assistant_text.iter())
        .map(|text| (text.message_id.clone(), text.text.clone()))
        .collect();
    assert_eq!(
        texts,
        vec![
            (Some("msg_real".to_owned()), reply.to_owned()),
            (Some("msg_next".to_owned()), "New reply.".to_owned()),
        ]
    );
    assert!(records.iter().all(|record| record.tool_updates.is_empty()));
    assert!(records.iter().all(|record| record.user_prompt.is_none()));
    for line in jsonl.lines().filter(|line| line.contains("\"api-request")) {
        assert!(parse_transcript_line(line).is_none(), "{line}");
    }
    // The same snapshot wrapped as a payload is refused too.
    let wrapped = json!({"payload": {"type": "api-request-blob",
        "message": {"role": "assistant", "content": [{"type": "text", "text": reply}]}}});
    assert!(parse_transcript_line(&wrapped.to_string()).is_none());
}

#[test]
fn titled_composer_top_border_masks_reply_dialog_markers_and_preserves_native_queue() {
    use nexus_harness_claude::native::input_recovery::{
        blocking_dialog, is_queue_edit_hint, native_queue_entries,
    };
    use nexus_harness_claude::native::model_catalog::{command_surface, CommandSurface};

    // Exact Claude Code 2.1.334 named-session layout: session title painted inside top border,
    // with the assistant reply above containing a DIALOG_MARKERS phrase ("permission request").
    let idle_titled_screen = "\
  2. Ask @Plank to run ls /home/operator/Downloads/temp. It should run, and any permission request should appear in Lens.
  3. Optional: ! nexus switch Plank --headed

✽ Crunched for 7s · done 10:35 AM
────────────────────────────────────────────────────────── Egregore lens (2) ──
❯ 
───────────────────────────────────────────────────────────────────────────────
  ⏵⏵ bypass permissions on (shift+tab to cycle)";

    assert_eq!(
        blocking_dialog(idle_titled_screen),
        None,
        "reply prose above a live titled Claude composer must not trigger blocking_dialog"
    );
    assert_eq!(
        command_surface(idle_titled_screen),
        CommandSurface::EmptyComposer
    );

    // Real dialog chrome BELOW the titled composer must still block.
    let real_dialog_below = format!("{idle_titled_screen}\nEnter to select");
    assert!(blocking_dialog(&real_dialog_below).is_some());

    // Mid-turn queued prompt directly above a titled composer top border must be detected by
    // native_queue_entries and is_queue_edit_hint must classify the queue-edit hint as empty.
    let queued_titled_screen = "\
❯ so the steps if plank is dead?
  ⎿  Queued · ctrl+enter to send now

✶ Caramelizing…
────────────────────────────────────────────────────────── Egregore lens (2) ──
❯ Press up to edit queued messages
────────────────────────────────────────────────── esc to interrupt ───────────
  ⏵⏵ bypass permissions on (shift+tab to cycle)";

    assert_eq!(
        blocking_dialog(queued_titled_screen),
        None,
        "mid-turn queued prompt above titled composer must not trigger blocking_dialog"
    );
    assert_eq!(
        native_queue_entries(queued_titled_screen),
        vec!["so the steps if plank is dead?"]
    );
    assert!(is_queue_edit_hint(queued_titled_screen, 5, 6));
}

#[test]
fn is_composer_top_border_accepts_rules_and_titles_only() {
    use nexus_harness_claude::native::input_recovery::is_composer_top_border;

    assert!(is_composer_top_border("────────"));
    assert!(is_composer_top_border(
        "────────────────────────────────────────────────────────── Egregore lens (2) ──"
    ));
    assert!(is_composer_top_border("────── my session ──"));

    // Rejects overflow borders, malformed rules, boxed tables, prompt glyphs, and dialog headers.
    assert!(!is_composer_top_border("─── ↑ 3 more ───"));
    assert!(!is_composer_top_border("────────Egregore──"));
    assert!(!is_composer_top_border("──────── Egregore"));
    assert!(!is_composer_top_border("─── x ──"));
    assert!(!is_composer_top_border("────── │ title │ ──"));
    assert!(!is_composer_top_border("────── ❯ hi ──"));
    assert!(!is_composer_top_border("────── Permission request ──"));
}

#[test]
fn unwrap_pasted_content_and_transcript_queue_state() {
    use nexus_harness_claude::native::transcript::{
        transcript_queue_operation, unwrap_claude_pasted_content, ClaudeTranscriptQueueState,
        TranscriptQueueOperationKind,
    };
    use serde_json::json;

    // 1. Pasted content unwrapping (whole wrapper + embedded + passthrough)
    assert_eq!(
        unwrap_claude_pasted_content(
            "<pasted_content id=\"b8cf\">\n<nexus-batch>hi</nexus-batch>\n</pasted_content id=\"b8cf\">"
        ),
        "<nexus-batch>hi</nexus-batch>"
    );
    assert_eq!(
        unwrap_claude_pasted_content(
            "prefix <pasted_content id=\"a1\">\nmid\n</pasted_content id=\"a1\"> suffix"
        ),
        "prefix mid suffix"
    );
    assert_eq!(unwrap_claude_pasted_content("plain text"), "plain text");

    // 2. Parsing queue-operation records (sidechains ignored)
    let enq = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "s1",
        "content": "<pasted_content id=\"x1\">\nhello\n</pasted_content id=\"x1\">"
    }))
    .expect("enqueue parsed");
    assert_eq!(enq.kind, TranscriptQueueOperationKind::Enqueue);
    assert!(transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "isSidechain": true,
        "content": "sidechain"
    }))
    .is_none());

    // 3. State machine: unbound -> None, bind -> seed tail + dedup by end_offset
    let mut state = ClaudeTranscriptQueueState::default();
    assert_eq!(state.entries(), None);

    let tmp_dir = std::env::temp_dir().join(format!(
        "t1165-2a-parser-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let path = tmp_dir.join("transcript.jsonl");
    let line1 = json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "s1",
        "content": "<task-notification>\n<task-id>bg1</task-id>\n</task-notification>"
    });
    let line2 = json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "sessionId": "s1",
        "content": "<pasted_content id=\"x1\">\nseeded prompt\n</pasted_content id=\"x1\">"
    });
    let seeded_text = format!("{line1}\n{line2}\n");
    std::fs::write(&path, &seeded_text).unwrap();

    state.bind_source(&path, Some("fid_1"), seeded_text.len() as u64);
    assert_eq!(state.entries(), Some(vec!["seeded prompt".to_string()]));

    // P1-1: Dequeue must pop the internal <task-notification> FIFO slot ahead of "seeded prompt",
    // leaving "seeded prompt" intact until a second Dequeue or reconcile consumes it!
    let mut deq_internal = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "dequeue",
        "sessionId": "s1"
    }))
    .unwrap();
    deq_internal.end_offset = seeded_text.len() as u64 + 10;
    state.apply_operation(&deq_internal);
    assert_eq!(
        state.entries(),
        Some(vec!["seeded prompt".to_string()]),
        "dequeue of leading <task-notification> must not pop the user prompt behind it"
    );

    // Re-applying seeded record at its exact end_offset must be deduplicated (no duplicate).
    let mut dup_op = transcript_queue_operation(&line2).unwrap();
    dup_op.end_offset = seeded_text.len() as u64;
    assert!(!state.apply_operation(&dup_op));
    assert_eq!(state.entries(), Some(vec!["seeded prompt".to_string()]));

    // Non-matching remove must NOT drop an unrelated live entry.
    let mut unrelated_rm = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "remove",
        "content": "some older entry"
    }))
    .unwrap();
    unrelated_rm.end_offset = seeded_text.len() as u64 + 50;
    state.apply_operation(&unrelated_rm);
    assert_eq!(state.entries(), Some(vec!["seeded prompt".to_string()]));

    // User row reconciliation clears matching entry even without remove/dequeue.
    state.reconcile_user_input(
        "<pasted_content id=\"x1\">\nseeded prompt\n</pasted_content id=\"x1\">",
    );
    assert_eq!(state.entries(), Some(Vec::new()));

    // P1-1: Remove of an internal <task-notification> removes that slot without disturbing a
    // user prompt queued behind it.
    let mut enq_notif = transcript_queue_operation(&line1).unwrap();
    enq_notif.end_offset = seeded_text.len() as u64 + 60;
    assert!(!state.apply_operation(&enq_notif));
    let mut enq_user = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "content": "after notif"
    }))
    .unwrap();
    enq_user.end_offset = seeded_text.len() as u64 + 80;
    assert!(state.apply_operation(&enq_user));
    let mut rm_notif = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "remove",
        "content": "<task-notification>\n<task-id>bg1</task-id>\n</task-notification>"
    }))
    .unwrap();
    rm_notif.end_offset = seeded_text.len() as u64 + 90;
    state.apply_operation(&rm_notif);
    assert_eq!(state.entries(), Some(vec!["after notif".to_string()]));

    // Rotation resets tracked queue state cleanly.
    let mut enq2 = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "content": "before rotation"
    }))
    .unwrap();
    enq2.end_offset = seeded_text.len() as u64 + 100;
    assert!(state.apply_operation(&enq2));
    assert_eq!(
        state.entries(),
        Some(vec![
            "after notif".to_string(),
            "before rotation".to_string()
        ])
    );

    let path2 = tmp_dir.join("transcript-rotated.jsonl");
    std::fs::write(&path2, "").unwrap();
    assert!(!state.bind_source(&path2, Some("fid_2"), 0));
    assert_eq!(state.entries(), Some(Vec::new()));

    // P1-2a: Missing/NotFound transcript (`file_id = None`) unbinds so cold-boot screen fallback stays active.
    assert!(!state.bind_source(&tmp_dir.join("missing.jsonl"), None, 0));
    assert_eq!(state.entries(), None);

    // P1-2b + P2-1: Same-`file_id` in-place truncation (`file_len < last_end_offset`) resets watermark
    // and re-seeds / accepts lower-offset ops, returning `true` when visible entries are seeded.
    let seeded_after_trunc = format!("{line2}\n");
    std::fs::write(&path2, &seeded_after_trunc).unwrap();
    assert!(state.bind_source(&path2, Some("fid_2"), seeded_after_trunc.len() as u64));
    assert_eq!(state.entries(), Some(vec!["seeded prompt".to_string()]));

    // Advance watermark to 1000, then truncate file in-place to 0 bytes with same fid_2.
    let mut high_op = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "dequeue"
    }))
    .unwrap();
    high_op.end_offset = 1000;
    state.apply_operation(&high_op);
    assert_eq!(state.entries(), Some(Vec::new()));

    std::fs::write(&path2, "").unwrap();
    assert!(!state.bind_source(&path2, Some("fid_2"), 0));
    let mut low_op = transcript_queue_operation(&json!({
        "type": "queue-operation",
        "operation": "enqueue",
        "content": "post-truncation prompt"
    }))
    .unwrap();
    low_op.end_offset = 42;
    assert!(state.apply_operation(&low_op));
    assert_eq!(
        state.entries(),
        Some(vec!["post-truncation prompt".to_string()])
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn claude_ctrl_x_ctrl_s_queued_chrome_recognized() {
    let screen = "\
────────────────────────────────────────
❯ ALPHA_SHOULD_NOT_RUN
  ⎿  Queued · ctrl+x ctrl+s to send now
────────────────────────────────────────
❯
────────────────────────────────────────
  Press up to edit queued messages
";
    let entries = nexus_harness_claude::native::input_recovery::native_queue_entries(screen);
    assert_eq!(
        entries,
        vec!["ALPHA_SHOULD_NOT_RUN".to_string()],
        "Claude v2.1.334 ctrl+x ctrl+s queued chrome must be recognized by native_queue_entries"
    );
}

#[test]
fn queued_status_parses_ctrl_x_ctrl_s_and_legacy_ctrl_enter_strictly() {
    use nexus_harness_claude::native::input_recovery::{
        is_queue_edit_hint, native_queue_entries, QUEUED_STATUS, QUEUED_STATUS_LEGACY,
        QUEUE_EDIT_HINT,
    };

    assert_eq!(QUEUED_STATUS, "⎿  Queued · ctrl+x ctrl+s to send now");
    assert_eq!(QUEUED_STATUS_LEGACY, "⎿  Queued · ctrl+enter to send now");

    let modern_queued_screen = format!(
        "\
 ▐▛███▛█   Claude Code v2.1.334

❯ running tool turn

❯ queued prompt A
  {QUEUED_STATUS}

✶ Caramelizing…
  ⎿ \u{a0}Tip: Start small, ask Claude for a plan, and check its edits

────────────────────────────────────────────────────────────────
❯\u{a0}{QUEUE_EDIT_HINT}
────────────────────────────────────────────────────────────────
  ⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt"
    );
    assert_eq!(
        native_queue_entries(&modern_queued_screen),
        vec!["queued prompt A"]
    );
    let modern_queued_lines: Vec<&str> = modern_queued_screen.lines().collect();
    let prompt_idx = modern_queued_lines
        .iter()
        .position(|line| line.starts_with("❯\u{a0}Press"))
        .unwrap();
    assert!(is_queue_edit_hint(
        &modern_queued_screen,
        prompt_idx,
        prompt_idx + 1
    ));

    // Legacy v2.1.328 and mixed queues + todo activity chrome continue to parse.
    let screen_mixed = format!(
        "\
❯ first legacy
  {QUEUED_STATUS_LEGACY}
❯ second v21334
  {QUEUED_STATUS}

✶ Caramelizing… (esc to interrupt · ctrl+t to hide todos)
  ⎿  ☐ Check build
     ☒ Write tests

────────────────────────────────────────────────────────────────
❯\u{a0}{QUEUE_EDIT_HINT}
────────────────────────────────────────────────────────────────
  ⏵⏵ bypass permissions on (shift+tab to cycle) · esc to interrupt"
    );
    assert_eq!(
        native_queue_entries(&screen_mixed),
        vec!["first legacy", "second v21334"]
    );
    let lines_mixed: Vec<&str> = screen_mixed.lines().collect();
    let prompt_mixed = lines_mixed
        .iter()
        .position(|line| line.starts_with("❯\u{a0}Press"))
        .unwrap();
    assert!(is_queue_edit_hint(
        &screen_mixed,
        prompt_mixed,
        prompt_mixed + 1
    ));

    // Negative controls: arbitrary prose, missing ⎿ chrome, or non-matching shortcut must NOT match.
    for non_chrome in [
        "❯ fake\n  Queued · ctrl+x ctrl+s to send now\n────────\n❯ \n────────",
        "❯ fake\n  ● Queued · ctrl+x ctrl+s to send now\n────────\n❯ \n────────",
        "❯ fake\n  ⎿  Queued · alt+enter to send now\n────────\n❯ \n────────",
        "❯ fake\n  ⎿  Queued · ctrl+x ctrl+s to send later\n────────\n❯ \n────────",
        "● Quoted transcript:\n❯ quoted\n  ⎿  Queued · ctrl+x ctrl+s to send now\n● reply\n────────\n❯ \n────────",
        "❯ orphan without composer\n  ⎿  Queued · ctrl+x ctrl+s to send now",
    ] {
        assert!(
            native_queue_entries(non_chrome).is_empty(),
            "non-chrome input must not parse as native queue: {non_chrome}"
        );
    }
}
