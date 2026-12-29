//! Every agent update the Claude native codec can construct must pass Core's own
//! `nexus.processing/v1` output validation. The Gateway recorder wraps each live `agent.hook`
//! document as exactly this request (`event: "agent.output"`, no `purpose`) and rejects any
//! document that fails it, which pauses recording for the bound agent.

use nexus_contracts::processing::{
    ProcessingBinding, ProcessingDocument, ProcessingEvent, ProcessingProtocol, ProcessingRequest,
};
use nexus_contracts::AgentUpdateKind;
use nexus_harness_claude::native::codec::{
    compaction_event, text_event, text_event_with_item_id, tool_event, turn_boundary_event,
    user_input_event, ClaudeNativeAdapter, ClaudeNativeEvent, ClaudeProducerRecord,
};
use nexus_harness_claude::native::transcript::{
    ClaudeToolUpdate, CompactionMarker, CompactionPhase, TurnBoundary,
};
use serde_json::{json, Value};

/// Adding a compaction phase must add it here, so the sweep below keeps covering every phase.
fn all_compaction_phases() -> [CompactionPhase; 6] {
    let phases = [
        CompactionPhase::Pre,
        CompactionPhase::Post,
        CompactionPhase::Transcript,
        CompactionPhase::Boundary,
        CompactionPhase::CommandOutput,
        CompactionPhase::Summary,
    ];
    for phase in phases {
        match phase {
            CompactionPhase::Pre
            | CompactionPhase::Post
            | CompactionPhase::Transcript
            | CompactionPhase::Boundary
            | CompactionPhase::CommandOutput
            | CompactionPhase::Summary => {}
        }
    }
    phases
}

fn compaction_markers() -> Vec<CompactionMarker> {
    let mut markers = Vec::new();
    for phase in all_compaction_phases() {
        for (trigger, custom_instructions, summary) in [
            (None, None, None),
            (Some("manual"), Some("keep nexus notes"), None),
            (Some("auto"), None, Some("compacted conversation")),
        ] {
            markers.push(CompactionMarker {
                phase,
                trigger: trigger.map(str::to_owned),
                custom_instructions: custom_instructions.map(str::to_owned),
                summary: summary.map(str::to_owned),
                pre_tokens: None,
                post_tokens: None,
                duration_ms: None,
                at_ms: None,
            });
        }
    }
    markers
}

fn tool_updates() -> Vec<ClaudeToolUpdate> {
    let mut updates = Vec::new();
    for input in [None, Some(json!({ "file_path": "README.md" }))] {
        updates.push(ClaudeToolUpdate::Start {
            id: "toolu_read".into(),
            name: "Read".into(),
            input,
        });
    }
    for content in [None, Some("file body".to_owned())] {
        for is_error in [None, Some(false), Some(true)] {
            updates.push(ClaudeToolUpdate::Result {
                id: "toolu_read".into(),
                content: content.clone(),
                is_error,
            });
        }
    }
    updates
}

fn turn_boundaries() -> Vec<TurnBoundary> {
    let mut boundaries = Vec::new();
    for reason in [None, Some("end_turn".to_owned())] {
        boundaries.push(TurnBoundary::Stop {
            reason,
            last_assistant_message: Some("visible reply".into()),
            producer_turn_id: None,
        });
    }
    for (error, error_details) in [
        (None, None),
        (
            Some("rate_limit".to_owned()),
            Some(r#"{"retry_after_ms":1000}"#.to_owned()),
        ),
    ] {
        boundaries.push(TurnBoundary::StopFailure {
            error,
            error_details,
            last_assistant_message: None,
            producer_turn_id: None,
        });
    }
    boundaries.push(TurnBoundary::Interrupted {
        prompt_id: "p_interrupted".into(),
        producer_turn_id: None,
    });
    boundaries
}

/// Every public constructor in `native::codec` that yields a `ClaudeNativeEvent`, with the
/// option shapes each one can take.
fn every_codec_event() -> Vec<(String, ClaudeNativeEvent)> {
    let mut events = vec![
        ("text_event(text)".to_owned(), text_event("reply")),
        ("text_event(empty)".to_owned(), text_event("")),
        (
            "text_event_with_item_id(id)".to_owned(),
            text_event_with_item_id("reply", Some("msg_1")),
        ),
        (
            "text_event_with_item_id(blank)".to_owned(),
            text_event_with_item_id("reply", Some("   ")),
        ),
        (
            "text_event_with_item_id(none)".to_owned(),
            text_event_with_item_id("reply", None),
        ),
        (
            "user_input_event(prompt_id)".to_owned(),
            user_input_event("hello", Some("prompt-1")),
        ),
        (
            "user_input_event(no prompt_id)".to_owned(),
            user_input_event("hello", None),
        ),
        (
            "ClaudeProducerRecord::streamed_text".to_owned(),
            ClaudeProducerRecord::streamed_text("msg_1", "chunk")
                .event()
                .clone(),
        ),
        (
            "ClaudeProducerRecord::final_text".to_owned(),
            ClaudeProducerRecord::final_text("msg_1", "done")
                .event()
                .clone(),
        ),
    ];
    for update in tool_updates() {
        events.push((format!("tool_event({update:?})"), tool_event(&update)));
    }
    for boundary in turn_boundaries() {
        events.push((
            format!("turn_boundary_event({boundary:?})"),
            turn_boundary_event(&boundary),
        ));
    }
    for marker in compaction_markers() {
        events.push((
            format!("compaction_event({marker:?})"),
            compaction_event(&marker),
        ));
    }
    events
}

/// Core's validation of the exact request the Gateway builds from one live `agent.hook` frame.
fn validate_as_gateway_output(kind: AgentUpdateKind, data: &Value) -> Result<(), String> {
    let Value::Object(data) = data else {
        return Err(format!("data is not a JSON object: {data}"));
    };
    let request = ProcessingRequest {
        protocol: ProcessingProtocol::V1,
        request_id: "00000000-0000-4000-8000-000000000001".into(),
        invocation_id: "00000000-0000-4000-8000-000000000001".into(),
        generation: "nexus-pact-hook-v1".into(),
        event: ProcessingEvent::Output,
        binding: ProcessingBinding {
            agent_id: "a_claude".into(),
            runtime_id: "s_claude".into(),
            session_id: "s_claude".into(),
        },
        document: ProcessingDocument {
            kind,
            data: data.clone(),
            purpose: None,
        },
    };
    request.validate().map_err(|failure| format!("{failure:?}"))
}

#[test]
fn every_claude_codec_update_passes_core_processing_output_validation() {
    let failures: Vec<String> = every_codec_event()
        .into_iter()
        .filter_map(|(name, event)| {
            validate_as_gateway_output(event.kind, &event.data)
                .err()
                .map(|why| format!("{name}: kind={:?} data={} -> {why}", event.kind, event.data))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} Claude codec update(s) fail nexus.processing/v1 output validation:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn producer_records_decode_to_a_wire_kind_core_accepts() {
    let adapter = ClaudeNativeAdapter;
    for record in [
        ClaudeProducerRecord::streamed_text("msg_1", "chunk"),
        ClaudeProducerRecord::final_text("msg_1", "done"),
    ] {
        let decoded = adapter.decode_producer(&record);
        let kind: AgentUpdateKind = serde_json::from_value(json!(decoded.event.kind))
            .expect("decoded wire kind is a Core agent update kind");
        assert_eq!(kind, record.event().kind);
        assert_eq!(decoded.event.data["itemId"], "msg_1");
        validate_as_gateway_output(kind, &decoded.event.data)
            .expect("decoded producer record passes output validation");
    }
}

#[test]
fn text_event_with_item_id_omits_empty_ids_and_validates_under_processing_schema() {
    let with_id = text_event_with_item_id("hello", Some("msg_abc"));
    assert_eq!(with_id.kind, AgentUpdateKind::Text);
    assert_eq!(
        with_id.data,
        json!({ "text": "hello", "itemId": "msg_abc" })
    );
    validate_as_gateway_output(with_id.kind, &with_id.data)
        .expect("text_event_with_item_id with id passes nexus.processing/v1 validation");

    let trimmed = text_event_with_item_id("hello", Some("  msg_trim  "));
    assert_eq!(
        trimmed.data,
        json!({ "text": "hello", "itemId": "msg_trim" })
    );
    validate_as_gateway_output(trimmed.kind, &trimmed.data)
        .expect("trimmed itemId passes nexus.processing/v1 validation");

    for (label, event) in [
        ("none", text_event_with_item_id("hello", None)),
        ("empty", text_event_with_item_id("hello", Some(""))),
        (
            "whitespace",
            text_event_with_item_id("hello", Some(" \t\n ")),
        ),
        ("text_event", text_event("hello")),
    ] {
        assert_eq!(event.kind, AgentUpdateKind::Text, "{label}");
        assert_eq!(event.data, json!({ "text": "hello" }), "{label}");
        assert!(
            event.data.get("itemId").is_none(),
            "{label}: itemId must be omitted when missing or blank"
        );
        validate_as_gateway_output(event.kind, &event.data)
            .unwrap_or_else(|why| panic!("{label} failed nexus.processing/v1 validation: {why}"));
    }
}

#[test]
fn compaction_marker_carries_empty_text_and_keeps_its_status_fields() {
    let event = compaction_event(&CompactionMarker {
        phase: CompactionPhase::Post,
        trigger: Some("auto".into()),
        custom_instructions: Some("not forwarded".into()),
        summary: Some("compacted conversation".into()),
        pre_tokens: None,
        post_tokens: None,
        duration_ms: None,
        at_ms: None,
    });
    assert_eq!(event.kind, AgentUpdateKind::Thinking);
    // Empty text: renderers treat it as no reasoning delta, so the marker never shows as model
    // thinking and the summary is not duplicated into visible text.
    assert_eq!(
        event.data,
        json!({
            "text": "",
            "status": "compaction",
            "phase": "post",
            "trigger": "auto",
            "summary": "compacted conversation",
        })
    );
}
