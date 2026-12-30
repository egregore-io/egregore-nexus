//! Real public producer translations must cross the local processing seam unchanged.
use nexus_contracts::processing::{resolve_processing_result, ProcessingRequest};
use nexus_harness_claude::native::{
    codec::{tool_event, turn_boundary_event},
    transcript::{ClaudeToolUpdate, TurnBoundary},
};
use nexus_harness_codex::app_server::{method, translate_codex};
use serde_json::{json, Value};

fn preserves(kind: nexus_contracts::AgentUpdateKind, data: Value) {
    let original = json!({"kind":kind,"data":data});
    let request: ProcessingRequest = serde_json::from_value(json!({
        "protocol":"nexus.processing/v1","requestId":"attempt_1","invocationId":"work_1",
        "generation":"program_sha256_fixture","event":"agent.output",
        "binding":{"agentId":"a_fixture","runtimeId":"r_fixture","sessionId":"s_fixture"},
        "document":original
    }))
    .unwrap();
    request.validate().unwrap();
    assert_eq!(
        serde_json::to_value(resolve_processing_result(&request, None).unwrap().document).unwrap(),
        original
    );
    assert_eq!(serde_json::to_value(request.document).unwrap(), original);
}

#[test]
fn codex_public_plan_delta_is_text_without_fabricated_entries() {
    let event = translate_codex(method::PLAN_DELTA, &json!({"delta":""})).unwrap();
    assert_eq!(event.data, json!({"text":""}));
    preserves(event.kind, event.data);
}

#[test]
fn codex_public_command_delta_preserves_missing_tool_and_empty_id_fallback() {
    for params in [json!({"itemId":"tool1","delta":""}), json!({"delta":""})] {
        let event = translate_codex(method::COMMAND_OUTPUT_DELTA, &params).unwrap();
        assert_eq!(
            event.data,
            json!({
                "id": params["itemId"].as_str().unwrap_or(""),
                "tool": "shell",
                "title": "commandExecution",
                "kind": "commandExecution",
                "status": "in_progress",
                "output": ""
            })
        );
        preserves(event.kind, event.data);
    }
}

#[test]
fn claude_public_tool_result_preserves_empty_or_absent_content_without_tool() {
    for content in [Some(String::new()), None] {
        for is_error in [Some(false), Some(true), None] {
            let event = tool_event(&ClaudeToolUpdate::Result {
                id: "tool1".into(),
                content: content.clone(),
                is_error,
            });
            assert!(!event.data.as_object().unwrap().contains_key("tool"));
            assert_eq!(
                event.data["status"],
                if is_error == Some(true) {
                    "failed"
                } else {
                    "completed"
                }
            );
            assert_eq!(
                event.data.as_object().unwrap().contains_key("content"),
                content.is_some()
            );
            if content.is_some() {
                assert_eq!(event.data["content"], "");
            }
            preserves(event.kind, event.data);
        }
    }
}

#[test]
fn claude_public_turn_boundaries_preserve_null_reason_and_failure_evidence() {
    let stop = turn_boundary_event(&TurnBoundary::Stop {
        reason: None,
        last_assistant_message: None,
        producer_turn_id: None,
    });
    assert_eq!(stop.data, json!({"reason":null}));
    preserves(stop.kind, stop.data);
    let failed = turn_boundary_event(&TurnBoundary::StopFailure {
        error: Some("rate_limit".into()),
        error_details: None,
        last_assistant_message: None,
        producer_turn_id: None,
    });
    assert_eq!(
        failed.data,
        json!({"status":"failed","error":"rate_limit","errorDetails":null})
    );
    preserves(failed.kind, failed.data);
}
