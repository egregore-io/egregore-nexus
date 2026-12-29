use nexus_harness_core::{
    AcpMapping, CapabilitySupport, Harness, HarnessMode, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
};
use nexus_harness_opencode::hooks::{
    opencode_plugin_hook_record, sanitize_opencode_tool_metadata, OPENCODE_PLUGIN_LISTENER_EVENTS,
};
use nexus_harness_opencode::OpenCodeHarness;
use serde_json::json;

#[test]
fn opencode_headed_hook_capabilities_are_honest_and_standard_acp_only() {
    let caps = OpenCodeHarness.hook_capabilities(HarnessMode::Headed);
    assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
    assert_eq!(caps.harness, "opencode");
    assert_eq!(caps.mode, HarnessMode::Headed);
    assert_eq!(
        caps.vendor_version, None,
        "headed OpenCode uses the user-installed CLI and must not assert a pinned version"
    );

    for event in OPENCODE_PLUGIN_LISTENER_EVENTS {
        assert_eq!(
            caps.support_for(HookKind::Listener, event),
            CapabilitySupport::Native,
            "wired OpenCode plugin listener `{event}` must be declared Native"
        );
        assert_eq!(
            caps.acp_mapping_for(HookKind::Listener, event),
            AcpMapping::SessionUpdate
        );
    }

    // Approvals and questions are NOT intercepted by the OpenCode plugin bridge and must be
    // declared honestly as Unavailable (never fabricated Native/Emulated).
    for (event, expected_mapping) in [
        ("permission.asked", AcpMapping::SessionRequestPermission),
        ("question.asked", AcpMapping::ElicitationCreate),
    ] {
        match caps.support_for(HookKind::Request, event) {
            CapabilitySupport::Unavailable { reason } => {
                assert!(
                    !reason.trim().is_empty(),
                    "unavailable reason for {event} must be non-empty"
                );
            }
            other => panic!("expected Unavailable for OpenCode headed {event}, got {other:?}"),
        }
        assert_eq!(
            caps.acp_mapping_for(HookKind::Request, event),
            expected_mapping
        );
    }

    assert_eq!(
        caps.support_for(HookKind::Transformer, "message.part.updated"),
        CapabilitySupport::Impossible
    );
    assert!(!caps
        .support_for(HookKind::Gate, "tool.execute.before")
        .is_available());
    assert!(!caps
        .support_for(HookKind::Injector, "chat.message")
        .is_available());
    assert!(!caps
        .support_for(HookKind::LoopControl, "session.idle")
        .is_available());
    assert!(!caps
        .support_for(HookKind::ModelTransport, "model.selection")
        .is_available());
    assert!(!caps
        .support_for(HookKind::DelegatedExecution, "tool.execute")
        .is_available());

    // Undeclared capabilities fail closed to Unavailable.
    assert!(!caps
        .support_for(HookKind::Listener, "undeclared.event")
        .is_available());

    // Zero custom `_nexus/*` protocol methods anywhere in the matrix.
    for entry in &caps.entries {
        if let Some(method) = entry.acp_mapping.acp_method() {
            assert!(
                !method.starts_with("_nexus/"),
                "non-standard ACP method leaked: {method}"
            );
        }
    }
}

#[test]
fn opencode_headless_acp_capabilities_use_standard_acp_and_no_static_vendor_version() {
    let caps = OpenCodeHarness.hook_capabilities(HarnessMode::HeadlessAcp);
    assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
    assert_eq!(caps.harness, "opencode");
    assert_eq!(caps.mode, HarnessMode::HeadlessAcp);
    assert_eq!(
        caps.vendor_version, None,
        "HeadlessAcp runs a user-installed ACP bridge and must not assert a static CLI version"
    );

    assert_eq!(
        caps.support_for(HookKind::Request, "session/request_permission"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.acp_mapping_for(HookKind::Request, "session/request_permission"),
        AcpMapping::SessionRequestPermission
    );
    assert_eq!(
        caps.support_for(HookKind::Listener, "session/update"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.acp_mapping_for(HookKind::Listener, "session/update"),
        AcpMapping::SessionUpdate
    );
    assert!(!caps
        .support_for(HookKind::Request, "elicitation/create")
        .is_available());
    assert!(!caps
        .support_for(HookKind::Gate, "PreToolUse")
        .is_available());
    assert_eq!(
        caps.support_for(HookKind::Transformer, "session/update"),
        CapabilitySupport::Impossible
    );
}

#[test]
fn opencode_app_server_capabilities_are_unavailable() {
    let caps = OpenCodeHarness.hook_capabilities(HarnessMode::AppServer);
    assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
    assert_eq!(caps.harness, "opencode");
    assert_eq!(caps.mode, HarnessMode::AppServer);
    assert!(caps.entries.is_empty());
    assert!(!caps
        .support_for(HookKind::Listener, "turn.completed")
        .is_available());
}

#[test]
fn opencode_hook_record_builder_is_body_free_and_instance_scoped() {
    let sanitized = sanitize_opencode_tool_metadata(
        &json!({
            "id": "call_42",
            "tool": "bash",
            "title": "SECRET_TITLE_SHOULD_NOT_APPEAR",
            "status": "completed",
            "input": {"cmd": "SECRET_INPUT_SHOULD_NOT_APPEAR"},
            "content": "SECRET_OUTPUT_SHOULD_NOT_APPEAR",
            "error": "SECRET_ERROR_SHOULD_NOT_APPEAR",
        }),
        Some("ses_root_1"),
    );
    let encoded = serde_json::to_string(&sanitized).unwrap();
    assert_eq!(sanitized["nativeSessionId"], "ses_root_1");
    assert_eq!(sanitized["toolCallId"], "call_42");
    assert_eq!(sanitized["tool"], "bash");
    assert_eq!(sanitized["status"], "completed");
    assert!(!encoded.contains("SECRET_"));

    let rec_a = opencode_plugin_hook_record(
        "tool.call",
        "s_1",
        "s_1",
        "inst_a",
        1,
        1_700_000_000_000,
        sanitized.clone(),
    )
    .expect("wired event builds record");
    let rec_b = opencode_plugin_hook_record(
        "tool.call",
        "s_1",
        "s_1",
        "inst_b",
        1,
        1_700_000_000_000,
        sanitized,
    )
    .expect("second instance builds record");
    assert_ne!(
        rec_a.occurrence_id, rec_b.occurrence_id,
        "distinct bridge instances must never collide on occurrence_id"
    );
    assert!(
        opencode_plugin_hook_record(
            "message.part.delta",
            "s_1",
            "s_1",
            "inst_a",
            2,
            1_700_000_000_001,
            json!({"text": "delta"}),
        )
        .is_none(),
        "unwired streaming events must never produce hook records"
    );
}
