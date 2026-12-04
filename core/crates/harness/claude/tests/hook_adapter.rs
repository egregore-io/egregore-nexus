use nexus_harness_claude::native::hook_adapter::{
    claude_hook_record_to_harness_record, CLAUDE_PINNED_VENDOR_VERSION,
};
use nexus_harness_claude::native::hooks::HOOK_EVENTS;
use nexus_harness_claude::native::transcript::parse_hook_record;
use nexus_harness_claude::ClaudeHarness;
use nexus_harness_core::{
    AcpMapping, CapabilitySupport, Harness, HarnessMode, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::json;

#[test]
fn claude_headed_capabilities_match_verified_seven_hooks_and_honest_gaps() {
    let caps = ClaudeHarness.hook_capabilities(HarnessMode::Headed);
    assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
    assert_eq!(caps.harness, "claude");
    assert_eq!(
        caps.vendor_version.as_deref(),
        Some(CLAUDE_PINNED_VENDOR_VERSION)
    );

    for event in HOOK_EVENTS {
        assert_eq!(
            caps.support_for(HookKind::Listener, event),
            CapabilitySupport::Native,
            "configured Claude event {event} must be declared Native listener"
        );
        assert_eq!(
            caps.acp_mapping_for(HookKind::Listener, event),
            AcpMapping::SessionUpdate
        );
    }

    // Practical trap from harness-adapters-sizing.md: Notification and PreToolUse gate are NOT wired.
    assert!(!caps
        .support_for(HookKind::Listener, "Notification")
        .is_available());
    assert!(!caps
        .support_for(HookKind::Gate, "PreToolUse")
        .is_available());

    // Synchronous request hooks (PermissionRequest, Elicitation) are Native in Slice 2C.
    assert_eq!(
        caps.support_for(HookKind::Request, "PermissionRequest"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.acp_mapping_for(HookKind::Request, "PermissionRequest"),
        AcpMapping::SessionRequestPermission
    );
    assert_eq!(
        caps.support_for(HookKind::Request, "Elicitation"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.acp_mapping_for(HookKind::Request, "Elicitation"),
        AcpMapping::ElicitationCreate
    );

    // SessionStart identity guard IS native; PostToolUse transform via JSONL is Impossible.
    assert_eq!(
        caps.support_for(HookKind::Gate, "SessionStart"),
        CapabilitySupport::Native
    );
    assert_eq!(
        caps.support_for(HookKind::Transformer, "PostToolUse"),
        CapabilitySupport::Impossible
    );
}

#[test]
fn claude_headless_acp_capabilities_declare_native_standard_acp_permissions() {
    let caps = ClaudeHarness.hook_capabilities(HarnessMode::HeadlessAcp);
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

    // Claude has no app-server mode.
    let app_server = ClaudeHarness.hook_capabilities(HarnessMode::AppServer);
    assert!(app_server.entries.is_empty());
}

#[test]
fn claude_hook_record_adapter_translates_all_seven_events_and_strips_raw_prompt_body() {
    let fixtures = [
        (
            "SessionStart",
            json!({"event": "SessionStart", "payload": {"session_id": "cs-1"}}),
            100u64,
        ),
        (
            "Stop",
            json!({"event": "Stop", "payload": {"session_id": "cs-1", "stop_hook_active": false}}),
            200u64,
        ),
        (
            "StopFailure",
            json!({"event": "StopFailure", "payload": {"session_id": "cs-1"}}),
            300u64,
        ),
        (
            "UserPromptSubmit",
            json!({
                "event": "UserPromptSubmit",
                "payload": {
                    "session_id": "cs-1",
                    "prompt_id": "p-9",
                    "prompt": "SECRET_PROMPT_SENTINEL_XYZ"
                }
            }),
            400u64,
        ),
        (
            "PreCompact",
            json!({"event": "PreCompact", "payload": {"session_id": "cs-1"}}),
            500u64,
        ),
        (
            "PostModelSwitch",
            json!({
                "event": "PostModelSwitch",
                "payload": {
                    "session_id": "cs-1",
                    "source": "command",
                    "requested_model": "sonnet",
                    "to_model": "claude-sonnet-4-6"
                }
            }),
            600u64,
        ),
        (
            "MessageDisplay",
            json!({"event": "MessageDisplay", "payload": {"session_id": "cs-1"}}),
            700u64,
        ),
    ];

    for (expected_event, raw, offset) in fixtures {
        let parsed = parse_hook_record(&raw, offset);
        let record = claude_hook_record_to_harness_record(&parsed, "rt-claude-1", 1_700_000_000)
            .unwrap_or_else(|| panic!("expected record for {expected_event}"));
        assert_eq!(record.harness, "claude");
        assert_eq!(record.mode, HarnessMode::Headed);
        assert_eq!(record.kind, HookKind::Listener);
        assert_eq!(record.event, expected_event);
        assert_eq!(record.session_id, "cs-1");
        assert_eq!(record.runtime_id, "rt-claude-1");
        assert_eq!(record.acp_mapping, AcpMapping::SessionUpdate);
        assert!(record.occurrence_id.contains(&offset.to_string()));

        let serialized = serde_json::to_string(&record).expect("serialize record");
        assert!(
            !serialized.contains("SECRET_PROMPT_SENTINEL_XYZ"),
            "hook metadata must not leak raw prompt body"
        );
    }

    // Unwired event must return None (fail-closed).
    let unwired = parse_hook_record(
        &json!({"event": "Notification", "payload": {"session_id": "cs-1"}}),
        800,
    );
    assert!(claude_hook_record_to_harness_record(&unwired, "rt-claude-1", 1_700_000_000).is_none());
}
