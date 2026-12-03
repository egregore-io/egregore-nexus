use nexus_harness_codex::app_server::protocol::method;
use nexus_harness_codex::{
    codex_notification_to_hook_record, CodexHarness, CODEX_APP_SERVER_APPROVAL_EVENTS,
    CODEX_APP_SERVER_LISTENER_EVENTS, CODEX_PINNED_VENDOR_VERSION,
};
use nexus_harness_core::{
    AcpMapping, CapabilitySupport, Harness, HarnessMode, HookKind, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::json;

#[test]
fn codex_headed_and_app_server_capabilities_are_honest_and_standard_acp_only() {
    for mode in [HarnessMode::Headed, HarnessMode::AppServer] {
        let caps = CodexHarness.hook_capabilities(mode);
        assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(caps.harness, "codex");
        assert_eq!(caps.mode, mode);
        assert_eq!(
            caps.vendor_version.as_deref(),
            Some(CODEX_PINNED_VENDOR_VERSION)
        );
        assert!(!caps.entries.is_empty());

        // Every mapping across the matrix must be standard ACP v1 or None (never `_nexus/*`).
        for entry in &caps.entries {
            if let Some(acp_method) = entry.acp_mapping.acp_method() {
                assert!(
                    !acp_method.starts_with("_nexus/"),
                    "custom ACP method forbidden: {acp_method}"
                );
                assert!(
                    matches!(
                        acp_method,
                        "session/request_permission" | "elicitation/create" | "session/update"
                    ),
                    "unexpected ACP v1 method: {acp_method}"
                );
            }
        }

        // Wired coarse lifecycle listeners are declared Native -> session/update.
        for event in CODEX_APP_SERVER_LISTENER_EVENTS {
            assert_eq!(
                caps.support_for(HookKind::Listener, event),
                CapabilitySupport::Native,
                "{mode:?}: listener {event} must be Native"
            );
            assert_eq!(
                caps.acp_mapping_for(HookKind::Listener, event),
                AcpMapping::SessionUpdate
            );
        }

        // Wired operator approval requests are declared Native -> session/request_permission.
        for event in CODEX_APP_SERVER_APPROVAL_EVENTS {
            assert_eq!(
                caps.support_for(HookKind::Request, event),
                CapabilitySupport::Native,
                "{mode:?}: approval {event} must be Native"
            );
            assert_eq!(
                caps.acp_mapping_for(HookKind::Request, event),
                AcpMapping::SessionRequestPermission
            );
        }

        // Synchronous requestUserInput elicitation is declared Native -> elicitation/create.
        assert_eq!(
            caps.support_for(HookKind::Request, method::TOOL_REQUEST_USER_INPUT),
            CapabilitySupport::Native
        );
        assert_eq!(
            caps.acp_mapping_for(HookKind::Request, method::TOOL_REQUEST_USER_INPUT),
            AcpMapping::ElicitationCreate
        );

        // Unwired or impossible surfaces are declared honestly (never aspirational Native).
        assert!(matches!(
            caps.support_for(HookKind::Request, "mcpServer/elicitation/request"),
            CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
        ));
        assert_eq!(
            caps.acp_mapping_for(HookKind::Request, "mcpServer/elicitation/request"),
            AcpMapping::ElicitationCreate
        );
        assert!(matches!(
            caps.support_for(HookKind::Gate, "PreToolUse"),
            CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
        ));
        assert!(matches!(
            caps.support_for(HookKind::Injector, "turn/start"),
            CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
        ));
        assert_eq!(
            caps.support_for(HookKind::Transformer, "item/completed"),
            CapabilitySupport::Impossible
        );
        assert!(matches!(
            caps.support_for(HookKind::LoopControl, "turn/completed"),
            CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
        ));
        assert!(matches!(
            caps.support_for(HookKind::ModelTransport, "model/list"),
            CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
        ));
        assert!(matches!(
            caps.support_for(HookKind::DelegatedExecution, "dynamicToolCall"),
            CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
        ));

        // Undeclared capabilities default to Unavailable with AcpMapping::None.
        assert!(!caps
            .support_for(HookKind::Listener, "item/agentMessage/delta")
            .is_available());
        assert_eq!(
            caps.acp_mapping_for(HookKind::Listener, "item/agentMessage/delta"),
            AcpMapping::None
        );
    }
}

#[test]
fn codex_headless_acp_capabilities_declare_native_acp_v1_and_honest_gaps() {
    let caps = CodexHarness.hook_capabilities(HarnessMode::HeadlessAcp);
    assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
    assert_eq!(caps.harness, "codex");
    assert_eq!(caps.mode, HarnessMode::HeadlessAcp);
    assert_eq!(
        caps.vendor_version, None,
        "codex-acp must not inherit the app-server CLI baseline without independent provenance"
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

    // Headless ACP engine does not wire elicitation/create or PreToolUse yet.
    assert!(matches!(
        caps.support_for(HookKind::Request, "elicitation/create"),
        CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
    ));
    assert!(matches!(
        caps.support_for(HookKind::Gate, "PreToolUse"),
        CapabilitySupport::Unavailable { ref reason } if !reason.is_empty()
    ));
    assert_eq!(
        caps.support_for(HookKind::Transformer, "session/update"),
        CapabilitySupport::Impossible
    );
    for entry in &caps.entries {
        if let Some(acp_method) = entry.acp_mapping.acp_method() {
            assert!(!acp_method.starts_with("_nexus/"));
        }
    }
}

#[test]
fn codex_notification_listener_adapter_is_strictly_body_free() {
    let fixtures = [
        (
            method::THREAD_STARTED,
            json!({
                "thread": {
                    "id": "th-main",
                    "preview": "SECRET_PREVIEW_BODY_001"
                }
            }),
            1u64,
        ),
        (
            method::TURN_STARTED,
            json!({
                "threadId": "th-main",
                "turn": {
                    "id": "turn-1",
                    "input": [{"type": "text", "text": "SECRET_PROMPT_BODY_002"}]
                }
            }),
            2u64,
        ),
        (
            method::THREAD_COMPACTED,
            json!({
                "threadId": "th-main",
                "turnId": "turn-1",
                "summary": "SECRET_SUMMARY_BODY_003"
            }),
            3u64,
        ),
        (
            method::TURN_COMPLETED,
            json!({
                "threadId": "th-main",
                "turn": {
                    "id": "turn-1",
                    "status": "completed",
                    "text": "SECRET_RESPONSE_BODY_004"
                }
            }),
            4u64,
        ),
        (
            method::TURN_FAILED,
            json!({
                "threadId": "th-main",
                "turnId": "turn-2",
                "willRetry": false,
                "error": {
                    "message": "SECRET_ERROR_TOKEN_005"
                }
            }),
            5u64,
        ),
    ];

    for (expected_event, params, seq) in fixtures {
        let record = codex_notification_to_hook_record(
            expected_event,
            &params,
            "s_canonical_codex",
            "s_canonical_codex",
            "inc-1",
            seq,
            1_700_000_000_000 + seq,
        )
        .unwrap_or_else(|| panic!("expected hook record for {expected_event}"));

        assert_eq!(record.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(record.harness, "codex");
        assert_eq!(record.mode, HarnessMode::AppServer);
        assert_eq!(record.kind, HookKind::Listener);
        assert_eq!(record.event, expected_event);
        assert_eq!(record.session_id, "s_canonical_codex");
        assert_eq!(record.runtime_id, "s_canonical_codex");
        assert_eq!(record.acp_mapping, AcpMapping::SessionUpdate);
        assert_eq!(record.payload["threadId"], "th-main");

        let serialized = serde_json::to_string(&record).expect("serialize record");
        for forbidden in [
            "SECRET_PREVIEW_BODY_001",
            "SECRET_PROMPT_BODY_002",
            "SECRET_SUMMARY_BODY_003",
            "SECRET_RESPONSE_BODY_004",
            "SECRET_ERROR_TOKEN_005",
        ] {
            assert!(
                !serialized.contains(forbidden),
                "Codex listener record leaked secret body '{forbidden}': {serialized}"
            );
        }
    }

    // Streaming deltas and non-lifecycle methods must never produce listener hook records.
    assert!(codex_notification_to_hook_record(
        method::AGENT_MESSAGE_DELTA,
        &json!({ "threadId": "th-main", "itemId": "i-1", "delta": "hello" }),
        "s_canonical_codex",
        "s_canonical_codex",
        "inc-1",
        6,
        1_700_000_000_006,
    )
    .is_none());
    assert!(codex_notification_to_hook_record(
        "item/completed",
        &json!({ "threadId": "th-main", "item": { "id": "i-1", "type": "agentMessage" } }),
        "s_canonical_codex",
        "s_canonical_codex",
        "inc-1",
        7,
        1_700_000_000_007,
    )
    .is_none());
}

#[test]
fn codex_headed_keeps_vendor_baseline_while_headless_acp_reports_none() {
    let headed = CodexHarness.hook_capabilities(HarnessMode::Headed);
    let headless = CodexHarness.hook_capabilities(HarnessMode::HeadlessAcp);
    assert_eq!(
        headed.vendor_version.as_deref(),
        Some(CODEX_PINNED_VENDOR_VERSION)
    );
    assert_eq!(headless.vendor_version, None);
}

#[test]
fn codex_notification_listener_distinguishes_incarnations_and_preserves_provenance() {
    let params = json!({
        "threadId": "th-main",
        "turnId": "turn-42",
        "itemId": "item-99",
    });
    let first = codex_notification_to_hook_record(
        method::TURN_STARTED,
        &params,
        "s_same_sid",
        "s_same_sid",
        "gen-100-1",
        1,
        1_700_000_000_010,
    )
    .expect("first incarnation record");
    let second = codex_notification_to_hook_record(
        method::TURN_STARTED,
        &params,
        "s_same_sid",
        "s_same_sid",
        "gen-100-2",
        1,
        1_700_000_000_020,
    )
    .expect("second incarnation record");

    assert_ne!(
        first.occurrence_id, second.occurrence_id,
        "distinct forwarder incarnations for the same SID and seq must never collide"
    );
    for rec in [&first, &second] {
        assert_eq!(rec.payload["threadId"], "th-main");
        assert_eq!(rec.payload["turnId"], "turn-42");
        assert_eq!(rec.payload["itemId"], "item-99");
    }
}
