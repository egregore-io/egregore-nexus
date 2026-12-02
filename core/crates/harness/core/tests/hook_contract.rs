use std::sync::{
    atomic::{AtomicU64, Ordering},
    Mutex,
};

use async_trait::async_trait;
use nexus_harness_core::{
    AcpMapping, DecisionCancelReason, DecisionLifecycleState, GenericHarness, Harness,
    HarnessHookRecord, HarnessMode, HookBaseKind, HookKind, HookPortError, HookRecordPort,
    OneShotPermissionResponder, PermissionDecisionOutcome, PermissionOptionKindSpec,
    PermissionOptionSpec, PermissionRequestRecord, RecordReceipt, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::json;

fn sample_request() -> PermissionRequestRecord {
    PermissionRequestRecord {
        request_id: "req-42".to_string(),
        session_id: "sess-1".to_string(),
        runtime_id: "rt-1".to_string(),
        harness: "claude".to_string(),
        mode: HarnessMode::HeadlessAcp,
        tool_call_id: "tool-call-7".to_string(),
        tool_title: Some("SECRET_SENTINEL_TITLE_999 run rm -rf".to_string()),
        options: vec![
            PermissionOptionSpec {
                option_id: "allow-once".to_string(),
                name: "Allow once".to_string(),
                kind: PermissionOptionKindSpec::AllowOnce,
            },
            PermissionOptionSpec {
                option_id: "reject-once".to_string(),
                name: "Reject".to_string(),
                kind: PermissionOptionKindSpec::RejectOnce,
            },
        ],
        deadline_ms: Some(300_000),
        raw_input: None,
    }
}

#[test]
fn permission_request_record_handles_optional_and_legacy_integer_deadlines() {
    let mut untimed = sample_request();
    untimed.deadline_ms = None;
    let wire = serde_json::to_value(&untimed).unwrap();
    assert!(wire.get("deadlineMs").is_none());
    let decoded_untimed: PermissionRequestRecord = serde_json::from_value(wire).unwrap();
    assert_eq!(decoded_untimed.deadline_ms, None);

    let legacy_json = json!({
        "requestId": "req-legacy",
        "sessionId": "sess-1",
        "runtimeId": "rt-1",
        "harness": "claude",
        "mode": "headless_acp",
        "toolCallId": "tc-1",
        "toolTitle": null,
        "options": [],
        "deadlineMs": 25000
    });
    let decoded_legacy: PermissionRequestRecord = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(decoded_legacy.deadline_ms, Some(25_000));
}

#[test]
fn generic_harness_defaults_to_unavailable_with_zero_side_effects() {
    let harness = GenericHarness::new("future", "future-cli");
    for mode in [HarnessMode::Headed, HarnessMode::AppServer] {
        let caps = harness.hook_capabilities(mode);
        assert_eq!(caps.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(caps.harness, "future");
        assert_eq!(caps.mode, mode);
        assert!(caps.entries.is_empty());
        assert!(!caps
            .support_for(HookKind::Request, "session/request_permission")
            .is_available());
        assert_eq!(
            caps.acp_mapping_for(HookKind::Request, "session/request_permission"),
            AcpMapping::None
        );
    }
}

#[test]
fn generic_headless_distinguishes_host_audits_from_unproved_vendor_hooks() {
    for token in ["pi", "other", "future"] {
        let harness = GenericHarness::new(token, "must-not-run-for-capability-lookup");
        let caps = harness.hook_capabilities(HarnessMode::HeadlessAcp);
        assert_eq!(caps.harness, token);
        assert_eq!(
            caps.vendor_version, None,
            "a generic token cannot certify a vendor release"
        );
        for event in ["session/request_permission", "elicitation/create"] {
            assert!(matches!(caps.support_for(HookKind::Request,event),
                nexus_harness_core::CapabilitySupport::Unavailable { reason } if !reason.is_empty()));
        }
        for event in [
            "session/request_permission.settled",
            "elicitation/create.settled",
        ] {
            assert!(matches!(caps.support_for(HookKind::Listener,event),
                nexus_harness_core::CapabilitySupport::Emulated { boundary } if !boundary.is_empty()));
            assert_eq!(
                caps.acp_mapping_for(HookKind::Listener, event),
                AcpMapping::None,
                "a local settlement audit is not a fabricated session/update or native completion"
            );
        }
        assert!(
            matches!(caps.support_for(HookKind::Listener,"session/update"),
            nexus_harness_core::CapabilitySupport::Unavailable { reason } if reason.contains("record"))
        );
        for (kind, event) in [
            (HookKind::Listener, "elicitation/complete"),
            (HookKind::Listener, "SessionStart"),
            (HookKind::Gate, "PreToolUse"),
            (HookKind::Injector, "session/prompt"),
            (HookKind::DelegatedExecution, "worktree"),
        ] {
            assert!(!caps.support_for(kind, event).is_available());
        }
    }
}

#[test]
fn all_eight_hook_kinds_collapse_to_two_base_kinds_and_standard_acp_only() {
    assert_eq!(HookKind::Listener.base_kind(), HookBaseKind::Listener);
    for req_kind in [
        HookKind::Request,
        HookKind::Gate,
        HookKind::Injector,
        HookKind::Transformer,
        HookKind::LoopControl,
        HookKind::ModelTransport,
        HookKind::DelegatedExecution,
    ] {
        assert_eq!(req_kind.base_kind(), HookBaseKind::Request);
    }

    for mapping in [
        AcpMapping::SessionRequestPermission,
        AcpMapping::ElicitationCreate,
        AcpMapping::SessionUpdate,
        AcpMapping::None,
    ] {
        if let Some(method) = mapping.acp_method() {
            assert!(
                !method.starts_with("_nexus/"),
                "standard ACP v1 only; custom extension forbidden: {method}"
            );
        }
    }
}

#[test]
fn one_shot_responder_enforces_single_write_and_offered_options() {
    let responder = OneShotPermissionResponder::new(sample_request());
    assert_eq!(responder.state(), DecisionLifecycleState::Observed);

    // Unoffered option_id must be rejected without consuming the responder.
    let bad = PermissionDecisionOutcome::Selected {
        option_id: "fabricated-allow".to_string(),
        answered_by: "operator:earl".to_string(),
    };
    assert!(matches!(
        responder.authorize_single_write(&bad),
        Err(HookPortError::InvalidOption { .. })
    ));
    assert_eq!(responder.state(), DecisionLifecycleState::Observed);

    // Claim and authorize one valid offered option.
    responder.claim().expect("first claim succeeds");
    assert_eq!(responder.state(), DecisionLifecycleState::Claimed);
    assert!(responder.claim().is_err(), "second claim must fail");

    let good = PermissionDecisionOutcome::Selected {
        option_id: "allow-once".to_string(),
        answered_by: "operator:earl".to_string(),
    };
    responder
        .authorize_single_write(&good)
        .expect("first write authorized");
    // Authorization alone MUST NOT claim ResponseWrittenLocally before transport flush ack.
    assert_eq!(responder.state(), DecisionLifecycleState::WriteAuthorized);

    // Second write attempt — even Cancelled — MUST be rejected while WriteAuthorized.
    let late_cancel = PermissionDecisionOutcome::Cancelled {
        reason: DecisionCancelReason::Timeout,
        answered_by: "system:timeout".to_string(),
    };
    assert!(matches!(
        responder.authorize_single_write(&late_cancel),
        Err(HookPortError::AlreadySettled {
            state: DecisionLifecycleState::WriteAuthorized
        })
    ));

    // Confirming local write transitions WriteAuthorized -> ResponseWrittenLocally.
    assert_eq!(
        responder.confirm_local_write(),
        DecisionLifecycleState::ResponseWrittenLocally
    );
    assert!(matches!(
        responder.authorize_single_write(&late_cancel),
        Err(HookPortError::AlreadySettled {
            state: DecisionLifecycleState::ResponseWrittenLocally
        })
    ));
    // Pre-write refusal cannot overwrite a confirmed local write.
    assert!(!responder.retire_pre_write_refusal());

    // Unconfirmed flush / transport drop -> DeliveryUnknown, still no second write.
    assert_eq!(
        responder.mark_delivery_unknown(),
        DecisionLifecycleState::DeliveryUnknown
    );
    assert!(!responder.retire_before_write());
    assert!(!responder.retire_pre_write_refusal());
    assert!(matches!(
        responder.authorize_single_write(&late_cancel),
        Err(HookPortError::AlreadySettled {
            state: DecisionLifecycleState::DeliveryUnknown
        })
    ));

    // Audit record MUST be strictly body-free (no tool title / secret sentinel).
    let audit = responder.audit_record(&good, 1_700_000_000_000);
    let audit_json = serde_json::to_string(&audit).expect("serialize audit");
    assert!(
        !audit_json.contains("SECRET_SENTINEL_TITLE_999"),
        "decision audit leaked tool title: {audit_json}"
    );
    assert_eq!(audit.selected_option_id.as_deref(), Some("allow-once"));
    assert_eq!(audit.state, DecisionLifecycleState::DeliveryUnknown);
}

#[test]
fn one_shot_responder_distinguishes_pre_write_refusal_from_delivery_unknown() {
    // Case 1: authorized, then refused BEFORE any transport bytes written -> RetiredUnattributed.
    let responder = OneShotPermissionResponder::new(sample_request());
    let good = PermissionDecisionOutcome::Selected {
        option_id: "allow-once".to_string(),
        answered_by: "operator:earl".to_string(),
    };
    responder.authorize_single_write(&good).unwrap();
    assert_eq!(responder.state(), DecisionLifecycleState::WriteAuthorized);
    assert!(responder.retire_pre_write_refusal());
    assert_eq!(
        responder.state(),
        DecisionLifecycleState::RetiredUnattributed
    );
    // Single-write rule still blocks any second write after pre-write refusal.
    assert!(matches!(
        responder.authorize_single_write(&good),
        Err(HookPortError::AlreadySettled {
            state: DecisionLifecycleState::RetiredUnattributed
        })
    ));

    // Case 2: authorized, then write attempted and failed/uncertain -> DeliveryUnknown (never retired).
    let responder2 = OneShotPermissionResponder::new(sample_request());
    responder2.authorize_single_write(&good).unwrap();
    assert_eq!(
        responder2.mark_delivery_unknown(),
        DecisionLifecycleState::DeliveryUnknown
    );
    assert!(!responder2.retire_pre_write_refusal());
    assert_eq!(
        responder2.confirm_local_write(),
        DecisionLifecycleState::DeliveryUnknown
    );
}

#[test]
fn one_shot_responder_retire_before_write_blocks_later_write() {
    let responder = OneShotPermissionResponder::new(sample_request());
    assert!(responder.retire_before_write());
    assert_eq!(
        responder.state(),
        DecisionLifecycleState::RetiredUnattributed
    );
    let cancel = PermissionDecisionOutcome::Cancelled {
        reason: DecisionCancelReason::Disconnected,
        answered_by: "system:detached".to_string(),
    };
    assert!(matches!(
        responder.authorize_single_write(&cancel),
        Err(HookPortError::AlreadySettled {
            state: DecisionLifecycleState::RetiredUnattributed
        })
    ));
}

struct FailingRecordPort {
    fail: bool,
    seq: AtomicU64,
    records: Mutex<Vec<HarnessHookRecord>>,
}

#[async_trait]
impl HookRecordPort for FailingRecordPort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        if self.fail {
            return Err(HookPortError::RecordAppendFailed("disk full".to_string()));
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let occurrence_id = record.occurrence_id.clone();
        self.records.lock().unwrap().push(record);
        Ok(RecordReceipt {
            sequence: seq,
            occurrence_id,
        })
    }
}

#[tokio::test]
async fn record_first_port_fails_visibly_without_positive_receipt() {
    let port = FailingRecordPort {
        fail: true,
        seq: AtomicU64::new(0),
        records: Mutex::new(Vec::new()),
    };
    let rec = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: "occ-1".to_string(),
        harness: "claude".to_string(),
        mode: HarnessMode::Headed,
        kind: HookKind::Listener,
        event: "SessionStart".to_string(),
        session_id: "s-1".to_string(),
        runtime_id: "r-1".to_string(),
        recorded_at_ms: 42,
        acp_mapping: AcpMapping::SessionUpdate,
        payload: json!({}),
    };
    let err = port
        .append_record(rec)
        .await
        .expect_err("append failure must fail visibly");
    assert!(matches!(err, HookPortError::RecordAppendFailed(_)));
    assert!(port.records.lock().unwrap().is_empty());
}
