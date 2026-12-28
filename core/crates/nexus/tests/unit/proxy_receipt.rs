#[tokio::test]
async fn proxy_id_wins_and_only_verified_fifo_head_can_fill_an_empty_id() {
    let dir = tempfile::tempdir().unwrap();
    let store = nexus_store::Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let state = AppState::wire(std::sync::Arc::new(store), &nexus_common::Config::default());
    let mut rx = state.ws.subscribe();
    let operator_caller = Caller {
        agent_id: None,
        session: SessionId("s_op".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };
    use nexus_store::repos::{CommandIntents, NewCommandIntent, PromptCommandOutcome};
    let repo = CommandIntents::new(&state.store);
    repo.insert_pending(NewCommandIntent {
        command_id: "first".into(),
        kind: "harness.prompt".into(),
        project: "default".into(),
        caller_name: "operator".into(),
        caller_session_id: Some("s_op".into()),
        caller_agent_id: None,
        caller_runtime_id: Some("s_op".into()),
        caller_client_key: Some("fixture".into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json:
            json!({"name":"agent","text":"run\ttask\nnext line","clientMessageId":"first"})
                .to_string(),
        created_at: 900,
    })
    .await
    .unwrap();
    let claim = repo
        .claim_next_kind(901, 60000, "harness.prompt")
        .await
        .unwrap()
        .unwrap();
    assert!(repo
        .mark_prompt_started_for_claim(&claim, 902)
        .await
        .unwrap());
    let receipt = r#"{"receipt":"transport_written","sessionId":"s_1","clientMessageId":"first"}"#;
    assert!(repo
        .settle_prompt_claim(
            &claim,
            PromptCommandOutcome::AcceptedByTransport(receipt),
            903
        )
        .await
        .unwrap());
    let tracker = &state.delivery_confirmation;
    let binding = nexus_store::repos::DaemonState::new(&state.store)
        .runtime_binding_epoch("s_1")
        .await
        .unwrap();
    use crate::daemon::delivery_confirmation::Correlation::*;
    for (id, text, mode) in [
        ("stale", "other", Fifo),
        ("steer", "other", ExplicitOnly),
        ("interrupted", "other", Fifo),
        ("first", "run\ttask\nnext line", Fifo),
        ("second", "other", Fifo),
        ("repeat", "run task\nnext line", Fifo),
        ("native", "run task\nnext line", ExplicitOnly),
    ] {
        tracker
            .register_dispatch(
                &state,
                "s_1",
                Some("a_1"),
                Some(id),
                Some(&(id.to_string(), 1)),
                text,
                999,
                Some(if id == "stale" {
                    "old-binding"
                } else {
                    &binding
                }),
                mode,
                state.stop_fence().epoch("s_1"),
            )
            .await;
    }
    tracker.retire_dispatch("interrupted", 1, "interrupted");
    let mut event = sample_event("input_seen");
    event.client_message_id = None;
    assert!(tracker
        .proxy_message_id(&state, "s_1", &event)
        .await
        .is_none());
    event.user_text_sha256 =
        Some("411bdddc094a9f94d32598a4ca1a7bbcd62753f7255ca266dad73eae824e60dc".into());
    event.trace_id = Some("trace1897".into());
    event.ts = Some(998);
    assert!(tracker
        .proxy_message_id(&state, "s_1", &event)
        .await
        .is_none());
    event.ts = Some(1000);
    assert!(tracker
        .proxy_message_id(&state, "s_other", &event)
        .await
        .is_none());
    event.agent_id = Some("other".into());
    assert!(tracker
        .proxy_message_id(&state, "s_1", &event)
        .await
        .is_none());
    event.agent_id = Some("a_1".into());
    for (explicit, expected) in [(Some("second"), "second"), (Some(""), "first")] {
        event.client_message_id = explicit.map(String::from);
        ingest_proxy_event(&state, &operator_caller, event.clone())
            .await
            .unwrap();
        let data = rx.recv().await.unwrap().params.unwrap()["data"].clone();
        assert_eq!(data["clientMessageId"], expected);
        let saved = repo
            .get("first")
            .await
            .unwrap()
            .unwrap()
            .result_json
            .unwrap();
        if expected == "first" {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&saved).unwrap()["delivered"],
                true
            );
        } else {
            assert_eq!(saved, receipt);
        }
        assert_eq!(data["confirmed"], true);
        assert_eq!(data["traceId"], "trace1897");
        assert!(data.get("userTextSha256").is_none());
    }
    assert!(tracker
        .proxy_message_id(&state, "s_1", &event)
        .await
        .is_none());
    event.ts = Some(1001);
    ingest_proxy_event(&state, &operator_caller, event.clone())
        .await
        .unwrap();
    let data = rx.recv().await.unwrap().params.unwrap()["data"].clone();
    assert_eq!(data["clientMessageId"], "repeat");
    event.ts = Some(1002);
    assert!(tracker
        .proxy_message_id(&state, "s_1", &event)
        .await
        .is_none());

    for id in ["claude1", "claude2"] {
        tracker
            .register_dispatch(
                &state,
                "s_1",
                Some("a_1"),
                Some(id),
                Some(&(id.into(), 2)),
                "run task\nnext line",
                999,
                Some(&binding),
                SingleClaude,
                state.stop_fence().epoch("s_1"),
            )
            .await;
    }
    tracker.retire_dispatch("claude1", 1, "old_attempt");
    assert_eq!(tracker.proxy_message_id(&state, "s_1", &event).await, None);
    let callback = crate::daemon::routing::PromptDeliveryEvents {
        tracker: std::sync::Arc::downgrade(tracker),
        store: state.store.clone(),
        events: state.ws.clone(),
        pending: nexus_store::repos::daemon_state::PendingPromptReceipt {
            command_id: "claude1".into(),
            attempt: 2,
            session: "s_1".into(),
            harness: "claude".into(),
            message_id: "claude1".into(),
        },
        arm_pending: false,
        delivered: true.into(),
        interrupted: false.into(),
        settlement_lock: tokio::sync::Mutex::new(()),
        timing: None,
    };
    callback.confirm_delivered().await;
    assert_eq!(
        tracker
            .proxy_message_id(&state, "s_1", &event)
            .await
            .as_deref(),
        Some("claude2")
    );

    // With a position the oldest message with these words is meant, and the harness repeating
    // that input in its next request never confirms the other one.
    tracker
        .register_dispatch(
            &state,
            "s_1",
            Some("a_1"),
            Some("claude3"),
            Some(&("claude3".into(), 1)),
            "run task\nnext line",
            999,
            Some(&binding),
            SingleClaude,
            state.stop_fence().epoch("s_1"),
        )
        .await;
    event.native_position = Some(crate::daemon::delivery_confirmation::NativeDeliveryPosition {
        index: Some(5),
        ts_ms: None,
    });
    for (ts, expected) in [(1003, Some("claude2")), (1004, None)] {
        event.ts = Some(ts);
        assert_eq!(
            tracker
                .proxy_message_id(&state, "s_1", &event)
                .await
                .as_deref(),
            expected
        );
    }
}
