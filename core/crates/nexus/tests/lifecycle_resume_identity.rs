//! Canonical lifecycle routing, without providers, terminal viewers or a live daemon.

// The composed command worker future exceeds the default test crate layout depth.
#![recursion_limit = "256"]

use async_trait::async_trait;
use nexus::daemon::{routing::route_request, AppState};
use nexus_contracts::*;
use nexus_store::{repos::Sessions, Store};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
struct NoFreshLaunch(AtomicUsize);
#[async_trait]
impl AgentTurnExecutionPort for NoFreshLaunch {
    async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
        panic!("resume injected a turn")
    }
    async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
        self.0.fetch_add(1, Ordering::SeqCst);
        panic!("explicit resume fell through to fresh launch")
    }
    async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
        panic!("resume removed the target")
    }
}
async fn fixture() -> (AppState, Arc<NoFreshLaunch>) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let executor = Arc::new(NoFreshLaunch::default());
    let state =
        AppState::wire_with_turn_exec(store, &nexus_common::Config::default(), executor.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();
    (state, executor)
}
fn operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId::from("local-operator"),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}
async fn invoke(state: &AppState, caller: Option<Caller>, params: Value) -> Response {
    route_request(
        state,
        caller,
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"revive","params":params}))
            .unwrap(),
    )
    .await
}
async fn registered(state: &AppState, kind: Kind) -> RegisterResponse {
    state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(
                if kind == Kind::Human {
                    "human-fixture"
                } else {
                    "agent-fixture"
                }
                .into(),
            ),
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "native-conversation".into(),
            project: "default".into(),
            client_key: if kind == Kind::Human {
                "human-key"
            } else {
                "agent-key"
            }
            .into(),
            runtime_credential: None,
            tier: Tier::Admin,
            kind: Some(kind),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: Some("/fixture".into()),
        })
        .await
        .unwrap()
}
#[tokio::test]
async fn resume_authorizes_operator_before_parsing_or_target_lookup() {
    let (state, executor) = fixture().await;
    let mut agent = operator();
    agent.tier = Tier::Agent;
    agent.session = SessionId::from("unknown-agent");
    for caller in [None, Some(agent)] {
        for payload in [
            Value::Null,
            json!({"sessionId":"missing"}),
            json!({"extra":"invalid"}),
        ] {
            let response = invoke(&state, caller.clone(), payload).await;
            assert_eq!(response.error.unwrap().code, codes::UNAUTHORIZED);
        }
    }
    let entry = registered(&state, Kind::Agent).await;
    // A registered agent at the agent tier is still refused before the target lookup.
    let mut plain_agent = operator();
    plain_agent.tier = Tier::Agent;
    plain_agent.session = entry.session_id.clone();
    plain_agent.agent_id = entry.agent_id.clone();
    assert_eq!(
        invoke(&state, Some(plain_agent), json!({"sessionId":"missing"}))
            .await
            .error
            .unwrap()
            .code,
        codes::UNAUTHORIZED
    );
    // T-1296: a registered admin-tier (privileged) agent has operator authority: it gets past
    // authorization to the target lookup, which finds nothing.
    let mut admin_agent = operator();
    admin_agent.session = entry.session_id;
    admin_agent.agent_id = entry.agent_id;
    assert_ne!(
        invoke(&state, Some(admin_agent), json!({"sessionId":"missing"}))
            .await
            .error
            .unwrap()
            .code,
        codes::UNAUTHORIZED
    );
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn resume_refuses_launch_overrides_missing_and_non_agent_targets() {
    let (state, executor) = fixture().await;
    for extra in [
        "initialPrompt",
        "nativeId",
        "name",
        "backend",
        "harnessArgs",
    ] {
        let mut payload = json!({"sessionId":"missing"});
        payload[extra] = json!("not allowed");
        assert_eq!(
            invoke(&state, Some(operator()), payload)
                .await
                .error
                .unwrap()
                .code,
            codes::INVALID_PARAMS
        );
    }
    assert_eq!(
        invoke(&state, Some(operator()), json!({"sessionId":"missing"}))
            .await
            .error
            .unwrap()
            .code,
        codes::NOT_FOUND
    );
    let human = registered(&state, Kind::Human).await;
    let error = invoke(
        &state,
        Some(operator()),
        json!({"sessionId":human.session_id}),
    )
    .await
    .error
    .unwrap();
    assert_eq!(error.code, codes::INVALID_PARAMS);
    assert!(error.message.contains("not an agent"));
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn resume_preserves_canonical_identity_and_native_field_without_launch_or_prompt() {
    let (state, executor) = fixture().await;
    let entry = registered(&state, Kind::Agent).await;
    Sessions::new(&state.store)
        .set_transport(&entry.session_id, "acp")
        .await
        .unwrap();
    let before = Sessions::new(&state.store)
        .find_by_session_id(&entry.session_id)
        .await
        .unwrap()
        .unwrap();
    let response = invoke(
        &state,
        Some(operator()),
        json!({"sessionId":entry.session_id}),
    )
    .await;
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(
        response.result.unwrap(),
        json!({"sessionId":entry.session_id})
    );
    let after = Sessions::new(&state.store)
        .find_by_session_id(&entry.session_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.agent_id, before.agent_id);
    assert_eq!(after.harness_session_id, before.harness_session_id);
    assert_eq!(after.transport, before.transport);
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn resume_refuses_disabled_agent_before_backend_work() {
    let (state, executor) = fixture().await;
    let entry = registered(&state, Kind::Agent).await;
    state
        .store
        .conn
        .execute(
            "UPDATE agents SET disabled_at=1 WHERE agent_id=?1",
            [entry.agent_id.unwrap().0],
        )
        .await
        .unwrap();
    let error = invoke(
        &state,
        Some(operator()),
        json!({"sessionId":entry.session_id}),
    )
    .await
    .error
    .unwrap();
    assert!(error.message.contains("disabled"));
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn durable_revive_command_reaches_exact_resume_registry_without_launch() {
    use nexus_store::{
        command_kinds,
        repos::{CommandIntents, NewCommandIntent},
    };
    let (state, executor) = fixture().await;
    let entry = registered(&state, Kind::Agent).await;
    Sessions::new(&state.store)
        .set_transport(&entry.session_id, "acp")
        .await
        .unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_exact_resume".into(),
            kind: command_kinds::harness::REVIVE.into(),
            project: "default".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json: json!({"sessionId":entry.session_id}).to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    assert!(nexus::daemon::command_worker::process_next(&state)
        .await
        .unwrap());
    let done = CommandIntents::new(&state.store)
        .get("cmd_exact_resume")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "done");
    assert_eq!(
        serde_json::from_str::<Value>(done.result_json.as_deref().unwrap()).unwrap(),
        json!({"sessionId":entry.session_id})
    );
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

// T-636 RED: dynamic requests compile against the preceding public API. Missing routes fail at
// the response boundary, rather than through references to not-yet-published Rust types.
#[tokio::test]
async fn recovery_controls_authorize_before_payload_or_target_lookup() {
    let (state, executor) = fixture().await;
    for method in ["recoverySnapshot", "recover"] {
        for params in [
            Value::Null,
            json!({"sessionId":"missing","expectedRevision":1}),
        ] {
            let response = route_request(
                &state,
                None,
                serde_json::from_value(json!({"jsonrpc":"2.0","id":1,
                    "method":method,"params":params}))
                .unwrap(),
            )
            .await;
            assert_eq!(
                response.error.unwrap().code,
                codes::UNAUTHORIZED,
                "{method} must authorize before parsing or looking up its target"
            );
        }
    }
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_snapshot_reads_exact_unmanaged_owner_without_launching() {
    let (state, executor) = fixture().await;
    let entry = registered(&state, Kind::Agent).await;
    let response = route_request(
        &state,
        Some(operator()),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,
            "method":"recoverySnapshot","params":{"sessionId":entry.session_id}}))
        .unwrap(),
    )
    .await;
    assert!(
        response.error.is_none(),
        "snapshot must exist: {:?}",
        response.error
    );
    let snapshot = response.result.unwrap();
    assert_eq!(snapshot["sessionId"], json!(entry.session_id));
    assert_eq!(snapshot["agentId"], json!(entry.agent_id));
    assert_eq!(snapshot["desired"], "unmanaged");
    assert_eq!(snapshot["resumable"], false);
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_stale_request_never_clears_a_newer_operator_stop() {
    use nexus_store::repos::DaemonState;
    let (state, executor) = fixture().await;
    let entry = registered(&state, Kind::Agent).await;
    let aid = entry.agent_id.as_ref().unwrap();
    let ds = DaemonState::new(&state.store);
    ds.enroll_runtime_recovery_intent(&entry.session_id.0, &aid.0, 1)
        .await
        .unwrap();
    let before = ds
        .runtime_recovery_intent(&entry.session_id.0)
        .await
        .unwrap()
        .unwrap();
    ds.record_startup_revive_operator_stop(&entry.session_id.0, Some(&aid.0), 2)
        .await
        .unwrap();
    let response = route_request(
        &state,
        Some(operator()),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"recover",
            "params":{"sessionId":entry.session_id,"expectedRevision":before.revision}}))
        .unwrap(),
    )
    .await;
    assert_eq!(response.error.unwrap().code, codes::CONFLICT);
    assert!(ds
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .contains(&entry.session_id.0, &aid.0));
    let after = ds
        .runtime_recovery_intent(&entry.session_id.0)
        .await
        .unwrap()
        .unwrap();
    assert!(after.revision > before.revision);
    assert_eq!(
        after.desired,
        nexus_store::repos::HarnessDesiredState::OperatorStopped
    );
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_rejects_invalid_revisions_and_extra_input_fields() {
    let (state, executor) = fixture().await;
    for params in [
        json!({"sessionId":"missing","expectedRevision":0}),
        json!({"sessionId":"missing","expectedRevision":9007199254740992_u64}),
        json!({"sessionId":"missing","expectedRevision":1,"prompt":"restart"}),
    ] {
        let response = route_request(
            &state,
            Some(operator()),
            serde_json::from_value(
                json!({"jsonrpc":"2.0","id":1,"method":"recover","params":params}),
            )
            .unwrap(),
        )
        .await;
        assert_eq!(response.error.unwrap().code, codes::INVALID_PARAMS);
    }
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn durable_recovery_command_rejects_stale_stop_without_reset_or_launch() {
    use nexus_store::repos::{CommandIntents, DaemonState, NewCommandIntent};
    let (state, executor) = fixture().await;
    let entry = registered(&state, Kind::Agent).await;
    let aid = entry.agent_id.as_ref().unwrap();
    let ds = DaemonState::new(&state.store);
    ds.enroll_runtime_recovery_intent(&entry.session_id.0, &aid.0, 1)
        .await
        .unwrap();
    let revision = ds
        .runtime_recovery_intent(&entry.session_id.0)
        .await
        .unwrap()
        .unwrap()
        .revision;
    ds.record_startup_revive_operator_stop(&entry.session_id.0, Some(&aid.0), 2)
        .await
        .unwrap();
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: "cmd_conditional_recover".into(),
            kind: "harness.recover".into(),
            project: "default".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json: json!({"sessionId":entry.session_id,"expectedRevision":revision})
                .to_string(),
            created_at: nexus_common::now(),
        })
        .await
        .unwrap();
    assert!(nexus::daemon::command_worker::process_next(&state)
        .await
        .unwrap());
    let done = CommandIntents::new(&state.store)
        .get("cmd_conditional_recover")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.status, "error");
    let error: Value = serde_json::from_str(done.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["code"], codes::CONFLICT);
    assert!(ds
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .contains(&entry.session_id.0, &aid.0));
    assert_eq!(executor.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recovery_empty_acp_registry_never_proves_retained_native_owner_exited() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = nexus_common::Config {
        revive_on_startup: false,
        ..Default::default()
    };
    let state = AppState::wire_with_registry(store, &config, nexus_agent::AdapterRegistry::new());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let entry = registered(&state, Kind::Agent).await;
    Sessions::new(&state.store)
        .set_transport(&entry.session_id, "acp")
        .await
        .unwrap();
    nexus_store::repos::DaemonState::new(&state.store)
        .enroll_runtime_recovery_intent(&entry.session_id.0, &entry.agent_id.as_ref().unwrap().0, 1)
        .await
        .unwrap();
    let response = route_request(
        &state,
        Some(operator()),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"recoverySnapshot",
            "params":{"sessionId":entry.session_id}}))
        .unwrap(),
    )
    .await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let snapshot = response.result.unwrap();
    assert_eq!(snapshot["desired"], "running");
    assert_eq!(
        snapshot["status"], "unverified",
        "absence of a local binding is not a native exit fact"
    );
    assert_eq!(snapshot["resumable"], false);
    let denied = route_request(
        &state,
        Some(operator()),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"recover",
            "params":{"sessionId":entry.session_id,"expectedRevision":snapshot["revision"]}}))
        .unwrap(),
    )
    .await;
    assert_eq!(denied.error.unwrap().code, codes::CONFLICT);
    state.shutdown_startup_revive_coordinator().await;
}

#[tokio::test]
async fn recovery_historical_owner_stays_replaced_after_successor_exits_with_boot_opted_out() {
    use nexus_store::repos::{AgentRuntimes, DaemonState, NewAgentRuntime, NewSession};
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let config = nexus_common::Config {
        revive_on_startup: false,
        ..Default::default()
    };
    let state = AppState::wire_with_registry(store, &config, nexus_agent::AdapterRegistry::new());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let old = registered(&state, Kind::Agent).await;
    let aid = old.agent_id.as_ref().unwrap();
    Sessions::new(&state.store)
        .set_transport(&old.session_id, "acp")
        .await
        .unwrap();
    AgentRuntimes::new(&state.store)
        .stop(&old.session_id.0)
        .await
        .unwrap();
    let ds = DaemonState::new(&state.store);
    ds.enroll_runtime_recovery_intent(&old.session_id.0, &aid.0, 1)
        .await
        .unwrap();
    let revision = ds
        .runtime_recovery_intent(&old.session_id.0)
        .await
        .unwrap()
        .unwrap()
        .revision;
    let epoch = ds.runtime_binding_epoch(&old.session_id.0).await.unwrap();
    assert!(ds
        .attest_runtime_native_absence(&old.session_id.0, &aid.0, revision, &epoch, 2)
        .await
        .unwrap());
    let newer = SessionId("s_recovery_successor".into());
    AgentRuntimes::new(&state.store)
        .create(NewAgentRuntime {
            runtime_id: newer.0.clone(),
            agent_id: aid.0.clone(),
            harness: "other".into(),
            transport: Some("acp".into()),
            cwd: Some("/fixture".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: newer.clone(),
            kind: "agent".into(),
            name: Some("successor".into()),
            project: "default".into(),
            client_key: Some("successor-key".into()),
            agent: Some("other".into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("new-native-conversation".into()),
            cwd: Some("/fixture".into()),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&newer, &aid.0)
        .await
        .unwrap();
    ds.enroll_runtime_recovery_intent(&newer.0, &aid.0, 3)
        .await
        .unwrap();
    AgentRuntimes::new(&state.store)
        .stop(&newer.0)
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_presence(&newer, Presence::Offline)
        .await
        .unwrap();
    let response = route_request(
        &state,
        Some(operator()),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"recoverySnapshot",
            "params":{"sessionId":old.session_id}}))
        .unwrap(),
    )
    .await;
    assert!(response.error.is_none(), "{:?}", response.error);
    let snapshot = response.result.unwrap();
    assert_eq!(
        snapshot["resumable"], false,
        "an exited successor does not restore an older runtime's execution ownership"
    );
    let denied = route_request(
        &state,
        Some(operator()),
        serde_json::from_value(json!({"jsonrpc":"2.0","id":1,"method":"recover",
            "params":{"sessionId":old.session_id,"expectedRevision":revision}}))
        .unwrap(),
    )
    .await;
    assert_eq!(denied.error.unwrap().code, codes::CONFLICT);
    state.shutdown_startup_revive_coordinator().await;
}
