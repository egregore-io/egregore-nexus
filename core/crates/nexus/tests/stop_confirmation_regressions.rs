//! T-1781 end-to-end Stop confirmation regression tests across all three runtime families:
//! - Headed Claude (`ClaudeTurnCompletion` + native Stop hook)
//! - Headed Antigravity (`AntigravityTurnCompletion` + native Stop hook)
//! - Headless ACP (`transport = "acp"` turn cancellation -> `VerifiedIdle`)
//!
//! Each test verifies that pressing Stop through `route_request("interrupt")` pushes a stamped
//! `TurnObservation { state: VerifiedIdle, stop_id }` frame to Gateway, emits a definite
//! `TurnEnd`, and flips persisted `Presence::Busy -> Online` within 1 second.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::antigravity_native_forwarder::AntigravityTurnCompletion;
use nexus::daemon::claude_native_forwarder::ClaudeTurnCompletion;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::routing::route_request;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ports::StopMode;
use nexus_contracts::{
    AgentTurnExecutionPort, AgentUpdateKind, Caller, EventSink, Locality, NexusBatch, PortResult,
    Presence, RemoveRequest, RemoveResponse, SessionId, SpawnRequest, SpawnResponse,
    SteerCapability, Tier, TurnObservation, TurnObservationStamp, TurnState, WsEvent,
};
use nexus_harness_antigravity::native::forwarder::AntigravityHookObservationSink;
use nexus_harness_claude::native::forwarder::ClaudeHookObservationSink;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;

fn local_operator() -> Caller {
    Caller {
        session: SessionId::from("local-operator"),
        agent_id: None,
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

async fn seed_agent(
    store: &Store,
    agent_id: &str,
    name: &str,
    sid: &SessionId,
    harness: &str,
    transport: &str,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some(harness.into()),
            role: Some("dev".into()),
            tier: Some("standard".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: sid.clone(),
            name: Some(name.into()),
            agent: Some(harness.into()),
            kind: "agent".into(),
            role: Some("dev".into()),
            tier: "standard".into(),
            harness_session_id: None,
            client_key: Some(format!("ck_{name}")),
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some(transport.into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(sid, agent_id)
        .await
        .unwrap();
    Sessions::new(store)
        .set_presence(sid, Presence::Online)
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: agent_id.into(),
            harness: harness.into(),
            cwd: Some("/tmp".into()),
            transport: Some(transport.into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

async fn assert_stop_confirms_within_1s(
    state: &AppState,
    store: &Store,
    sid: &SessionId,
    agent_id: &str,
    name: &str,
    stop_id: &str,
    frames: &mut tokio::sync::broadcast::Receiver<GatewayStreamFrame>,
    label: &str,
) {
    let mut ws_rx = state.ws.subscribe();
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "do work" }),
        })
        .await;
    assert_eq!(
        Sessions::new(store)
            .find_by_session_id(sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy"),
        "{label}: expected busy before Stop"
    );

    let resp = route_request(
        state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "interrupt",
            "params": {
                "name": name,
                "target": sid.0,
                "agentId": agent_id,
                "expectedSessionId": sid.0,
                "clientMessageId": stop_id
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(
        resp.error.is_none(),
        "{label}: unexpected error: {:?}",
        resp.error
    );
    assert_eq!(
        resp.result.as_ref().unwrap()["interrupted"],
        json!(true),
        "{label}: expected interrupted=true"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut saw_turn_end = false;
    let mut saw_online = false;
    let mut saw_verified_idle_frame = false;
    let mut seen_notifs = Vec::new();
    while tokio::time::Instant::now() < deadline
        && (!saw_turn_end || !saw_online || !saw_verified_idle_frame)
    {
        if let Ok(Ok(notif)) = tokio::time::timeout(Duration::from_millis(30), ws_rx.recv()).await {
            seen_notifs.push(format!("{}:{:?}", notif.method, notif.params));
            if notif.method == "agent.update"
                && notif
                    .params
                    .as_ref()
                    .and_then(|p| p.get("kind"))
                    .and_then(|v| v.as_str())
                    == Some("turn_end")
            {
                saw_turn_end = true;
            }
            if notif.method == "agent.status"
                && notif
                    .params
                    .as_ref()
                    .and_then(|p| p.get("presence"))
                    .and_then(|v| v.as_str())
                    == Some("online")
            {
                saw_online = true;
            }
        }
        while let Ok(frame) = frames.try_recv() {
            if matches!(
                frame,
                GatewayStreamFrame::TurnObservation {
                    ref session_id,
                    ref observation,
                    stop_id: ref frame_stop_id,
                    ..
                } if session_id == &sid.0
                    && observation.state == TurnState::VerifiedIdle
                    && observation.owner.is_some()
                    && observation.revision.is_some()
                    && frame_stop_id.is_some()
            ) {
                saw_verified_idle_frame = true;
            }
        }
    }

    assert!(
        saw_turn_end,
        "{label}: Stop confirmation must emit definite TurnEnd (seen: {seen_notifs:?})"
    );
    assert!(
        saw_online,
        "{label}: Stop confirmation must flip Presence::Busy -> Online (seen: {seen_notifs:?})"
    );
    assert!(
        saw_verified_idle_frame,
        "{label}: Stop confirmation must push stamped VerifiedIdle TurnObservation to Gateway"
    );
    assert_eq!(
        Sessions::new(store)
            .find_by_session_id(sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "{label}: persisted DB presence must be online after Stop"
    );
}

#[tokio::test]
async fn headed_claude_stop_confirms_verified_idle_turn_end_and_online() {
    struct HeadedClaudeHookExec {
        completion: Arc<ClaudeTurnCompletion>,
    }

    #[async_trait]
    impl AgentTurnExecutionPort for HeadedClaudeHookExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used")
        }
        fn observe_turn(&self, _: &SessionId) -> TurnObservation {
            self.completion.observe_turn()
        }
        async fn stop_active_turn(&self, _: &SessionId, _: StopMode) -> PortResult<()> {
            let completion = self.completion.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let stop_hook = nexus_harness_claude::native::transcript::parse_hook_record(
                    &json!({
                        "event": "Stop",
                        "at": 1_796_265_011_000u64,
                        "payload": {
                            "session_id": "claude-native-1",
                            "prompt_id": "p_claude_1",
                            "stop_hook_active": false
                        }
                    }),
                    200,
                );
                completion.observe_hooks(&[stop_hook], Some(200), true);
            });
            Ok(())
        }
    }

    let completion = Arc::new(ClaudeTurnCompletion::new(
        Some("claude-native-1".into()),
        None,
    ));
    let submit_hook = nexus_harness_claude::native::transcript::parse_hook_record(
        &json!({
            "event": "UserPromptSubmit",
            "at": 1_796_265_010_000u64,
            "payload": {
                "session_id": "claude-native-1",
                "prompt_id": "p_claude_1",
                "prompt": "do work"
            }
        }),
        100,
    );
    completion.observe_hooks(&[submit_hook], Some(100), true);
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1781_claude".into());
    seed_agent(
        &store,
        "a_t1781_claude",
        "claude-headed",
        &sid,
        "claude",
        "pty",
    )
    .await;

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let mut state = AppState::wire_with_turn_exec(
        store.clone(),
        &Config::default(),
        Arc::new(HeadedClaudeHookExec { completion }),
    );
    state.ws = state.ws.with_gateway_stream(publisher);

    assert_stop_confirms_within_1s(
        &state,
        &store,
        &sid,
        "a_t1781_claude",
        "claude-headed",
        "cm_t1781_claude",
        &mut frames,
        "headed-claude",
    )
    .await;
}

#[tokio::test]
async fn headed_antigravity_stop_confirms_verified_idle_turn_end_and_online() {
    struct HeadedAgyHookExec {
        completion: Arc<AntigravityTurnCompletion>,
    }

    #[async_trait]
    impl AgentTurnExecutionPort for HeadedAgyHookExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used")
        }
        fn observe_turn(&self, _: &SessionId) -> TurnObservation {
            self.completion.observe_turn()
        }
        async fn stop_active_turn(&self, _: &SessionId, _: StopMode) -> PortResult<()> {
            let completion = self.completion.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let stop_hook = nexus_harness_antigravity::native::transcript::parse_hook_record(
                    &json!({
                        "event": "Stop",
                        "at": 1_796_265_021_000u64,
                        "payload": {
                            "conversationId": "11111111-1111-1111-1111-111111111111",
                            "fullyIdle": true,
                            "lastUserInput": "do work"
                        }
                    }),
                    200,
                );
                completion.observe_hooks(&[stop_hook], Some(200), true);
            });
            Ok(())
        }
    }

    let completion = Arc::new(AntigravityTurnCompletion::new(
        Some("11111111-1111-1111-1111-111111111111".into()),
        None,
    ));
    let start_hook = nexus_harness_antigravity::native::transcript::parse_hook_record(
        &json!({
            "event": "SessionStart",
            "at": 1_796_265_019_000u64,
            "payload": {
                "conversationId": "11111111-1111-1111-1111-111111111111"
            }
        }),
        50,
    );
    let submit_hook = nexus_harness_antigravity::native::transcript::parse_hook_record(
        &json!({
            "event": "PreInvocation",
            "at": 1_796_265_020_000u64,
            "payload": {
                "conversationId": "11111111-1111-1111-1111-111111111111",
                "invocationNum": 0,
                "lastUserInput": "do work"
            }
        }),
        100,
    );
    completion.observe_hooks(&[start_hook, submit_hook], Some(100), true);
    assert_eq!(completion.observe_turn().state, TurnState::NativeOpen);

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1781_agy".into());
    seed_agent(
        &store,
        "a_t1781_agy",
        "agy-headed",
        &sid,
        "antigravity",
        "pty",
    )
    .await;

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let mut state = AppState::wire_with_turn_exec(
        store.clone(),
        &Config::default(),
        Arc::new(HeadedAgyHookExec { completion }),
    );
    state.ws = state.ws.with_gateway_stream(publisher);

    assert_stop_confirms_within_1s(
        &state,
        &store,
        &sid,
        "a_t1781_agy",
        "agy-headed",
        "cm_t1781_agy",
        &mut frames,
        "headed-agy",
    )
    .await;
}

#[tokio::test]
async fn headless_acp_stop_confirms_verified_idle_turn_end_and_online() {
    struct HeadlessAcpStopExec {
        obs: Arc<Mutex<TurnObservation>>,
    }

    #[async_trait]
    impl AgentTurnExecutionPort for HeadlessAcpStopExec {
        async fn inject_turn(&self, _: &SessionId, _: &NexusBatch) -> PortResult<()> {
            Ok(())
        }
        async fn launch(&self, _: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not used")
        }
        async fn remove(&self, _: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not used")
        }
        fn observe_turn(&self, _: &SessionId) -> TurnObservation {
            self.obs.lock().unwrap().clone()
        }
        fn is_harness_alive(&self, _: &SessionId) -> Option<bool> {
            Some(true)
        }
        async fn stop_active_turn(&self, _: &SessionId, _: StopMode) -> PortResult<()> {
            let obs = self.obs.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                *obs.lock().unwrap() = TurnObservation {
                    state: TurnState::VerifiedIdle,
                    stamp: Some(TurnObservationStamp {
                        owner: "acp-owner-1".into(),
                        revision: 2,
                    }),
                    steer_capability: SteerCapability::None,
                    ..Default::default()
                };
            });
            Ok(())
        }
    }

    let obs = Arc::new(Mutex::new(TurnObservation {
        state: TurnState::NativeOpen,
        stamp: Some(TurnObservationStamp {
            owner: "acp-owner-1".into(),
            revision: 1,
        }),
        steer_capability: SteerCapability::None,
        ..Default::default()
    }));

    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let mut state = AppState::wire_with_turn_exec(
        store.clone(),
        &Config::default(),
        Arc::new(HeadlessAcpStopExec { obs }),
    );
    state.ws = state.ws.with_gateway_stream(publisher);
    // Let wire_with_turn_exec's boot respawn pass finish on the empty store before seeding the
    // live ACP runtime (so the test double's `launch` is not invoked by boot recovery).
    tokio::time::sleep(Duration::from_millis(25)).await;
    let sid = SessionId("s_t1781_headless".into());
    seed_agent(
        &store,
        "a_t1781_headless",
        "codex-headless",
        &sid,
        "codex",
        "acp",
    )
    .await;

    assert_stop_confirms_within_1s(
        &state,
        &store,
        &sid,
        "a_t1781_headless",
        "codex-headless",
        "cm_t1781_headless",
        &mut frames,
        "headless-acp",
    )
    .await;
}
