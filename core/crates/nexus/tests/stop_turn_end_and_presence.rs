//! T-1744 integration tests:
//! - Explicit Stop (`interrupt`) emits a definite `TurnEnd` and flips `Presence::Busy -> Online`
//!   as soon as the harness settles `VerifiedIdle`, even when the harness emits no Stop hook.
//! - Live background work (T-1184) keeps `Presence::Busy` after foreground Stop while still
//!   emitting `TurnEnd` (so Lens labels it background work, not an unstopped foreground turn).
//! - Pressing Stop on an already-`VerifiedIdle` runtime still reconciles stale `busy` presence
//!   and publishes a fresh `VerifiedIdle` wake to Gateway.
//! - Late cancel settlements (>2s, within the 10s observation window) still settle cleanly.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::{GatewayStreamFrame, GatewayStreamPublisher};
use nexus::daemon::routing::route_request;
use nexus::daemon::subagents::RuntimeSubagentRegistry;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::ports::StopMode;
use nexus_contracts::{
    AgentTurnExecutionPort, AgentUpdateKind, Caller, EventSink, Locality, NexusBatch, PortResult,
    Presence, RemoveRequest, RemoveResponse, RuntimeSubagentKind, RuntimeSubagentSummary,
    SessionId, SpawnRequest, SpawnResponse, SteerCapability, Tier, TurnObservation,
    TurnObservationStamp, TurnState, WsEvent,
};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::json;

struct ControllableStopExec {
    obs: Mutex<TurnObservation>,
    settle_delay: Option<Duration>,
    settle_rev: u64,
}

impl ControllableStopExec {
    fn new(initial: TurnObservation, settle_delay: Option<Duration>, settle_rev: u64) -> Self {
        Self {
            obs: Mutex::new(initial),
            settle_delay,
            settle_rev,
        }
    }
}

#[async_trait]
impl AgentTurnExecutionPort for ControllableStopExec {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("not used in T-1744 test")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("not used in T-1744 test")
    }

    fn observe_turn(&self, _recipient: &SessionId) -> TurnObservation {
        self.obs.lock().unwrap().clone()
    }

    async fn stop_active_turn(&self, _recipient: &SessionId, _mode: StopMode) -> PortResult<()> {
        if let Some(delay) = self.settle_delay {
            let obs_owner = self
                .obs
                .lock()
                .unwrap()
                .stamp
                .as_ref()
                .map(|s| s.owner.clone())
                .unwrap_or_else(|| "owner-1".into());
            let next_rev = self.settle_rev;
            tokio::time::sleep(delay).await;
            *self.obs.lock().unwrap() = TurnObservation {
                state: TurnState::VerifiedIdle,
                stamp: Some(TurnObservationStamp {
                    owner: obs_owner,
                    revision: next_rev,
                }),
                steer_capability: SteerCapability::None,
                ..Default::default()
            };
        }
        Ok(())
    }
}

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

async fn seed_agent(store: &Store, agent_id: &str, name: &str, sid: &SessionId, harness: &str) {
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
            transport: Some("pty".into()),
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
            transport: Some("pty".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn stop_emits_turn_end_and_flips_busy_to_online_without_harness_stop_hook() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1744_claude".into());
    seed_agent(&store, "a_t1744_claude", "claude-worker", &sid, "claude").await;

    let initial = TurnObservation {
        state: TurnState::NativeOpen,
        stamp: Some(TurnObservationStamp {
            owner: "owner-claude".into(),
            revision: 10,
        }),
        steer_capability: SteerCapability::None,
        ..Default::default()
    };
    let exec = Arc::new(ControllableStopExec::new(
        initial,
        Some(Duration::from_millis(40)),
        11,
    ));
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec);
    let mut ws_rx = state.ws.subscribe();

    // Start a foreground turn through WsSink so presence becomes `busy` and foreground turn is active.
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "do work" }),
        })
        .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy")
    );

    // Issue explicit Stop; the fake harness flips observe_turn to VerifiedIdle WITHOUT emitting TurnEnd.
    let resp = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "interrupt",
            "params": {
                "name": "claude-worker",
                "target": sid.0,
                "agentId": "a_t1744_claude",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_stop_1"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
    assert_eq!(resp.result.as_ref().unwrap()["interrupted"], json!(true));

    // Within 1s, watch_stop_observation must emit a definite TurnEnd and flip DB presence to online.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut saw_turn_end = false;
    let mut saw_online = false;
    while tokio::time::Instant::now() < deadline && (!saw_turn_end || !saw_online) {
        if let Ok(Ok(notif)) =
            tokio::time::timeout(Duration::from_millis(50), ws_rx.recv()).await
        {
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
    }
    assert!(saw_turn_end, "Stop confirmation must emit definite TurnEnd");
    assert!(
        saw_online,
        "Stop confirmation must flip Presence::Busy -> Online"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
}

#[tokio::test]
async fn stop_preserves_busy_presence_when_background_work_is_live() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1744_bg".into());
    seed_agent(&store, "a_t1744_bg", "agy-worker", &sid, "antigravity").await;

    let exec = Arc::new(ControllableStopExec::new(
        TurnObservation {
            state: TurnState::NativeOpen,
            stamp: Some(TurnObservationStamp {
                owner: "owner-agy".into(),
                revision: 1,
            }),
            steer_capability: SteerCapability::None,
            ..Default::default()
        },
        None,
        2,
    ));
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec);
    let subagents = Arc::new(RuntimeSubagentRegistry::new());
    state.ws.attach_subagents(subagents.clone());

    // Mark foreground turn active AND register a live background task (T-1184).
    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "spawn background task" }),
        })
        .await;
    subagents.upsert(
        &sid.0,
        Some("a_t1744_bg"),
        RuntimeSubagentSummary {
            id: "bg_1".into(),
            who: "researcher".into(),
            kind: RuntimeSubagentKind::AgySubagent,
            task: Some("long scan".into()),
            started_at: 1_000,
            model: None,
            live: true,
        },
    );

    // Foreground turn stops, but background work is still live -> presence stays `busy`.
    state
        .ws
        .confirm_foreground_turn_idle(&sid, Some("interrupted"))
        .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("busy"),
        "live background work (T-1184) must keep presence busy after foreground Stop"
    );

    // Once background work clears, confirming idle flips presence to `online`.
    subagents.clear_runtime(&sid.0);
    state
        .ws
        .confirm_foreground_turn_idle(&sid, Some("interrupted"))
        .await;
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online")
    );
}

#[tokio::test]
async fn stop_when_already_verified_idle_reconciles_stale_busy_and_publishes_idle() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1744_stale".into());
    seed_agent(&store, "a_t1744_stale", "codex-worker", &sid, "codex").await;
    // Simulate stale `busy` presence in DB even though native turn is already VerifiedIdle.
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let exec = Arc::new(ControllableStopExec::new(
        TurnObservation {
            state: TurnState::VerifiedIdle,
            stamp: Some(TurnObservationStamp {
                owner: "owner-codex".into(),
                revision: 5,
            }),
            steer_capability: SteerCapability::None,
            ..Default::default()
        },
        None,
        6,
    ));
    let mut state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec);
    state.ws = state.ws.with_gateway_stream(publisher);

    let resp = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "interrupt",
            "params": {
                "name": "codex-worker",
                "target": sid.0,
                "agentId": "a_t1744_stale",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_stop_stale"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
    assert_eq!(resp.result.as_ref().unwrap()["interrupted"], json!(false));
    assert_eq!(resp.result.as_ref().unwrap()["reason"], json!("idle"));

    // Must have published a fresh VerifiedIdle observation wake AND cleared DB presence to online.
    let mut saw_idle_wake = false;
    while let Ok(frame) = frames.try_recv() {
        if matches!(
            frame,
            GatewayStreamFrame::TurnObservation {
                ref session_id,
                ref observation,
                ..
            } if session_id == &sid.0 && observation.state == TurnState::VerifiedIdle
        ) {
            saw_idle_wake = true;
        }
    }
    assert!(
        saw_idle_wake,
        "already-idle Stop must publish a fresh VerifiedIdle observation wake"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "already-idle Stop must reconcile stale busy presence to online"
    );
}

#[tokio::test(start_paused = true)]
async fn late_cancel_beyond_2s_still_settles_within_extended_window() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1744_late".into());
    seed_agent(&store, "a_t1744_late", "acp-worker", &sid, "claude").await;

    let initial = TurnObservation {
        state: TurnState::NativeOpen,
        stamp: Some(TurnObservationStamp {
            owner: "owner-acp".into(),
            revision: 1,
        }),
        steer_capability: SteerCapability::None,
        ..Default::default()
    };
    let exec = Arc::new(ControllableStopExec::new(initial, None, 2));
    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let mut state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec.clone());
    state.ws = state.ws.with_gateway_stream(publisher);

    state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: json!({ "text": "long tool turn" }),
        })
        .await;

    let resp = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "interrupt",
            "params": {
                "name": "acp-worker",
                "target": sid.0,
                "agentId": "a_t1744_late",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_stop_late"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);

    // Advance 3.5s (past the old 2s timeout, within the 10s window), then settle VerifiedIdle.
    tokio::time::advance(Duration::from_millis(3_500)).await;
    tokio::task::yield_now().await;
    *exec.obs.lock().unwrap() = TurnObservation {
        state: TurnState::VerifiedIdle,
        stamp: Some(TurnObservationStamp {
            owner: "owner-acp".into(),
            revision: 2,
        }),
        steer_capability: SteerCapability::None,
        ..Default::default()
    };
    tokio::time::advance(Duration::from_millis(120)).await;
    tokio::task::yield_now().await;

    let mut saw_idle_wake = false;
    while let Ok(frame) = frames.try_recv() {
        if matches!(
            frame,
            GatewayStreamFrame::TurnObservation {
                ref session_id,
                ref observation,
                ..
            } if session_id == &sid.0 && observation.state == TurnState::VerifiedIdle
        ) {
            saw_idle_wake = true;
        }
    }
    assert!(
        saw_idle_wake,
        "late cancel at 3.5s must still publish VerifiedIdle wake"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "late cancel at 3.5s must flip presence to online"
    );
}

struct Exec {
    obs: Arc<Mutex<TurnObservation>>,
    stop_calls: Arc<std::sync::atomic::AtomicUsize>,
    stop_error: Option<nexus_contracts::ContractError>,
    settle_after_stop_error: Option<Duration>,
    steer_error: Option<nexus_contracts::ContractError>,
}

#[async_trait]
impl AgentTurnExecutionPort for Exec {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        unimplemented!("not used in T-1789 test")
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        unimplemented!("not used in T-1789 test")
    }

    fn observe_turn(&self, _recipient: &SessionId) -> TurnObservation {
        self.obs.lock().unwrap().clone()
    }

    async fn stop_active_turn(&self, _recipient: &SessionId, _mode: StopMode) -> PortResult<()> {
        self.stop_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(delay) = self.settle_after_stop_error {
            let obs = self.obs.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let mut guard = obs.lock().unwrap();
                guard.state = TurnState::VerifiedIdle;
                if let Some(stamp) = guard.stamp.as_mut() {
                    stamp.revision += 1;
                }
            });
        }
        if let Some(err) = self.stop_error.clone() {
            return Err(err);
        }
        Ok(())
    }

    async fn steer_observed(
        &self,
        _recipient: &SessionId,
        _text: String,
        _events: Arc<dyn EventSink>,
        _accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::SteerResponse> {
        if let Some(err) = self.steer_error.clone() {
            return Err(err);
        }
        Ok(nexus_contracts::SteerResponse {
            session_id: None,
            accepted: true,
            delivery: nexus_contracts::SteerDelivery::Steered,
            turn_id: None,
        })
    }
}

/// T-1789 (1) & (4): Across headless Codex, Claude, and agy, a cancel adapter error followed by
/// the turn ending (`VerifiedIdle`) within the settle window must settle cleanly as Stopped
/// (`reason: "idle"`), emit `TurnEnd`, publish `VerifiedIdle`, and flip stale `busy` -> `online`.
/// Only when the turn genuinely keeps running past the window may Stop return the adapter error.
#[tokio::test]
async fn cancel_error_followed_by_turn_end_settles_stopped_across_harnesses() {
    for harness in ["codex", "claude", "antigravity"] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let sid = SessionId(format!("s_t1789_err_{harness}"));
        let aid = format!("a_t1789_err_{harness}");
        let name = format!("worker-{harness}");
        seed_agent(&store, &aid, &name, &sid, harness).await;

        let obs = Arc::new(Mutex::new(TurnObservation {
            state: TurnState::NativeOpen,
            stamp: Some(TurnObservationStamp {
                owner: format!("owner-{harness}"),
                revision: 4,
            }),
            steer_capability: SteerCapability::NativeSteer,
            ..Default::default()
        }));
        let stop_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let exec = Arc::new(Exec {
            obs: obs.clone(),
            stop_calls: stop_calls.clone(),
            stop_error: Some(nexus_contracts::ContractError {
                code: -32004,
                message: "adapter error: session/cancel returned error".into(),
            }),
            settle_after_stop_error: Some(Duration::from_millis(60)),
            steer_error: None,
        });
        let publisher = GatewayStreamPublisher::new(16);
        let mut frames = publisher.subscribe();
        let mut state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec)
            .with_stop_error_settle_window(Duration::from_millis(400));
        state.ws = state.ws.with_gateway_stream(publisher);
        let mut ws_rx = state.ws.subscribe();

        state
            .ws
            .emit(WsEvent::AgentUpdate {
                session_id: sid.clone(),
                kind: AgentUpdateKind::UserInput,
                data: json!({ "text": "run task" }),
            })
            .await;

        let resp = route_request(
            &state,
            Some(local_operator()),
            serde_json::from_value(json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "interrupt",
                "params": {
                    "name": name,
                    "target": sid.0,
                    "agentId": aid,
                    "expectedSessionId": sid.0,
                    "clientMessageId": format!("cm_err_ok_{harness}")
                }
            }))
            .unwrap(),
        )
        .await;
        assert!(
            resp.error.is_none(),
            "{harness}: cancel error followed by VerifiedIdle must settle Stopped, got {:?}",
            resp.error
        );
        assert_eq!(resp.result.as_ref().unwrap()["reason"], json!("idle"));
        assert_eq!(stop_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        let mut saw_idle_wake = false;
        while let Ok(frame) = frames.try_recv() {
            if matches!(
                frame,
                GatewayStreamFrame::TurnObservation {
                    ref session_id,
                    ref observation,
                    ..
                } if session_id == &sid.0 && observation.state == TurnState::VerifiedIdle
            ) {
                saw_idle_wake = true;
            }
        }
        assert!(saw_idle_wake, "{harness}: must publish VerifiedIdle wake");
        let mut saw_turn_end = false;
        while let Ok(notif) = ws_rx.try_recv() {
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
        }
        assert!(saw_turn_end, "{harness}: must emit definite TurnEnd");
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .unwrap()
                .presence
                .as_deref(),
            Some("online"),
            "{harness}: presence must clear from busy to online"
        );
    }

    // Negative check: if the turn genuinely stays NativeOpen past the settle window, surface the
    // raw adapter error instead of falsely claiming Stopped.
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1789_stuck".into());
    seed_agent(&store, "a_t1789_stuck", "stuck-codex", &sid, "codex").await;
    let exec = Arc::new(Exec {
        obs: Arc::new(Mutex::new(TurnObservation {
            state: TurnState::NativeOpen,
            stamp: Some(TurnObservationStamp {
                owner: "owner-stuck".into(),
                revision: 1,
            }),
            steer_capability: SteerCapability::NativeSteer,
            ..Default::default()
        })),
        stop_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        stop_error: Some(nexus_contracts::ContractError {
            code: -32004,
            message: "adapter error: still running".into(),
        }),
        settle_after_stop_error: None,
        steer_error: None,
    });
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec)
        .with_stop_error_settle_window(Duration::from_millis(80));
    let resp = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "interrupt",
            "params": {
                "name": "stuck-codex",
                "target": sid.0,
                "agentId": "a_t1789_stuck",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_stuck"
            }
        }))
        .unwrap(),
    )
    .await;
    let err = resp.error.expect("stuck turn must surface real adapter error");
    assert!(
        err.message.contains("still running"),
        "expected raw adapter error, got {:?}",
        err.message
    );
}

/// T-1789 (2): Repeated Retry/Stop while a cancel observation is already pending must be
/// idempotent (1 adapter call, not 8).
#[tokio::test]
async fn retry_while_cancel_pending_is_idempotent() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1789_retry".into());
    seed_agent(&store, "a_t1789_retry", "timber-retry", &sid, "codex").await;

    let obs = Arc::new(Mutex::new(TurnObservation {
        state: TurnState::NativeOpen,
        stamp: Some(TurnObservationStamp {
            owner: "owner-retry".into(),
            revision: 7,
        }),
        steer_capability: SteerCapability::NativeSteer,
        ..Default::default()
    }));
    let stop_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let exec = Arc::new(Exec {
        obs: obs.clone(),
        stop_calls: stop_calls.clone(),
        stop_error: None,
        settle_after_stop_error: None,
        steer_error: None,
    });
    let state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec);

    // First Stop starts the pending stop observation and invokes stop_active_turn once.
    let first = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "interrupt",
            "params": {
                "name": "timber-retry",
                "target": sid.0,
                "agentId": "a_t1789_retry",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_retry_0"
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(first.error.is_none());
    assert_eq!(first.result.as_ref().unwrap()["interrupted"], json!(true));

    // Rapid retries while cancel is still pending must be idempotent no-ops (reason: cancel_pending).
    for idx in 1..=7 {
        let retry = route_request(
            &state,
            Some(local_operator()),
            serde_json::from_value(json!({
                "jsonrpc": "2.0",
                "id": 20 + idx,
                "method": "interrupt",
                "params": {
                    "name": "timber-retry",
                    "target": sid.0,
                    "agentId": "a_t1789_retry",
                    "expectedSessionId": sid.0,
                    "clientMessageId": format!("cm_retry_{idx}")
                }
            }))
            .unwrap(),
        )
        .await;
        assert!(retry.error.is_none());
        assert_eq!(
            retry.result.as_ref().unwrap()["reason"],
            json!("cancel_pending")
        );
    }
    assert_eq!(
        stop_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "retries during pending cancel must never fan out duplicate adapter stops"
    );

    // Once the turn finishes, the watch clears cleanly.
    {
        let mut guard = obs.lock().unwrap();
        guard.state = TurnState::VerifiedIdle;
        guard.stamp.as_mut().unwrap().revision += 1;
    }
    tokio::time::sleep(Duration::from_millis(60)).await;
    let after = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 30,
            "method": "interrupt",
            "params": {
                "name": "timber-retry",
                "target": sid.0,
                "agentId": "a_t1789_retry",
                "expectedSessionId": sid.0,
                "clientMessageId": "cm_after_idle"
            }
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(after.result.as_ref().unwrap()["reason"], json!("idle"));
}

/// T-1789 (4): When `route_steer` is rejected with `ACTIVE_TURN_REQUIRED`, Nexus immediately
/// publishes a monotonically newer `VerifiedIdle` observation and clears stale `busy` presence.
#[tokio::test]
async fn steer_active_turn_required_clears_stale_busy_and_publishes_verified_idle() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let sid = SessionId("s_t1789_steer".into());
    seed_agent(&store, "a_t1789_steer", "timber-steer", &sid, "codex").await;
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let mut frames = publisher.subscribe();
    let exec = Arc::new(Exec {
        obs: Arc::new(Mutex::new(TurnObservation {
            state: TurnState::Unknown,
            stamp: Some(TurnObservationStamp {
                owner: "owner-timber".into(),
                revision: 5,
            }),
            steer_capability: SteerCapability::NativeSteer,
            ..Default::default()
        })),
        stop_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        stop_error: None,
        settle_after_stop_error: None,
        steer_error: Some(nexus_contracts::ContractError {
            code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
            message: "no active turn to steer".into(),
        }),
    });
    let mut state = AppState::wire_with_turn_exec(store.clone(), &Config::default(), exec);
    state.ws = state.ws.with_gateway_stream(publisher);

    let resp = route_request(
        &state,
        Some(local_operator()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 40,
            "method": "steer",
            "params": {
                "name": "timber-steer",
                "agentId": "a_t1789_steer",
                "expectedSessionId": sid.0,
                "text": "hello",
                "clientMessageId": "cm_steer_1"
            }
        }))
        .unwrap(),
    )
    .await;
    let err = resp.error.expect("steer must return ACTIVE_TURN_REQUIRED");
    assert_eq!(err.code, nexus_contracts::codes::ACTIVE_TURN_REQUIRED);

    let mut saw_verified_idle_bumped = false;
    while let Ok(frame) = frames.try_recv() {
        if let GatewayStreamFrame::TurnObservation {
            session_id,
            observation,
            ..
        } = frame
        {
            if session_id == sid.0
                && observation.state == TurnState::VerifiedIdle
                && observation.revision.is_some_and(|rev| rev > 5)
            {
                saw_verified_idle_bumped = true;
            }
        }
    }
    assert!(
        saw_verified_idle_bumped,
        "ACTIVE_TURN_REQUIRED must publish VerifiedIdle with revision > 5 so Lens accepts it"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .presence
            .as_deref(),
        Some("online"),
        "ACTIVE_TURN_REQUIRED must clear stale busy presence to online"
    );
}
