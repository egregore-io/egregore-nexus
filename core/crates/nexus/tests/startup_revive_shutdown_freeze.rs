//! Regression tests for T-241: freezing startup-revive recovery intent against
//! background heartbeat-keeper and stale-presence writers during daemon shutdown.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nexus::daemon::app::AppState;
use nexus::daemon::command_worker;
use nexus_common::Config;
use nexus_contracts::ids::{AgentId, SessionId};
use nexus_contracts::{
    AgentTurnExecutionPort, Caller, HarnessId, NexusBatch, PortResult, RemoveRequest,
    RemoveResponse, SpawnRequest, SpawnResponse, Tier,
};
use nexus_store::repos::{Agents, DaemonState, NewAgent};
use nexus_store::Store;

const PROJECT: &str = "default";

struct ControllableProbeExec {
    alive: Mutex<HashMap<SessionId, Option<bool>>>,
}

impl ControllableProbeExec {
    fn new() -> Self {
        Self {
            alive: Mutex::new(HashMap::new()),
        }
    }

    fn set_probe(&self, session: &SessionId, state: Option<bool>) {
        self.alive.lock().unwrap().insert(session.clone(), state);
    }
}

#[async_trait::async_trait]
impl AgentTurnExecutionPort for ControllableProbeExec {
    async fn inject_turn(&self, _recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
        Ok(())
    }

    async fn launch(&self, req: SpawnRequest) -> PortResult<SpawnResponse> {
        Ok(SpawnResponse {
            session_id: req
                .name
                .map(SessionId)
                .unwrap_or_else(|| SessionId("s_stub".to_string())),
                agent_id: None,
                state: None,
        })
    }

    async fn remove(&self, req: RemoveRequest) -> PortResult<RemoveResponse> {
        Ok(RemoveResponse {
            name: Some(req.name),
            status: "removed".to_string(),
        })
    }

    fn is_harness_alive(&self, session: &SessionId) -> Option<bool> {
        self.alive.lock().unwrap().get(session).copied().flatten()
    }
}

fn hid(name: &str) -> HarnessId {
    HarnessId::new(name).unwrap()
}

fn admin_caller() -> Caller {
    Caller {
        session: SessionId("s_human_admin".to_string()),
        agent_id: None,
        name: "operator".to_string(),
        tier: Tier::Admin,
        project: PROJECT.to_string(),
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

async fn seed_eligible_agent(
    state: &AppState,
    store: &Store,
    agent_id: &str,
    session_id: &str,
    name: &str,
    harness: &str,
    transport: &str,
) -> SessionId {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.to_string(),
            project: PROJECT.to_string(),
            name: Some(name.to_string()),
            default_harness: Some(harness.to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    let sid = SessionId(session_id.to_string());
    state
        .register_and_wake(
            &sid,
            agent_id,
            Some(name),
            PROJECT,
            hid(harness),
            None,
            &format!("ck_{name}"),
            None,
            transport,
            None,
        )
        .await
        .unwrap();
    sid
}

async fn captured_candidate_ids(store: &Store) -> Vec<String> {
    let mut ids: Vec<String> = DaemonState::new(store)
        .startup_revive_state()
        .await
        .unwrap()
        .map(|plan| plan.candidates.into_iter().map(|c| c.runtime_id).collect())
        .unwrap_or_default();
    ids.sort();
    ids
}

#[tokio::test]
async fn shutdown_freeze_prevents_heartbeat_keeper_from_erasing_headed_candidate_during_drain() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 80; // keeper ticks every 40ms
    config.revive_on_startup = true;

    let probe = Arc::new(ControllableProbeExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let headed_sid = seed_eligible_agent(
        &state,
        &store,
        "a_headed_agy",
        "s_headed_agy",
        "headed-agy",
        "antigravity",
        "pty",
    )
    .await;
    let acp_sid = seed_eligible_agent(
        &state,
        &store,
        "a_headless_acp",
        "s_headless_acp",
        "headless-acp",
        "claude",
        "acp",
    )
    .await;

    probe.set_probe(&headed_sid, Some(true));
    probe.set_probe(&acp_sid, None); // ACP has no OS-subprocess liveness probe

    // Signal/accepted shutdown begins (as in main.rs before command drain).
    command_worker::begin_shutdown(&state).await;

    // Simulate systemd control-group SIGTERM killing the headed PTY child immediately
    // while the daemon is still draining commands/active turns before transport teardown.
    probe.set_probe(&headed_sid, Some(false));
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Also prove a direct dead-harness probe callback during shutdown cannot erase witnesses.
    state.handle_dead_harness_probe(&headed_sid).await.unwrap();

    state.teardown_owned_transports_for_shutdown().await;

    assert_eq!(
        captured_candidate_ids(&store).await,
        vec![headed_sid.0.clone(), acp_sid.0.clone()],
        "both headed PTY and headless ACP runtimes must survive into the shutdown revive snapshot"
    );
}

#[tokio::test]
async fn shutdown_freeze_prevents_stale_presence_reconciler_from_erasing_candidates() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 80; // reconciler ticks every 40ms
    config.revive_on_startup = true;

    let probe = Arc::new(ControllableProbeExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let headed_sid = seed_eligible_agent(
        &state,
        &store,
        "a_headed_stale",
        "s_headed_stale",
        "headed-stale",
        "antigravity",
        "pty",
    )
    .await;
    probe.set_probe(&headed_sid, Some(true));

    // Enter shutdown, then age the heartbeat past heartbeat_ttl_ms so the session would look
    // stale to any background presence reconciler still running during command drain.
    command_worker::begin_shutdown(&state).await;
    let stale_ts = nexus_common::now() - 60_000;
    store
        .conn
        .execute(
            "UPDATE sessions SET last_heartbeat = ?2 WHERE session_id = ?1",
            (headed_sid.0.clone(), stale_ts),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE agent_runtimes SET last_heartbeat = ?2 WHERE runtime_id = ?1",
            (headed_sid.0.clone(), stale_ts),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Even an explicit stale-presence reconcile pass must be fenced after shutdown begins.
    state.reconcile_stale_presence_once().await.unwrap();

    state.teardown_owned_transports_for_shutdown().await;

    assert_eq!(
        captured_candidate_ids(&store).await,
        vec![headed_sid.0.clone()],
        "stale-presence reconciliation during shutdown drain must not erase live revive candidates"
    );
}

#[tokio::test]
async fn shutdown_freeze_still_respects_explicit_operator_stop_during_drain() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 80;
    config.revive_on_startup = true;

    let probe = Arc::new(ControllableProbeExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let op = admin_caller();

    let keep_sid = seed_eligible_agent(
        &state,
        &store,
        "a_keep_headed",
        "s_keep_headed",
        "keep-headed",
        "antigravity",
        "pty",
    )
    .await;
    let stop_sid = seed_eligible_agent(
        &state,
        &store,
        "a_stop_headed",
        "s_stop_headed",
        "stop-headed",
        "claude",
        "pty",
    )
    .await;
    probe.set_probe(&keep_sid, Some(true));
    probe.set_probe(&stop_sid, Some(true));

    command_worker::begin_shutdown(&state).await;

    // An already-accepted explicit operator stop draining during shutdown must still
    // take effect and exclude that agent from startup revive, while keep-headed survives
    // even if its child dies during drain.
    probe.set_probe(&keep_sid, Some(false));
    state
        .remove_agent(
            &op,
            Some(&AgentId("a_stop_headed".to_string())),
            "stop-headed",
            true,
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(160)).await;

    state.teardown_owned_transports_for_shutdown().await;

    assert_eq!(
        captured_candidate_ids(&store).await,
        vec![keep_sid.0.clone()],
        "explicit operator stop must remain excluded while surviving headed runtime is captured"
    );
}

#[tokio::test]
async fn shutdown_entry_blocked_on_ingress_preserves_post_entry_dead_probe() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 80; // keeper ticks every 40ms
    config.revive_on_startup = true;

    let probe = Arc::new(ControllableProbeExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = seed_eligible_agent(
        &state,
        &store,
        "a_cutoff",
        "s_cutoff",
        "cutoff",
        "antigravity",
        "pty",
    )
    .await;
    probe.set_probe(&sid, Some(true));

    // Hold store.write_lock() to simulate an already-accepted ingress transaction
    // when the shutdown signal enters begin_shutdown().
    let ingress = store.write_lock().lock_owned().await;
    let shutdown = command_worker::begin_shutdown(&state);
    tokio::pin!(shutdown);
    assert!(
        futures::poll!(&mut shutdown).is_pending(),
        "shutdown has entered and must wait for the in-flight ingress transaction"
    );

    // The harness dies ONLY after shutdown entry, while begin_shutdown() is waiting on ingress.
    probe.set_probe(&sid, Some(false));
    tokio::time::sleep(Duration::from_millis(160)).await;

    let before = nexus_store::repos::AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert!(
        before.active && before.stopped_at.is_none(),
        "recovery witness must remain live while shutdown waits on ingress"
    );

    drop(ingress);
    shutdown.await;
    state.teardown_owned_transports_for_shutdown().await;

    assert_eq!(
        captured_candidate_ids(&store).await,
        vec![sid.0.clone()],
        "post-entry dead probe must not erase candidate while shutdown waits on ingress"
    );
}

#[tokio::test]
async fn legitimate_dead_probe_settled_before_shutdown_stays_excluded() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 600_000;
    config.revive_on_startup = true;

    let probe = Arc::new(ControllableProbeExec::new());
    let state = AppState::wire_with_turn_exec(store.clone(), &config, probe.clone());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let sid = seed_eligible_agent(
        &state,
        &store,
        "a_before",
        "s_before",
        "before",
        "antigravity",
        "pty",
    )
    .await;
    probe.set_probe(&sid, Some(false));
    state.handle_dead_harness_probe(&sid).await.unwrap();

    command_worker::begin_shutdown(&state).await;
    state.teardown_owned_transports_for_shutdown().await;

    assert!(
        captured_candidate_ids(&store).await.is_empty(),
        "legitimate pre-shutdown dead runtime must remain excluded from startup revive"
    );
}
