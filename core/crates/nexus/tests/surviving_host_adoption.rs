//! T-1025: graceful daemon detach must not strand a live native host behind a spawn cap.
#![cfg(unix)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nexus::cli::ambient::TestEnvGuard;
use nexus::daemon::AppState;
use nexus_common::{now, Config};
use nexus_contracts::{
    RuntimeSupervisionReason, RuntimeSupervisionReport, RuntimeSupervisionState, SessionId,
};
use nexus_mux::MuxHostConfig;
use nexus_pty::MuxHarness;
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, HarnessDesiredState, HarnessSupervision, IdentitySessions,
    NewAgent, NewAgentRuntime, NewIdentitySession, StartupReviveCandidate,
    StartupReviveCandidateState as State, StartupReviveNoticeStatus, StartupReviveState,
};
use nexus_store::{DaemonStore, Store};

const SID: &str = "s_t1025_survivor";
const AID: &str = "a_t1025_survivor";
const ATTEMPTS: u32 = 4;

fn config() -> Config {
    Config {
        revive_on_startup: true,
        revive_max_attempts: 3,
        revive_attempt_timeout_ms: 2_000,
        revive_crash_loop_window_ms: 60_000,
        ..Config::default()
    }
}

async fn seed(store: &Store, home: &Path, harness: &str, stopped: bool) {
    let cwd = home.to_string_lossy().into_owned();
    Agents::new(store)
        .create(NewAgent {
            agent_id: AID.into(),
            project: "test".into(),
            name: Some("survivor".into()),
            default_harness: Some(harness.into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: SID.into(),
            agent_id: AID.into(),
            harness: harness.into(),
            cwd: Some(cwd.clone()),
            transport: Some("pty".into()),
            presence: Some("offline".into()),
            active: false,
        })
        .await
        .unwrap();
    IdentitySessions::new(store)
        .upsert(NewIdentitySession {
            runtime_id: SID.into(),
            agent_id: AID.into(),
            project: "test".into(),
            harness: harness.into(),
            mode: "headed".into(),
            backend: Some("mux".into()),
            cwd: Some(cwd),
            native_resume_key: Some("native_t1025".into()),
            client_key: Some("ck_t1025".into()),
        })
        .await
        .unwrap();
    AgentRuntimes::new(store).stop(SID).await.unwrap();
    DaemonState::new(store)
        .mutate_startup_revive_tx("t1025_seed", now(), |plan, stops| {
            *plan = Some(StartupReviveState {
                boot_epoch: "old_boot".into(),
                candidates: vec![StartupReviveCandidate {
                    runtime_id: SID.into(),
                    agent_id: AID.into(),
                    session_id: SID.into(),
                    harness: harness.into(),
                    transport: "pty".into(),
                    state: State::Failed,
                    attempts: ATTEMPTS,
                    notice_status: StartupReviveNoticeStatus::None,
                    reason_code: Some("max_attempts_exceeded".into()),
                    supervision: Some(HarnessSupervision {
                        desired: if stopped {
                            HarnessDesiredState::OperatorStopped
                        } else {
                            HarnessDesiredState::Running
                        },
                        generation: 7,
                        report: RuntimeSupervisionReport {
                            revision: 11,
                            state: RuntimeSupervisionState::Backoff,
                            restart_attempts: ATTEMPTS,
                            attempt_limit: 3,
                            updated_at_ms: now(),
                            // Live-host adoption must not wait ten minutes for another *launch*.
                            next_retry_at_ms: Some(now() + 600_000),
                            reason: Some(RuntimeSupervisionReason::RetryLimit),
                        },
                    }),
                }],
            });
            if stopped {
                stops.insert(SID, AID);
            }
        })
        .await
        .unwrap();
}

async fn host(home: &Path, sid: &str) -> MuxHarness {
    let socket = nexus_mux::mux_socket_path(home, sid);
    let mut cfg = MuxHostConfig::new(
        sid,
        home,
        socket,
        uuid::Uuid::new_v4().to_string(),
        "/bin/sh",
    );
    // No native provider executable, credentials, model requests or installed service.
    cfg.args = vec!["-c".into(), "exec sleep 120".into()];
    cfg.cwd = Some(home.to_path_buf());
    MuxHarness::spawn_in_process(cfg).await.unwrap()
}

async fn candidate(store: &Store) -> StartupReviveCandidate {
    DaemonState::new(store)
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .into_iter()
        .find(|c| c.runtime_id == SID)
        .unwrap()
}

async fn wait_adopted(state: &AppState, store: &Store) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let c = candidate(store).await;
            if c.state == State::Adopted
                && state
                    .pty_supervisor()
                    .unwrap()
                    .transport()
                    .is_bound(&SessionId(SID.into()))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("live exact host must attach before the future retry deadline");
    let c = candidate(store).await;
    assert_eq!(
        c.attempts, ATTEMPTS,
        "adoption must not spend or reset the launch budget"
    );
    let report = c.supervision.unwrap().report;
    assert_eq!(report.state, RuntimeSupervisionState::Watching);
    assert_eq!(report.restart_attempts, ATTEMPTS);
    assert!(report.next_retry_at_ms.is_none());
    let rt = AgentRuntimes::new(store)
        .find_by_runtime_id(SID)
        .await
        .unwrap()
        .unwrap();
    assert!(rt.active && rt.stopped_at.is_none());
    assert_eq!(rt.presence.as_deref(), Some("online"));
}

async fn survives_two_boots(harness: &str) {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let db = dir.path().join("identity.db");
    let native = host(dir.path(), SID).await;
    let original = nexus_mux::read_manifest(dir.path(), SID).unwrap().unwrap();
    {
        let daemon = DaemonStore::open(db.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed(&store, dir.path(), harness, false).await;
    }
    for boot in ["boot_1", "boot_2"] {
        let daemon = DaemonStore::open(db.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        DaemonState::new(&store)
            .set_boot_epoch(boot, now())
            .await
            .unwrap();
        let state = AppState::wire_pty(store.clone(), &config());
        state.wait_for_runtime_identity_ready().await.unwrap();
        wait_adopted(&state, &store).await;
        assert_eq!(
            nexus_mux::read_manifest(dir.path(), SID).unwrap().unwrap(),
            original,
            "host/native PID, token, socket and incarnation must remain unchanged"
        );
        assert!(native.is_alive());
        state.teardown_owned_transports_for_shutdown().await;
        assert!(
            native.is_alive(),
            "graceful detach must not kill the native host"
        );
        let rt = AgentRuntimes::new(&store)
            .find_by_runtime_id(SID)
            .await
            .unwrap()
            .unwrap();
        assert!(!rt.active && rt.stopped_at.is_some());
        assert_eq!(candidate(&store).await.attempts, ATTEMPTS);
    }
    native.kill().unwrap();
}

#[tokio::test]
async fn capped_inactive_claude_host_is_adopted_across_two_boots_without_budget_reset() {
    Box::pin(survives_two_boots("claude")).await;
}

#[tokio::test]
async fn capped_inactive_agy_host_is_adopted_across_two_boots_without_budget_reset() {
    Box::pin(survives_two_boots("agy")).await;
}

#[tokio::test]
async fn absent_capped_host_retains_budget_and_future_launch_deadline() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "claude", false).await;
    let original_deadline = candidate(&store)
        .await
        .supervision
        .unwrap()
        .report
        .next_retry_at_ms;
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let c = candidate(&store).await;
    assert_eq!(c.state, State::Failed);
    assert_eq!(c.attempts, ATTEMPTS);
    assert_eq!(
        c.supervision.unwrap().report.next_retry_at_ms,
        original_deadline
    );
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(nexus_mux::read_manifest(dir.path(), SID).unwrap().is_none());
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn operator_stopped_host_is_neither_adopted_nor_killed() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let native = host(dir.path(), SID).await;
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "claude", true).await;
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(candidate(&store).await.state, State::Skipped);
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(native.is_alive());
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}

#[tokio::test]
async fn mismatched_live_host_session_is_neither_adopted_nor_killed() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let native = host(dir.path(), "s_t1025_foreign").await;
    let foreign = nexus_mux::read_manifest(dir.path(), "s_t1025_foreign")
        .unwrap()
        .unwrap();
    // Manifest pretends to own SID, while authenticated Hello still names the foreign session.
    let mut forged = foreign.clone();
    forged.session_id = SID.into();
    nexus_mux::write_manifest(dir.path(), &forged).unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "claude", false).await;
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(candidate(&store).await.state, State::Failed);
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(native.is_alive());
    assert_eq!(
        nexus_mux::read_manifest(dir.path(), "s_t1025_foreign")
            .unwrap()
            .unwrap(),
        foreign
    );
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}

#[tokio::test]
async fn disabled_agent_live_host_is_neither_adopted_nor_killed() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let native = host(dir.path(), SID).await;
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "claude", false).await;
    Agents::new(&store).disable(AID).await.unwrap();
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let c = candidate(&store).await;
    assert_eq!(c.state, State::Skipped);
    assert_eq!(c.attempts, ATTEMPTS);
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(native.is_alive());
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}

#[tokio::test]
async fn unauthenticated_live_host_is_neither_adopted_nor_killed() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let native = host(dir.path(), SID).await;
    let mut forged = nexus_mux::read_manifest(dir.path(), SID).unwrap().unwrap();
    forged.token = uuid::Uuid::new_v4().to_string();
    nexus_mux::write_manifest(dir.path(), &forged).unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "claude", false).await;
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let c = candidate(&store).await;
    assert_eq!(c.state, State::Failed);
    assert_eq!(c.attempts, ATTEMPTS);
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(native.is_alive());
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}

#[tokio::test]
async fn legacy_structured_bridge_host_is_not_adopted_as_plain_pty() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let native = host(dir.path(), SID).await;
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "codex", false).await;
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let c = candidate(&store).await;
    assert_eq!(c.state, State::Failed);
    assert_eq!(c.attempts, ATTEMPTS);
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(native.is_alive());
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}


/// Exact pre-upgrade failure state from 2026-12-05 (8 live agents):
/// Candidate enters reboot as `Adopted / Watching` with historical `attempts = 4 >= 3` and
/// `active = 0` from graceful shutdown. `merge_candidates` turns it into `Pending (attempts = 4)`.
/// On unfixed `origin/main`, `startup_revive.rs:973` enforces the respawn cap first, failing with
/// `max_attempts_exceeded` + `not_responding` instead of adopting the live mux host.
#[tokio::test]
async fn adopted_capped_host_reboot_pending_is_adopted_before_max_attempts_cap() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let db = dir.path().join("identity.db");
    let native = host(dir.path(), SID).await;
    let original = nexus_mux::read_manifest(dir.path(), SID).unwrap().unwrap();
    {
        let daemon = DaemonStore::open(db.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed(&store, dir.path(), "claude", false).await;
        DaemonState::new(&store)
            .mutate_startup_revive_tx("t1025_seed_adopted", now(), |plan, _| {
                if let Some(c) = plan
                    .as_mut()
                    .and_then(|p| p.candidates.iter_mut().find(|c| c.runtime_id == SID))
                {
                    c.state = State::Adopted;
                    c.reason_code = None;
                    if let Some(sup) = c.supervision.as_mut() {
                        sup.report.state = RuntimeSupervisionState::Watching;
                        sup.report.reason = None;
                        sup.report.next_retry_at_ms = None;
                    }
                }
            })
            .await
            .unwrap();
    }
    let daemon = DaemonStore::open(db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    DaemonState::new(&store)
        .set_boot_epoch("boot_adopted_capped", now())
        .await
        .unwrap();
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_adopted(&state, &store).await;
    assert_eq!(
        nexus_mux::read_manifest(dir.path(), SID).unwrap().unwrap(),
        original,
        "host/native PID, token, socket and incarnation must remain unchanged"
    );
    assert!(native.is_alive());
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}

#[tokio::test]
async fn hermes_gateway_bridge_host_is_not_adopted_as_plain_pty() {
    let dir = tempfile::Builder::new().prefix("p25-").tempdir().unwrap();
    let home = dir.path().to_string_lossy().into_owned();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(home.as_str()))]);
    let native = host(dir.path(), SID).await;
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed(&store, dir.path(), "hermes", false).await;
    let state = AppState::wire_pty(store.clone(), &config());
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let c = candidate(&store).await;
    assert_eq!(c.state, State::Failed);
    assert_eq!(c.attempts, ATTEMPTS);
    assert!(!state
        .pty_supervisor()
        .unwrap()
        .transport()
        .is_bound(&SessionId(SID.into())));
    assert!(native.is_alive());
    state.teardown_owned_transports_for_shutdown().await;
    native.kill().unwrap();
}
