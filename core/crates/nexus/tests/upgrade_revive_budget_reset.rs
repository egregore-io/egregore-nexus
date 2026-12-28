//! Regression tests for daemon-upgrade startup-revive budget reset and same-session recovery.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::AppState;
use nexus_agent::adapter::{Adapter, AdapterInjectError, StreamEvent};
use nexus_agent::AdapterRegistry;
use nexus_common::{now, Config, NexusError};
use nexus_contracts::{
    HarnessId, RuntimeSupervisionReason, RuntimeSupervisionReport, RuntimeSupervisionState,
    SessionId,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, HarnessDesiredState, HarnessSupervision, IdentitySessions,
    NewAgent, NewAgentRuntime, NewIdentitySession, NewSession, Sessions, StartupReviveCandidate,
    StartupReviveCandidateState, StartupReviveNoticeStatus, StartupReviveState,
};
use nexus_store::{DaemonStore, Store};

#[derive(Clone, Default)]
struct ResumeRecorder {
    resumed_keys: Arc<Mutex<Vec<String>>>,
}

struct RecordingAdapter {
    recorder: ResumeRecorder,
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl Adapter for RecordingAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.alive.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn resume(&self, key: &str) -> Result<(), NexusError> {
        self.recorder
            .resumed_keys
            .lock()
            .unwrap()
            .push(key.to_string());
        self.alive.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn new_session_only(&self) -> Result<(), NexusError> {
        if !self.alive.load(Ordering::SeqCst) {
            return Err(NexusError::Adapter("not connected".into()));
        }
        Ok(())
    }

    async fn inject(&self, _prompt: String) -> Result<(), AdapterInjectError> {
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    async fn kill(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }
}

fn registry_with_recorder(recorder: ResumeRecorder) -> AdapterRegistry {
    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("other").unwrap(),
        Arc::new(move |_ctx| {
            Arc::new(RecordingAdapter {
                recorder: recorder.clone(),
                alive: Arc::new(AtomicBool::new(false)),
            })
        }),
    );
    reg
}

fn revive_config() -> Config {
    let mut c = Config::default();
    c.revive_on_startup = true;
    c.revive_max_attempts = 3;
    c.revive_base_backoff_ms = 20;
    c.revive_max_backoff_ms = 100;
    c.revive_attempt_timeout_ms = 5_000;
    c.revive_crash_loop_window_ms = 50;
    c
}

async fn seed_acp_agent(store: &Store, aid: &str, name: &str, sid: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: "proj".into(),
            name: Some(name.into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .expect("create agent");
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.into(),
            agent_id: aid.into(),
            harness: "other".into(),
            transport: Some("acp".into()),
            cwd: Some("/tmp".into()),
            presence: Some("offline".into()),
            active: false,
        })
        .await
        .expect("create runtime");
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(sid.into()),
            kind: "agent".into(),
            name: Some(name.into()),
            project: "proj".into(),
            client_key: Some(format!("ck_{sid}")),
            agent: Some("other".into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some(format!("native_{sid}")),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
        })
        .await
        .expect("create session");
    Sessions::new(store)
        .set_agent_id(&SessionId(sid.into()), aid)
        .await
        .expect("bind agent_id");
    if store.has_split_authority() {
        IdentitySessions::new(store)
            .upsert(NewIdentitySession {
                runtime_id: sid.into(),
                agent_id: aid.into(),
                project: "proj".into(),
                harness: "other".into(),
                mode: "headless".into(),
                backend: None,
                cwd: Some("/tmp".into()),
                native_resume_key: Some(format!("native_{sid}")),
                client_key: Some(format!("ck_{sid}")),
            })
            .await
            .expect("upsert capsule");
    }
}

async fn wait_for<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if pred().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for condition"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn upgraded_daemon_boot_resets_transient_failed_revive_budget_and_resumes_same_session() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let cfg = revive_config();

    let (aid_tr, sid_tr) = ("a_revive_transient", "s_revive_transient");
    let (aid_nt, sid_nt) = ("a_revive_nontransient", "s_revive_nontransient");
    let (aid_st, sid_st) = ("a_revive_stopped", "s_revive_stopped");

    seed_acp_agent(&store, aid_tr, "transient-agent", sid_tr).await;
    seed_acp_agent(&store, aid_nt, "nontransient-agent", sid_nt).await;
    seed_acp_agent(&store, aid_st, "stopped-agent", sid_st).await;

    let ts = now();
    let ds = DaemonState::new(&store);
    ds.record_startup_revive_operator_stop(sid_st, Some(aid_st), ts)
        .await
        .unwrap();
    ds.update_startup_revive_state("seed_failed_candidates", ts, |plan| {
        *plan = Some(StartupReviveState {
            boot_epoch: "boot_1_old_binary".into(),
            candidates: vec![
                StartupReviveCandidate {
                    runtime_id: sid_tr.into(),
                    agent_id: aid_tr.into(),
                    session_id: sid_tr.into(),
                    harness: "other".into(),
                    transport: "acp".into(),
                    state: StartupReviveCandidateState::Failed,
                    attempts: 3,
                    notice_status: StartupReviveNoticeStatus::None,
                    reason_code: Some("attempt_timeout".into()),
                    supervision: Some(HarnessSupervision {
                        desired: HarnessDesiredState::Running,
                        generation: 10,
                        report: RuntimeSupervisionReport {
                            revision: 20,
                            state: RuntimeSupervisionState::Backoff,
                            restart_attempts: 3,
                            attempt_limit: 3,
                            updated_at_ms: ts - 600_000,
                            next_retry_at_ms: Some(ts - 300_000),
                            reason: Some(RuntimeSupervisionReason::RetryLimit),
                        },
                    }),
                },
                StartupReviveCandidate {
                    runtime_id: sid_nt.into(),
                    agent_id: aid_nt.into(),
                    session_id: sid_nt.into(),
                    harness: "other".into(),
                    transport: "acp".into(),
                    state: StartupReviveCandidateState::Failed,
                    attempts: 3,
                    notice_status: StartupReviveNoticeStatus::None,
                    reason_code: Some("invalid_resume_key".into()),
                    supervision: Some(HarnessSupervision {
                        desired: HarnessDesiredState::Running,
                        generation: 4,
                        report: RuntimeSupervisionReport {
                            revision: 8,
                            state: RuntimeSupervisionState::Capped,
                            restart_attempts: 3,
                            attempt_limit: 3,
                            updated_at_ms: ts - 600_000,
                            next_retry_at_ms: None,
                            reason: Some(RuntimeSupervisionReason::RetryLimit),
                        },
                    }),
                },
            ],
        });
    })
    .await
    .unwrap();

    // Boot 2: same binary (NO upgrade marker) -> crash-loop cap MUST remain intact.
    ds.set_boot_epoch("boot_2_same_binary", now()).await.unwrap();
    let rec2 = ResumeRecorder::default();
    let state2 = AppState::wire_with_registry(
        store.clone(),
        &cfg,
        registry_with_recorder(rec2.clone()),
    );
    state2.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(4), || async {
        ds.startup_revive_state()
            .await
            .ok()
            .flatten()
            .is_some_and(|p| p.boot_epoch == "boot_2_same_binary")
    })
    .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        rec2.resumed_keys.lock().unwrap().is_empty(),
        "same-binary reboot must not bypass crash-loop cap"
    );
    let plan2 = ds.startup_revive_state().await.unwrap().unwrap();
    let tr2 = plan2
        .candidates
        .iter()
        .find(|c| c.runtime_id == sid_tr)
        .unwrap();
    assert_eq!(tr2.state, StartupReviveCandidateState::Failed);
    assert_eq!(tr2.attempts, 3);
    state2.shutdown_startup_revive_coordinator().await;
    state2.teardown_owned_transports_for_shutdown().await;
    drop(state2);

    // Boot 3: upgraded binary -> transient failed budget resets and resumes the EXACT SAME session.
    let ts3 = now();
    ds.set_boot_epoch("boot_3_upgraded_binary", ts3)
        .await
        .unwrap();
    ds.set_upgrade_boot_epoch("boot_3_upgraded_binary", ts3)
        .await
        .unwrap();
    let rec3 = ResumeRecorder::default();
    let state3 = AppState::wire_with_registry(
        store.clone(),
        &cfg,
        registry_with_recorder(rec3.clone()),
    );
    state3.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(5), || async {
        ds.startup_revive_state()
            .await
            .ok()
            .flatten()
            .filter(|p| p.boot_epoch == "boot_3_upgraded_binary")
            .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid_tr))
            .is_some_and(|c| c.state == StartupReviveCandidateState::Respawned)
    })
    .await;

    let resumed3 = rec3.resumed_keys.lock().unwrap().clone();
    assert_eq!(
        resumed3,
        vec![format!("native_{sid_tr}")],
        "upgraded boot must resume ONLY the transient-failed agent into its exact same native session"
    );
    let plan3 = ds.startup_revive_state().await.unwrap().unwrap();
    let nt3 = plan3
        .candidates
        .iter()
        .find(|c| c.runtime_id == sid_nt)
        .unwrap();
    assert_eq!(
        nt3.state,
        StartupReviveCandidateState::Failed,
        "non-transient failure must not be reset on upgrade"
    );
    let st3 = plan3.candidates.iter().find(|c| c.runtime_id == sid_st);
    assert!(
        st3.is_none_or(|c| c.state == StartupReviveCandidateState::Skipped),
        "operator_stopped agent must stay skipped on upgrade"
    );
    state3.shutdown_startup_revive_coordinator().await;
    state3.teardown_owned_transports_for_shutdown().await;
    drop(state3);

    // Boot 4: subsequent normal restart (same binary) automatically resumes the SAME session again.
    ds.set_boot_epoch("boot_4_normal_restart", now())
        .await
        .unwrap();
    let rec4 = ResumeRecorder::default();
    let state4 = AppState::wire_with_registry(
        store.clone(),
        &cfg,
        registry_with_recorder(rec4.clone()),
    );
    state4.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(5), || async {
        ds.startup_revive_state()
            .await
            .ok()
            .flatten()
            .filter(|p| p.boot_epoch == "boot_4_normal_restart")
            .and_then(|p| p.candidates.into_iter().find(|c| c.runtime_id == sid_tr))
            .is_some_and(|c| c.state == StartupReviveCandidateState::Respawned)
    })
    .await;
    assert_eq!(
        rec4.resumed_keys.lock().unwrap().as_slice(),
        &[format!("native_{sid_tr}")],
        "normal restart must automatically resume the exact same session"
    );

    state4.shutdown_startup_revive_coordinator().await;
    state4.teardown_owned_transports_for_shutdown().await;
}
