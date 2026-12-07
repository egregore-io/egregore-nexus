//! T-1096 repro and regression coverage (public integration surface):
//! An `Adopted` runtime that has been stably `Watching` for `>= crash_loop_window_ms` must reset
//! stale `attempts` to `0` on a fresh boot/reboot so it respawns immediately instead of entering
//! 10-20 min backoff, while freshly-adopted (`< crash_loop_window_ms`) runtimes still preserve
//! prior failure counts (repro of `PA` / `paul` at 2026-12-07 10:32:22).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::AppState;
use nexus_agent::adapter::{Adapter, AdapterInjectError, StreamEvent};
use nexus_agent::AdapterRegistry;
use nexus_common::{now, Config, NexusError};
use nexus_contracts::{
    HarnessId, RuntimeSupervisionReport, RuntimeSupervisionState as Health, SessionId,
};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, HarnessDesiredState, HarnessSupervision, IdentitySessions,
    NewAgent, NewAgentRuntime, NewIdentitySession, NewSession, Sessions, StartupReviveCandidate,
    StartupReviveCandidateState as CState, StartupReviveNoticeStatus, StartupReviveState,
};
use nexus_store::{DaemonStore, Store};

fn unique_split_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "nx-t1096-{label}-{}-{nanos}.db",
        std::process::id()
    ))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        let _ = std::fs::remove_file(p);
    }
}

fn fast_config() -> Config {
    let mut c = Config::default();
    c.revive_on_startup = true;
    c.revive_max_concurrency = 2;
    c.revive_max_attempts = 3;
    c.revive_base_backoff_ms = 50;
    c.revive_max_backoff_ms = 200;
    c.revive_attempt_timeout_ms = 2_000;
    c.revive_crash_loop_window_ms = 200;
    c
}

#[derive(Clone, Default)]
struct ProbeState {
    spawns: Arc<AtomicUsize>,
}

struct ProbeAdapter {
    state: ProbeState,
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl Adapter for ProbeAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.state.spawns.fetch_add(1, Ordering::SeqCst);
        self.alive.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn resume(&self, _key: &str) -> Result<(), NexusError> {
        self.open_session().await
    }

    async fn new_session_only(&self) -> Result<(), NexusError> {
        if !self.alive.load(Ordering::SeqCst) {
            return Err(NexusError::Adapter("fixture not connected".into()));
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

fn registry_with_probe(probe: ProbeState) -> AdapterRegistry {
    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("other").unwrap(),
        Arc::new(move |_ctx| {
            Arc::new(ProbeAdapter {
                state: probe.clone(),
                alive: Arc::new(AtomicBool::new(false)),
            }) as Arc<dyn Adapter>
        }),
    );
    reg
}

async fn seed_live_acp(store: &Store, aid: &str, name: &str, sid: &str) {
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
            presence: Some("online".into()),
            active: true,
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
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
            libsql::params![sid],
        )
        .await
        .expect("mark active");
}

fn watching_supervision(attempts: u32, updated_at_ms: i64) -> HarnessSupervision {
    HarnessSupervision {
        desired: HarnessDesiredState::Running,
        generation: 1,
        report: RuntimeSupervisionReport {
            revision: 10,
            state: Health::Watching,
            restart_attempts: attempts,
            attempt_limit: 3,
            reason: None,
            next_retry_at_ms: None,
            updated_at_ms,
        },
    }
}

async fn wait_for<F, Fut>(timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if pred().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("condition not met within {timeout:?}");
}

/// Repro (`PA` / `paul` at 2026-12-07 10:32:22 reboot):
/// An `Adopted` runtime that was stably `Watching` for `>= crash_loop_window_ms` must reset
/// `attempts = 0` on reboot so it respawns immediately, while a freshly-adopted runtime
/// (`< crash_loop_window_ms`) still preserves prior failures.
#[tokio::test]
async fn t1096_stable_adopted_runtime_resets_attempts_on_reboot_while_fresh_adopted_preserves() {
    let path = unique_split_path("stable-adopted-reboot");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_stable", "pa-stable", "s_stable").await;
    seed_live_acp(&store, "a_fresh", "pa-fresh", "s_fresh").await;

    let ts = now();
    let long_ago = ts - 600_000; // 10 min of healthy Watching >> crash_loop_window_ms (200ms)
    DaemonState::new(&store)
        .update_startup_revive_state("seed_adopted_pair", ts, |plan| {
            *plan = Some(StartupReviveState {
                boot_epoch: "boot_prev".into(),
                candidates: vec![
                    StartupReviveCandidate {
                        runtime_id: "s_stable".into(),
                        agent_id: "a_stable".into(),
                        session_id: "s_stable".into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Adopted,
                        attempts: 5,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(watching_supervision(5, long_ago)),
                    },
                    StartupReviveCandidate {
                        runtime_id: "s_fresh".into(),
                        agent_id: "a_fresh".into(),
                        session_id: "s_fresh".into(),
                        harness: "other".into(),
                        transport: "acp".into(),
                        state: CState::Adopted,
                        attempts: 5,
                        notice_status: StartupReviveNoticeStatus::None,
                        reason_code: None,
                        supervision: Some(watching_supervision(5, ts + 60_000)),
                    },
                ],
            });
        })
        .await
        .unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_t1096_reboot", now())
        .await
        .unwrap();

    let probe = ProbeState::default();
    let cfg = fast_config();
    let state = AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
    state.wait_for_runtime_identity_ready().await.unwrap();

    wait_for(Duration::from_secs(5), || async {
        let Some(plan) = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let stable_done = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == "s_stable")
            .is_some_and(|c| matches!(c.state, CState::Respawned | CState::Failed));
        let fresh_done = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == "s_fresh")
            .is_some_and(|c| matches!(c.state, CState::Respawned | CState::Failed));
        stable_done && fresh_done
    })
    .await;

    let plan = DaemonState::new(&store)
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap();
    let stable = plan
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_stable")
        .unwrap();
    assert_eq!(
        stable.state,
        CState::Respawned,
        "stably watching Adopted runtime must reset attempts on reboot and respawn immediately (got {:?}, att={}, reason={:?})",
        stable.state,
        stable.attempts,
        stable.reason_code
    );
    assert_eq!(stable.attempts, 1);

    let fresh = plan
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_fresh")
        .unwrap();
    assert_eq!(
        fresh.state,
        CState::Failed,
        "freshly adopted runtime without sustained stability must preserve prior failure budget"
    );
    assert_eq!(fresh.attempts, 5);

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
}
