//! Focused integration tests for T-114 CP2 (two-stage transport split, coordinator lifecycle,
//! silent boot, Step 0 conflict-before-adoption, tmux-free defaults, pending-mail overlap,
//! and `DaemonStatus` surfacing).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::AppState;
use nexus_agent::adapter::{Adapter, AdapterInjectError, StreamEvent};
use nexus_agent::AdapterRegistry;
use nexus_common::{now, Config, HookGatewayMode, NexusError};
use nexus_contracts::{Caller, HarnessId, SessionId, SpawnRequest, Tier};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, IdentitySessions, Inbox, NewAgent, NewAgentRuntime,
    NewSession, Sessions, StartupReviveCandidate, StartupReviveCandidateState,
    StartupReviveNoticeStatus, StartupReviveState,
};
use nexus_store::{DaemonStore, Store};
use tokio::sync::Notify;

fn unique_split_path(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("nx-cp2-{label}-{}-{nanos}.db", std::process::id()))
}

fn cleanup_db(path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let p = PathBuf::from(format!("{}{}", path.display(), suffix));
        let _ = std::fs::remove_file(p);
    }
}

fn fast_config(revive_on_startup: bool) -> Config {
    let mut c = Config::default();
    c.revive_on_startup = revive_on_startup;
    c.revive_max_concurrency = 2;
    c.revive_max_attempts = 3;
    c.revive_base_backoff_ms = 100;
    c.revive_max_backoff_ms = 300;
    c.revive_attempt_timeout_ms = 1_500;
    c.revive_crash_loop_window_ms = 1_000;
    c
}

fn admin_caller(project: &str) -> Caller {
    Caller {
        session: SessionId("s_admin".into()),
        agent_id: None,
        name: "operator".into(),
        tier: Tier::Admin,
        project: project.into(),
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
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
    if store.has_split_authority() {
        IdentitySessions::new(store)
            .upsert(nexus_store::repos::NewIdentitySession {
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
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
            libsql::params![sid],
        )
        .await
        .expect("mark active");
}

#[derive(Clone, Default)]
struct ProbeState {
    spawns: Arc<AtomicUsize>,
    kills: Arc<AtomicUsize>,
    injected: Arc<std::sync::Mutex<Vec<String>>>,
    open_gate: Option<Arc<Notify>>,
    hang_open: bool,
    crash_after_ms: Option<u64>,
    native_liveness: Arc<std::sync::Mutex<Vec<Arc<AtomicBool>>>>,
    fail_open_numbers: Arc<std::sync::Mutex<Vec<usize>>>,
    fail_from_open: Arc<AtomicUsize>,
    open_times: Arc<std::sync::Mutex<Vec<tokio::time::Instant>>>,
}

impl ProbeState {
    /// Simulate native process exit, without asking any daemon recovery API to run.
    fn exit_native_processes(&self) {
        let handles = self.native_liveness.lock().unwrap();
        assert!(handles.iter().any(|alive| alive.load(Ordering::SeqCst)));
        for alive in handles.iter() {
            alive.store(false, Ordering::SeqCst);
        }
    }
}

struct ProbeAdapter {
    state: ProbeState,
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl Adapter for ProbeAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        let open_number = self.state.spawns.fetch_add(1, Ordering::SeqCst) + 1;
        self.state
            .open_times
            .lock()
            .unwrap()
            .push(tokio::time::Instant::now());
        let fail_from = self.state.fail_from_open.load(Ordering::SeqCst);
        if self
            .state
            .fail_open_numbers
            .lock()
            .unwrap()
            .contains(&open_number)
            || (fail_from > 0 && open_number >= fail_from)
        {
            return Err(NexusError::Internal("scripted native open failure".into()));
        }
        if self.state.hang_open {
            std::future::pending::<()>().await;
        }
        if let Some(gate) = &self.state.open_gate {
            gate.notified().await;
        }
        self.alive.store(true, Ordering::SeqCst);
        if let Some(ms) = self.state.crash_after_ms {
            let alive = self.alive.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                alive.store(false, Ordering::SeqCst);
            });
        }
        Ok(())
    }

    async fn resume(&self, _key: &str) -> Result<(), NexusError> {
        self.open_session().await
    }

    async fn new_session_only(&self) -> Result<(), NexusError> {
        // Real ACP session/new reuses the connected process. It cannot retry
        // native process creation after a failed open_session/resume connection.
        if !self.alive.load(Ordering::SeqCst) {
            return Err(NexusError::Adapter(
                "fixture ACP engine not connected".into(),
            ));
        }
        Ok(())
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.state.injected.lock().unwrap().push(prompt);
        Ok(())
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(Vec::new())
    }

    async fn kill(&self) {
        self.alive.store(false, Ordering::SeqCst);
        self.state.kills.fetch_add(1, Ordering::SeqCst);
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
            let alive = Arc::new(AtomicBool::new(false));
            probe.native_liveness.lock().unwrap().push(alive.clone());
            Arc::new(ProbeAdapter {
                state: probe.clone(),
                alive,
            }) as Arc<dyn Adapter>
        }),
    );
    reg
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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition not met within {timeout:?}");
}

#[tokio::test]
async fn unpublished_and_operator_stop_lost_race_disposes_outside_lease() {
    let path = unique_split_path("phase2-stop");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_p2", "phase2-agent", "s_p2").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_p2", now())
        .await
        .unwrap();

    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let state = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(probe.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Wait until Phase 2 has entered `spawn_unpublished_runtime`.
    wait_for(Duration::from_secs(3), || async {
        probe.spawns.load(Ordering::SeqCst) == 1
    })
    .await;

    // Crucial invariant: Phase 2 MUST NOT have published the runtime into Agent::sessions!
    assert_eq!(
        state.agent.is_harness_alive(&SessionId("s_p2".into())),
        Some(false),
        "Phase 2 spawn_unpublished_runtime must stay unpublished before Phase 3"
    );

    // Operator remove MUST acquire LifecycleGate immediately (not blocked by Phase 2!).
    tokio::time::timeout(
        Duration::from_secs(1),
        state.remove_agent(&admin_caller("proj"), None, "phase2-agent", true),
    )
    .await
    .expect("remove_agent must not block behind Phase 2 spawn")
    .expect("remove_agent succeeds");

    // Release Phase 2 barrier; Phase 3 must see cancellation/stop and never publish.
    gate.notify_waiters();
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(
        state.agent.is_harness_alive(&SessionId("s_p2".into())),
        Some(false),
        "loser must never be published after operator stop"
    );
    let stopped = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .unwrap();
    assert!(stopped.contains("s_p2", "a_p2"));

    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn crash_loop_retries_with_backoff_hits_max_attempts_and_sends_zero_notices() {
    let path = unique_split_path("crash-loop");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_cl", "crash-agent", "s_cl").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_cl", now())
        .await
        .unwrap();

    let probe = ProbeState {
        crash_after_ms: Some(40),
        ..Default::default()
    };
    let state = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(probe.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    wait_for(Duration::from_secs(5), || async {
        state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.failed == 1)
    })
    .await;

    let status = state.startup_revive_status().await.unwrap();
    assert_eq!(status.failed, 1);
    assert_eq!(status.respawned, 0);
    assert_eq!(probe.spawns.load(Ordering::SeqCst), 3);
    let c = &status.candidates[0];
    assert_eq!(c.state, "failed");
    assert_eq!(c.attempts, 3);
    assert_eq!(c.reason_code.as_deref(), Some("crash_loop"));
    assert_eq!(c.notice_status, "none");

    // Failed candidates MUST send 0 restart notices.
    let inbox = Inbox::new(&store)
        .pending_for(&SessionId("s_cl".into()), "proj", 20)
        .await
        .unwrap();
    assert!(inbox.is_empty(), "failed revive must send 0 notices");

    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn interrupted_third_claim_refuses_fourth_spawn_and_timeout_bounds_hang() {
    let path = unique_split_path("max-attempts-and-timeout");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_cap", "cap-agent", "s_cap").await;
    seed_live_acp(&store, "a_hang", "hang-agent", "s_hang").await;
    // Mark s_cap inactive so only the persisted interrupted 3rd claim carries it in.
    AgentRuntimes::new(&store).stop("s_cap").await.unwrap();
    DaemonState::new(&store)
        .update_startup_revive_state("seed_3rd", now(), |plan| {
            *plan = Some(StartupReviveState {
                boot_epoch: "boot_prev".into(),
                candidates: vec![StartupReviveCandidate {
                    runtime_id: "s_cap".into(),
                    agent_id: "a_cap".into(),
                    session_id: "s_cap".into(),
                    harness: "other".into(),
                    transport: "acp".into(),
                    state: StartupReviveCandidateState::InProgress,
                    attempts: 3,
                    notice_status: StartupReviveNoticeStatus::None,
                    reason_code: None,
                    supervision: None,
                }],
            });
        })
        .await
        .unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_cap", now())
        .await
        .unwrap();

    let probe = ProbeState {
        hang_open: true,
        ..Default::default()
    };
    let mut cfg = fast_config(true);
    cfg.revive_max_attempts = 1; // hang-agent fails after 1 timeout; cap-agent already has 3 >= 1
    cfg.revive_attempt_timeout_ms = 1_000;
    let state =
        AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
    state.wait_for_runtime_identity_ready().await.unwrap();

    wait_for(Duration::from_secs(4), || async {
        state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.failed == 2)
    })
    .await;

    let status = state.startup_revive_status().await.unwrap();
    let cap = status
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_cap")
        .unwrap();
    assert_eq!(
        cap.attempts, 3,
        "must refuse 4th spawn without incrementing"
    );
    assert_eq!(cap.reason_code.as_deref(), Some("max_attempts_exceeded"));

    let hang = status
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_hang")
        .unwrap();
    assert_eq!(hang.attempts, 1);
    assert_eq!(hang.reason_code.as_deref(), Some("attempt_timeout"));
    assert_eq!(
        probe.spawns.load(Ordering::SeqCst),
        1,
        "only hang-agent spawned; cap-agent was refused before Phase 2"
    );

    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn activity_during_stability_wait_preserves_witness_and_boots_silently() {
    let path = unique_split_path("stability-activity");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_act", "act-agent", "s_act").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_act", now())
        .await
        .unwrap();

    let probe = ProbeState::default();
    let state = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(probe.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Wait until bound (entering 1s stability window), then trigger ordinary activity refresh.
    wait_for(Duration::from_secs(2), || async {
        state.agent.is_harness_alive(&SessionId("s_act".into())) == Some(true)
    })
    .await;
    let _ = Sessions::new(&store)
        .restore_online_on_activity(&SessionId("s_act".into()))
        .await;

    wait_for(Duration::from_secs(4), || async {
        state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.respawned == 1 && s.notice_pending == 0)
    })
    .await;

    let status = state.startup_revive_status().await.unwrap();
    assert_eq!(status.respawned, 1);
    assert_eq!(status.notice_pending, 0);
    assert_eq!(status.candidates[0].notice_status, "none");
    assert_eq!(status.candidates[0].reason_code, None);
    assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);

    // Confirm silent boot: zero restart prompts injected and zero inbox notices queued.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        probe.injected.lock().unwrap().is_empty(),
        "silent boot must inject zero restart prompts"
    );
    assert!(
        Inbox::new(&store)
            .pending_for(&SessionId("s_act".into()), "proj", 20)
            .await
            .unwrap()
            .is_empty(),
        "silent boot must enqueue zero inbox notices"
    );

    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn silent_boot_completes_without_gateway_and_respects_operator_stop() {
    // Part A: Required Gateway absent -> revive still completes immediately with notice_status="none".
    let path = unique_split_path("silent-no-gw");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_owed", "owed-agent", "s_owed").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_owed", now())
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let probe = ProbeState::default();
    let mut cfg = fast_config(true);
    cfg.hook_gateway_mode = HookGatewayMode::Required;
    let state = AppState::wire_with_registry_and_gateway_stream(
        store.clone(),
        &cfg,
        registry_with_probe(probe.clone()),
        Some(publisher.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();

    wait_for(Duration::from_secs(4), || async {
        state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.respawned == 1 && s.notice_pending == 0)
    })
    .await;
    let st = state.startup_revive_status().await.unwrap();
    assert_eq!(st.notice_pending, 0);
    assert_eq!(st.candidates[0].notice_status, "none");
    assert_eq!(st.candidates[0].reason_code, None);
    assert!(
        probe.injected.lock().unwrap().is_empty(),
        "silent boot must inject zero prompts"
    );
    assert!(
        Inbox::new(&store)
            .pending_for(&SessionId("s_owed".into()), "proj", 20)
            .await
            .unwrap()
            .is_empty(),
        "silent boot must enqueue zero inbox notices"
    );

    state.shutdown_startup_revive_coordinator().await;
    drop(state);
    drop(publisher);
    drop(daemon);
    cleanup_db(&path);

    // Part B: Operator stop during stability wait cancels attempt and records skipped(operator_stopped).
    let p = unique_split_path("stop-stability");
    let d = DaemonStore::open(p.to_str().unwrap()).await.unwrap();
    let s = Arc::new(d.compatibility_store());
    seed_live_acp(&s, "a_held", "held-agent", "s_held").await;
    DaemonState::new(&s)
        .set_boot_epoch("boot_held", now())
        .await
        .unwrap();

    let held_probe = ProbeState::default();
    let mut cfg = fast_config(true);
    cfg.revive_crash_loop_window_ms = 2_000;
    let st = AppState::wire_with_registry(s.clone(), &cfg, registry_with_probe(held_probe.clone()));
    st.wait_for_runtime_identity_ready().await.unwrap();

    wait_for(Duration::from_secs(2), || async {
        st.agent.is_harness_alive(&SessionId("s_held".into())) == Some(true)
    })
    .await;

    tokio::time::timeout(
        Duration::from_secs(1),
        st.remove_agent(&admin_caller("proj"), None, "held-agent", true),
    )
    .await
    .expect("remove_agent must not block during stability wait")
    .expect("remove_agent succeeds");

    tokio::time::sleep(Duration::from_millis(120)).await;

    let stopped = DaemonState::new(&s)
        .startup_revive_operator_stopped()
        .await
        .unwrap();
    assert!(stopped.contains("s_held", "a_held"));
    let status = st.startup_revive_status().await.unwrap();
    let cand = status
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_held")
        .expect("candidate stays skipped");
    assert_eq!(cand.state, "skipped");
    assert_eq!(cand.notice_status, "none");
    assert_eq!(cand.reason_code.as_deref(), Some("operator_stopped"));
    assert!(held_probe.injected.lock().unwrap().is_empty());
    assert!(Inbox::new(&s)
        .pending_for(&SessionId("s_held".into()), "proj", 20)
        .await
        .unwrap()
        .is_empty());
    st.shutdown_startup_revive_coordinator().await;
    drop(d);
    cleanup_db(&p);
}

#[tokio::test]
async fn pending_mail_overlap_and_tmux_default_removal_invariants() {
    // 1. Verify all 4 silent tmux defaults are removed while explicit Some("tmux") stays intact.
    assert_eq!(
        nexus::harness_registry::harness_registry_by_id(&HarnessId::new("hermes").unwrap())
            .attach_backend(),
        None,
        "hermes must not force tmux attach_backend"
    );
    let hermes_req = SpawnRequest {
        kind: HarnessId::new("hermes").unwrap(),
        name: Some("h".into()),
        identity_policy: None,
        cwd: None,
        project: None,
        role: None,
        initial_prompt: None,
        resume: None,
        harness_args: vec![],
        headless: false,
        backend: None,
        auto_reply: None,
        launch_config: None,
        model: None,
        effort: None,
    };
    assert_eq!(hermes_req.resolved_backend(None), "pty");
    let explicit_tmux = SpawnRequest {
        backend: Some("tmux".into()),
        ..hermes_req
    };
    assert_eq!(explicit_tmux.resolved_backend(None), "tmux");

    // 2. Pending-mail overlap: Failed startup candidate is never dead-marked; operator_stopped stays skipped.
    let path = unique_split_path("overlap");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_fail", "fail-agent", "s_fail").await;
    AgentRuntimes::new(&store).stop("s_fail").await.unwrap();
    DaemonState::new(&store)
        .mutate_startup_revive_tx("seed_failed", now(), |plan, _| {
            *plan = Some(StartupReviveState {
                boot_epoch: "boot_ov".into(),
                candidates: vec![StartupReviveCandidate {
                    runtime_id: "s_fail".into(),
                    agent_id: "a_fail".into(),
                    session_id: "s_fail".into(),
                    harness: "other".into(),
                    transport: "acp".into(),
                    state: StartupReviveCandidateState::Failed,
                    attempts: 3,
                    notice_status: StartupReviveNoticeStatus::None,
                    reason_code: Some("crash_loop".into()),
                    supervision: None,
                }],
            });
        })
        .await
        .unwrap();
    let state = AppState::wire_with_registry(
        store.clone(),
        &fast_config(false),
        registry_with_probe(ProbeState::default()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let lifecycle = Agents::new(&store)
        .lifecycle_for_id("a_fail")
        .await
        .unwrap();
    assert_ne!(
        lifecycle.0.as_deref(),
        Some("dead"),
        "failed startup candidate must never be dead-marked by pending-mail recovery"
    );
    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[cfg(unix)]
#[test]
fn conflict_before_adoption_rejects_foreign_mux_owner_without_killing_host() {
    const ENV_KEY: &str = "NEXUS_CP2_STEP0_CHILD";
    let Some(root) = std::env::var_os(ENV_KEY).map(PathBuf::from) else {
        let dir = tempfile::Builder::new().prefix("nx-s0-").tempdir().unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "step0_conflict_before_adoption_rejects_foreign_mux_owner_without_killing_host",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", dir.path().join("bin").display()),
            )
            .env("HOME", dir.path().join("home"))
            .env("NEXUS_HOME", dir.path().join("nexus"))
            .env("TMPDIR", dir.path().join("tmp"))
            .env(ENV_KEY, dir.path())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "step0 child failed:\n{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    };

    let bin = root.join("bin");
    let tmp = root.join("tmp");
    let nexus_home = root.join("nexus");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::create_dir_all(&tmp).unwrap();
    std::fs::create_dir_all(&nexus_home).unwrap();
    std::fs::create_dir_all(root.join("home")).unwrap();

    let sid = SessionId("s_conflict".into());

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let foreign_sid = "s_foreign_owner";
        let foreign_sock = nexus_mux::mux_socket_path(&nexus_home, foreign_sid);
        let mut foreign_cfg = nexus_mux::MuxHostConfig::new(
            foreign_sid,
            &nexus_home,
            foreign_sock,
            uuid::Uuid::new_v4().to_string(),
            "/bin/sh",
        );
        foreign_cfg.args = vec!["-c".into(), "sleep 30".into()];
        foreign_cfg.cwd = Some(tmp.clone());
        let foreign_harness = nexus_pty::MuxHarness::spawn_in_process(foreign_cfg)
            .await
            .expect("spawn foreign mux host");

        // Write a manifest at s_conflict's manifest path whose embedded session_id belongs to s_foreign_owner.
        let conflict_manifest_path = nexus_mux::manifest_path(&nexus_home, &sid.0);
        std::fs::write(
            &conflict_manifest_path,
            serde_json::to_vec(foreign_harness.manifest()).unwrap(),
        )
        .unwrap();

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_conf".into(),
                project: "proj".into(),
                name: Some("conf-agent".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: "s_conflict".into(),
                agent_id: "a_conf".into(),
                harness: "claude".into(),
                transport: Some("pty".into()),
                cwd: Some(root.to_string_lossy().into_owned()),
                presence: Some("online".into()),
                active: true,
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .create(NewSession {
                session_id: sid.clone(),
                kind: "agent".into(),
                name: Some("conf-agent".into()),
                project: "proj".into(),
                client_key: Some("ck_conf".into()),
                agent: Some("claude".into()),
                role: None,
                tier: "agent".into(),
                harness_session_id: Some("claude-native-1".into()),
                cwd: Some(root.to_string_lossy().into_owned()),
                transport: Some("pty".into()),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_agent_id(&sid, "a_conf")
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(nexus_store::repos::NewIdentitySession {
                runtime_id: "s_conflict".into(),
                agent_id: "a_conf".into(),
                project: "proj".into(),
                harness: "claude".into(),
                mode: "headed".into(),
                backend: Some("mux".into()),
                cwd: Some(root.to_string_lossy().into_owned()),
                native_resume_key: Some("claude-native-1".into()),
                client_key: Some("ck_conf".into()),
            })
            .await
            .unwrap();
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = 's_conflict'",
                (),
            )
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("boot_conf", now())
            .await
            .unwrap();

        let state = AppState::wire_pty(store.clone(), &fast_config(true));
        state.wait_for_runtime_identity_ready().await.unwrap();
        wait_for(Duration::from_secs(4), || async {
            state
                .startup_revive_status()
                .await
                .is_some_and(|s| s.failed == 1)
        })
        .await;

        let st = state.startup_revive_status().await.unwrap();
        assert_eq!(st.candidates[0].state, "failed");
        assert_eq!(
            st.candidates[0].reason_code.as_deref(),
            Some("ambiguous_backend_provenance")
        );
        assert!(
            foreign_harness.is_alive(),
            "Step 0 provenance conflict must NEVER kill the foreign mux-host"
        );
        assert!(
            !state.pty_supervisor().unwrap().transport().is_bound(&sid),
            "Step 0 provenance conflict must NEVER adopt or bind the foreign mux-host"
        );
        state.shutdown_startup_revive_coordinator().await;
        let _ = foreign_harness.kill();
    });
}

#[tokio::test]
async fn ordinary_ensure_operator_stop_and_replacement_lose_with_normal_mirror() {
    // Part A: operator stop during ordinary ensure Phase 2 wins; no-stop mirror still binds.
    for do_stop in [false, true] {
        let path = unique_split_path(if do_stop { "r1-stop" } else { "r1-nostop" });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_r1", "r1-agent", "s_r1").await;
        let gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(gate.clone()),
            ..Default::default()
        };
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        let copy = state.clone();
        let ensure = tokio::spawn(async move { copy.ensure_alive_agent("a_r1").await });
        wait_for(Duration::from_secs(2), || async {
            probe.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(
            state.agent.is_harness_alive(&SessionId("s_r1".into())),
            Some(false)
        );
        if do_stop {
            tokio::time::timeout(
                Duration::from_secs(1),
                state.remove_agent(&admin_caller("proj"), None, "r1-agent", true),
            )
            .await
            .expect("remove_agent must not block behind Phase 2")
            .expect("remove_agent succeeds");
        }
        gate.notify_waiters();
        let result = tokio::time::timeout(Duration::from_secs(2), ensure)
            .await
            .expect("ensure settles")
            .expect("join ok");
        let live = state.agent.is_harness_alive(&SessionId("s_r1".into())) == Some(true);
        if do_stop {
            assert!(
                result.is_err(),
                "ordinary ensure must return honest lost-race error after stop, got {result:?}"
            );
            assert!(!live, "stopped runtime must never be published live");
            assert_eq!(
                probe.kills.load(Ordering::SeqCst),
                1,
                "unpublished loser must be disposed outside lease"
            );
        } else {
            assert!(result.is_ok(), "no-stop mirror must succeed: {result:?}");
            assert!(live, "no-stop mirror must publish live");
        }
        state.shutdown_startup_revive_coordinator().await;
        if live {
            let _ = state
                .remove_agent(&admin_caller("proj"), None, "r1-agent", true)
                .await;
        }
        drop(daemon);
        cleanup_db(&path);
    }

    // Part B: replacement runtime winning during ordinary ensure Phase 2 refuses old publication.
    let path = unique_split_path("r1-replace");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_r1_rep", "r1-rep", "s_r1_old").await;
    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let state = AppState::wire_with_registry(
        store.clone(),
        &fast_config(false),
        registry_with_probe(probe.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    let copy = state.clone();
    let ensure = tokio::spawn(async move { copy.ensure_alive_agent("a_r1_rep").await });
    wait_for(Duration::from_secs(2), || async {
        probe.spawns.load(Ordering::SeqCst) == 1
    })
    .await;
    // Supersede s_r1_old with a newer active runtime for the same durable agent.
    AgentRuntimes::new(&store).stop("s_r1_old").await.unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_r1_new".into(),
            agent_id: "a_r1_rep".into(),
            harness: "other".into(),
            transport: Some("acp".into()),
            cwd: Some("/tmp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_r1_new".into()),
            kind: "agent".into(),
            name: None,
            project: "proj".into(),
            client_key: Some("ck_r1_new".into()),
            agent: Some("other".into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("native_r1_new".into()),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId("s_r1_new".into()), "a_r1_rep")
        .await
        .unwrap();
    gate.notify_waiters();
    let result = tokio::time::timeout(Duration::from_secs(2), ensure)
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.is_err(),
        "superseded runtime must lose publication race, got {result:?}"
    );
    assert_eq!(
        state.agent.is_harness_alive(&SessionId("s_r1_old".into())),
        Some(false)
    );
    assert_eq!(probe.kills.load(Ordering::SeqCst), 1);
    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn coordinator_disable_prevents_publication_with_enabled_mirror() {
    for do_disable in [false, true] {
        let path = unique_split_path(if do_disable { "r2-dis" } else { "r2-en" });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_r2", "r2-agent", "s_r2").await;
        let gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(gate.clone()),
            ..Default::default()
        };
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(true),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        wait_for(Duration::from_secs(2), || async {
            probe.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        if do_disable {
            Agents::new(&store).disable("a_r2").await.unwrap();
        }
        gate.notify_waiters();
        if do_disable {
            wait_for(Duration::from_secs(2), || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.skipped == 1)
            })
            .await;
            let live = state.agent.is_harness_alive(&SessionId("s_r2".into())) == Some(true);
            assert!(!live, "disabled agent must never be published in Phase 3");
            assert_eq!(probe.kills.load(Ordering::SeqCst), 1);
            let st = state.startup_revive_status().await.unwrap();
            assert_eq!(st.candidates[0].state, "skipped");
            assert_eq!(
                st.candidates[0].reason_code.as_deref(),
                Some("agent_disabled_or_dead")
            );
        } else {
            wait_for(Duration::from_secs(3), || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.respawned == 1)
            })
            .await;
            assert_eq!(
                state.agent.is_harness_alive(&SessionId("s_r2".into())),
                Some(true)
            );
        }
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "r2-agent", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
    }
}

#[tokio::test]
async fn operator_stop_wins_during_revive_and_boots_silently() {
    let path = unique_split_path("r3-stale-commit");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_r3s", "r3s-agent", "s_r3s").await;
    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let mut cfg = fast_config(true);
    cfg.revive_attempt_timeout_ms = 5_000;
    let state =
        AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(3), || async {
        probe.spawns.load(Ordering::SeqCst) >= 1
    })
    .await;
    state
        .remove_agent(&admin_caller("proj"), None, "r3s-agent", true)
        .await
        .unwrap();
    gate.notify_waiters();
    tokio::time::sleep(Duration::from_millis(120)).await;
    let st = state.startup_revive_status().await.unwrap();
    assert_eq!(st.notice_pending, 0);
    assert_eq!(st.candidates[0].state, "skipped");
    assert_eq!(st.candidates[0].notice_status, "none");
    assert_eq!(
        st.candidates[0].reason_code.as_deref(),
        Some("operator_stopped")
    );
    assert!(probe.injected.lock().unwrap().is_empty());
    assert!(Inbox::new(&store)
        .pending_for(&SessionId("s_r3s".into()), "proj", 20)
        .await
        .unwrap()
        .is_empty());
    state.shutdown_startup_revive_coordinator().await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn exhausted_crash_loop_retires_witness_and_never_recaptures_with_mirrors() {
    // Part A: exhausted crash_loop retires durable live witness -> next boot does NOT respawn.
    let path = unique_split_path("r5-exhausted");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_r5", "r5-agent", "s_r5").await;
    let probe = ProbeState {
        crash_after_ms: Some(40),
        ..Default::default()
    };
    let state = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(probe.clone()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(5), || async {
        state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.failed == 1)
    })
    .await;
    assert_eq!(probe.spawns.load(Ordering::SeqCst), 3);
    let rt_after_fail = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_r5")
        .await
        .unwrap()
        .unwrap();
    assert!(
        !rt_after_fail.active,
        "terminal Failed runtime must retire its durable active witness"
    );
    state.shutdown_startup_revive_coordinator().await;
    drop(state);

    let next = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(probe.clone()),
    );
    next.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        probe.spawns.load(Ordering::SeqCst),
        3,
        "exhausted dead runtime must NOT be recaptured with a fresh attempt budget"
    );

    // Part B (explicit new-launch mirror): a genuinely new explicit launch for the same agent IS eligible!
    let healthy_probe = ProbeState::default();
    let next_healthy = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(healthy_probe.clone()),
    );
    next_healthy
        .wait_for_runtime_identity_ready()
        .await
        .unwrap();
    let launched = next_healthy
        .launch_agent(
            SpawnRequest {
                kind: HarnessId::new("other").unwrap(),
                name: Some("r5-agent".into()),
                identity_policy: None,
                cwd: Some("/tmp".into()),
                project: Some("proj".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: None,
                auto_reply: None,
                launch_config: None,
                model: None,
                effort: None,
            },
            "proj",
            Some(&admin_caller("proj")),
        )
        .await
        .expect("explicit new launch for previously failed agent must succeed");
    assert_ne!(launched.session_id.0, "s_r5");
    next_healthy.teardown_owned_transports_for_shutdown().await;
    drop(next_healthy);
    next.shutdown_startup_revive_coordinator().await;
    drop(next);

    // Subsequent clean boot revives the newly launched healthy runtime!
    let reboot_probe = ProbeState::default();
    let reboot = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(reboot_probe.clone()),
    );
    reboot.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(4), || async {
        reboot
            .startup_revive_status()
            .await
            .is_some_and(|s| s.respawned == 1)
    })
    .await;
    assert_eq!(reboot_probe.spawns.load(Ordering::SeqCst), 1);
    reboot.shutdown_startup_revive_coordinator().await;
    let _ = reboot
        .remove_agent(&admin_caller("proj"), None, "r5-agent", true)
        .await;
    drop(daemon);
    cleanup_db(&path);
}

#[tokio::test]
async fn shutdown_cancels_and_joins_in_flight_and_outer_cancelled_revive_tasks() {
    // Part A: in-flight revive task blocked in open_session is cancelled/joined on shutdown.
    let path = unique_split_path("r6-init-sd");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_r6", "r6-agent", "s_r6").await;
    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let mut cfg = fast_config(true);
    cfg.revive_attempt_timeout_ms = 5_000;
    let state =
        AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(3), || async {
        probe.spawns.load(Ordering::SeqCst) >= 1
    })
    .await;
    let charged = capped_candidate(&store, "s_r6").await;
    assert_eq!(charged.state, StartupReviveCandidateState::InProgress);
    assert_eq!(charged.attempts, 1);
    tokio::time::timeout(
        Duration::from_secs(3),
        state.shutdown_startup_revive_coordinator(),
    )
    .await
    .unwrap();
    assert_eq!(state.retained_startup_revive_task_count_for_test(), 0);
    let refunded = capped_candidate(&store, "s_r6").await;
    assert_eq!(refunded.state, StartupReviveCandidateState::Pending);
    assert_eq!(
        refunded.attempts,
        charged.attempts - 1,
        "shutdown refunds this coordinator's interrupted native open exactly once"
    );
    assert_eq!(
        refunded.supervision.as_ref().unwrap().generation,
        charged.supervision.as_ref().unwrap().generation
    );
    state.shutdown_startup_revive_coordinator().await;
    assert_eq!(
        capped_candidate(&store, "s_r6").await,
        refunded,
        "a repeated drain cannot refund the same reservation twice"
    );
    gate.notify_waiters();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let status = state.startup_revive_status().await.unwrap();
    assert_eq!(status.respawned, 0);
    assert_eq!(status.notice_pending, 0);
    assert_eq!(status.candidates[0].notice_status, "none");
    assert!(probe.injected.lock().unwrap().is_empty());
    let _ = state
        .remove_agent(&admin_caller("proj"), None, "r6-agent", true)
        .await;
    drop(daemon);
    cleanup_db(&path);

    // Part B: outer cancellation of shutdown future must still abort remaining revive tasks.
    let path = unique_split_path("r6-outer-cancel");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_r6o", "r6o-agent", "s_r6o").await;
    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let mut cfg = fast_config(true);
    cfg.revive_attempt_timeout_ms = 5_000;
    let state =
        AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(3), || async {
        probe.spawns.load(Ordering::SeqCst) >= 1
    })
    .await;
    let charged = capped_candidate(&store, "s_r6o").await;
    assert_eq!(charged.state, StartupReviveCandidateState::InProgress);
    assert_eq!(charged.attempts, 1);
    {
        let mut fut = Box::pin(state.shutdown_startup_revive_coordinator());
        // Poll once to enter shutdown & take ownership, then drop the outer future!
        let _ = tokio::time::timeout(Duration::from_nanos(1), &mut fut).await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        state.retained_startup_revive_task_count_for_test(),
        0,
        "outer-cancelled shutdown must not leave revive tasks detached"
    );
    state.shutdown_startup_revive_coordinator().await;
    let refunded = capped_candidate(&store, "s_r6o").await;
    assert_eq!(refunded.state, StartupReviveCandidateState::Pending);
    assert_eq!(
        refunded.attempts,
        charged.attempts - 1,
        "outer cancellation must retain ownership for the next drain's refund"
    );
    assert_eq!(
        refunded.supervision.as_ref().unwrap().generation,
        charged.supervision.as_ref().unwrap().generation
    );
    state.shutdown_startup_revive_coordinator().await;
    assert_eq!(
        capped_candidate(&store, "s_r6o").await,
        refunded,
        "retained shutdown stamps cannot grant a second refund"
    );
    gate.notify_waiters();
    let _ = state
        .remove_agent(&admin_caller("proj"), None, "r6o-agent", true)
        .await;
    drop(daemon);
    cleanup_db(&path);
}

#[cfg(unix)]
#[tokio::test]
async fn d1_narrow_degraded_start_preserves_witnesses_honest_bus_acks_and_clean_recovery() {
    use nexus_contracts::{SendRequest, SendTarget};

    // Part A: Unopened store remains strictly fatal (real `nexus daemon run` exits non-zero).
    let bad_scratch = tempfile::Builder::new()
        .prefix("nx-d1-bad-")
        .tempdir_in("/tmp")
        .unwrap();
    let bad_home = bad_scratch.path().join("nexus");
    std::fs::create_dir_all(&bad_home).unwrap();
    // Create a directory at `nexus.db` so DaemonStore::open fails immediately.
    std::fs::create_dir_all(bad_home.join("nexus.db")).unwrap();
    let exe = env!("CARGO_BIN_EXE_nexus");
    let bad_out = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new(exe)
            .args(["daemon", "run"])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", bad_scratch.path())
            .env("NEXUS_HOME", &bad_home)
            .env("TMPDIR", bad_scratch.path())
            .env("RUST_LOG", "error")
            .current_dir(bad_scratch.path())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("unopened store boot settles")
    .unwrap();
    assert!(
        !bad_out.status.success(),
        "unopened store must remain strictly fatal (non-zero exit)"
    );

    // Part B: Targeted plan-capture-only failure starts narrowly degraded, preserves live
    // witnesses, skips auto-adoption/presume-dead/stale/pending-mail/message-triggered revive,
    // ACKs only durably committed bus writes, and recovers cleanly on the next start!
    let path = unique_split_path("d1-degraded");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_d1", "d1-agent", "s_d1").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_d1_deg", now())
        .await
        .unwrap();
    store
        .identity_conn()
        .execute_batch(
            "CREATE TRIGGER d1_plan_full
             BEFORE INSERT ON daemon_state
             WHEN NEW.key = 'startup_revive_state'
             BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
        )
        .await
        .unwrap();

    let probe = ProbeState::default();
    let mut cfg = fast_config(true);
    cfg.heartbeat_ttl_ms = 50; // Fast enough that stale reconcile would wipe witnesses if not skipped!
    let state =
        AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("plan-capture-only failure must start narrowly degraded");
    assert!(state.is_startup_revive_degraded());

    let status = state.startup_revive_status().await.unwrap();
    assert_eq!(
        status.degraded_reason.as_deref(),
        Some(nexus::daemon::app::STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED)
    );
    assert_eq!(status.respawned, 0);
    assert_eq!(status.adopted, 0);
    assert_eq!(status.pending, 0);
    assert!(status.candidates.is_empty());

    // Wait beyond heartbeat_ttl_ms and confirm witnesses survive + zero auto-revives executed.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        probe.spawns.load(Ordering::SeqCst),
        0,
        "degraded mode must not start coordinator or pending-mail revive"
    );
    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_d1")
        .await
        .unwrap()
        .unwrap();
    assert!(
        rt.active && rt.stopped_at.is_none() && rt.presence.as_deref() == Some("online"),
        "degraded mode must preserve live witness untouched: {rt:?}"
    );

    // Durable bus write mirror (success): DM commits durably AND does NOT trigger auto-revive!
    let dm_ok = state
        .bus
        .send(
            &admin_caller("proj"),
            SendRequest {
                to: SendTarget::dm_name("d1-agent"),
                summary: None,
                body: "hello during degraded".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: Some("d1-ok-1".into()),
                auto_reply: false,
            },
        )
        .await
        .expect("durably committed bus write succeeds in degraded mode");
    state.wake_dm_agent(
        Some("d1-agent".into()),
        Some(nexus_contracts::AgentId("a_d1".into())),
        "proj".into(),
        dm_ok.message_id.clone(),
    );
    state.respawn_pending_agents().await;
    state.reconcile_stale_presence_once().await.unwrap();
    state.adopt_active_pty_runtimes().await;
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        probe.spawns.load(Ordering::SeqCst),
        0,
        "message-triggered, pending-mail, and adoption revives must stay disabled in degraded mode"
    );

    // Durable bus write mirror (failure): failed disk write MUST NOT be falsely ACKed!
    store
        .conn
        .execute_batch(
            "CREATE TRIGGER d1_messages_full
             BEFORE INSERT ON messages
             BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
        )
        .await
        .unwrap();
    let dm_err = state
        .bus
        .send(
            &admin_caller("proj"),
            SendRequest {
                to: SendTarget::dm_name("d1-agent"),
                summary: None,
                body: "must fail closed".into(),
                mention: Vec::new(),
                metadata: None,
                idempotency_key: Some("d1-fail-1".into()),
                auto_reply: false,
            },
        )
        .await;
    assert!(
        dm_err.is_err(),
        "failed durable bus write in degraded mode must return Err, never fake ACK"
    );
    store
        .conn
        .execute_batch("DROP TRIGGER d1_messages_full")
        .await
        .unwrap();

    // Shutdown degraded daemon while trigger is still installed -> witness STILL preserved!
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    let rt_after_sd = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_d1")
        .await
        .unwrap()
        .unwrap();
    assert!(
        rt_after_sd.active
            && rt_after_sd.stopped_at.is_none()
            && rt_after_sd.presence.as_deref() == Some("online"),
        "witness must survive degraded daemon shutdown"
    );

    // Part C: Next clean start (trigger removed) restores normal policy and revives witness!
    store
        .identity_conn()
        .execute_batch("DROP TRIGGER d1_plan_full")
        .await
        .unwrap();
    DaemonState::new(&store)
        .set_boot_epoch("boot_d1_clean", now())
        .await
        .unwrap();
    let clean_probe = ProbeState::default();
    let clean = AppState::wire_with_registry(
        store.clone(),
        &fast_config(true),
        registry_with_probe(clean_probe.clone()),
    );
    clean.wait_for_runtime_identity_ready().await.unwrap();
    assert!(!clean.is_startup_revive_degraded());
    wait_for(Duration::from_secs(4), || async {
        clean
            .startup_revive_status()
            .await
            .is_some_and(|s| s.degraded_reason.is_none() && s.respawned == 1)
    })
    .await;
    assert_eq!(clean_probe.spawns.load(Ordering::SeqCst), 1);
    clean.shutdown_startup_revive_coordinator().await;
    let _ = clean
        .remove_agent(&admin_caller("proj"), None, "d1-agent", true)
        .await;
    drop(daemon);
    cleanup_db(&path);

    // Part D: Real `nexus daemon run` process with plan-capture trigger starts, serves IPC,
    // prints fixed degraded status/log, and exits `nexus daemon status` with code 1 (degraded)!
    let proc_dir = tempfile::Builder::new()
        .prefix("nx-d1p-")
        .tempdir_in("/tmp")
        .unwrap();
    let proc_home = proc_dir.path().join("n");
    std::fs::create_dir_all(&proc_home).unwrap();
    let proc_db = proc_home.join("nexus.db");
    {
        let d = DaemonStore::open(proc_db.to_str().unwrap()).await.unwrap();
        let s = d.compatibility_store();
        seed_live_acp(&s, "a_d1p", "d1p-agent", "s_d1p").await;
        s.identity_conn()
            .execute_batch(
                "CREATE TRIGGER d1p_plan_full
                 BEFORE INSERT ON daemon_state
                 WHEN NEW.key = 'startup_revive_state'
                 BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
            )
            .await
            .unwrap();
    }
    let log_path = proc_dir.path().join("daemon.log");
    let log_file = std::fs::File::create(&log_path).unwrap();
    let err_file = log_file.try_clone().unwrap();
    let mut child = std::process::Command::new(exe)
        .args(["daemon", "run"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", proc_dir.path())
        .env("NEXUS_HOME", &proc_home)
        .env("TMPDIR", proc_dir.path())
        .env("RUST_LOG", "error")
        .current_dir(proc_dir.path())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::from(log_file))
        .stderr(std::process::Stdio::from(err_file))
        .spawn()
        .unwrap();
    let mut status_out = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while std::time::Instant::now() < deadline {
        let out = std::process::Command::new(exe)
            .args(["daemon", "status"])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", proc_dir.path())
            .env("NEXUS_HOME", &proc_home)
            .env("TMPDIR", proc_dir.path())
            .current_dir(proc_dir.path())
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout).into_owned();
        if text.contains("daemon: running") && text.contains("startup_revive:") {
            status_out = Some((out.status.code(), text));
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
    }
    let _ = child.wait();
    let (code, text) = status_out.expect("degraded daemon must start and serve daemon status");
    let log_text = std::fs::read_to_string(&log_path).unwrap_or_default();
    assert_eq!(
        code,
        Some(1),
        "nexus daemon status must exit 1 (degraded) in degraded startup-revive mode:\n{text}"
    );
    assert!(
        text.contains("degraded=startup_revive_plan_capture_failed"),
        "daemon status must show fixed degraded reason:\n{text}"
    );
    assert!(
        !text.contains("database or disk is full"),
        "daemon status must NOT leak raw SQLite error payload:\n{text}"
    );
    assert!(
        log_text.contains("startup_revive_plan_capture_failed"),
        "startup log must contain fixed degraded reason:\n{log_text}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn n1_outer_cancel_keeps_currently_awaited_task_wake_and_real_checkpoint_owned() {
    use std::future::Future;
    use std::task::Poll;

    // Control (a): Synthetic held task registered in coordinator task set (normal + outer-cancel).
    for cancel_outer in [false, true] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let state =
            AppState::wire_with_registry(store, &fast_config(false), AdapterRegistry::default());
        state.wait_for_runtime_identity_ready().await.unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
            let _ = finished_tx.send(());
        });
        let abort = task.abort_handle();
        state.push_startup_revive_task_for_test(task);
        entered_rx.await.unwrap();

        if cancel_outer {
            let mut shutdown = Box::pin(state.shutdown_startup_revive_coordinator());
            std::future::poll_fn(|cx| {
                assert!(matches!(shutdown.as_mut().poll(cx), Poll::Pending));
                Poll::Ready(())
            })
            .await;
            drop(shutdown);
            // Outer cancel must retain the currently awaited handle for deterministic join.
            assert_eq!(
                state.retained_startup_revive_task_count_for_test(),
                1,
                "outer cancellation must retain currently awaited task handle"
            );
            tokio::time::timeout(
                Duration::from_secs(2),
                state.shutdown_startup_revive_coordinator(),
            )
            .await
            .expect("shutdown must settle while a registered task is held");
        } else {
            tokio::time::timeout(
                Duration::from_secs(2),
                state.shutdown_startup_revive_coordinator(),
            )
            .await
            .expect("shutdown must settle while a registered task is held");
        }
        tokio::task::yield_now().await;
        let still_running = !release_tx.is_closed();
        let retained = state.retained_startup_revive_task_count_for_test();
        abort.abort();
        let _ = tokio::time::timeout(Duration::from_secs(1), finished_rx).await;
        drop(release_tx);
        assert!(
            !still_running,
            "outer_cancel={cancel_outer}: currently awaited task must not detach"
        );
        assert_eq!(
            retained, 0,
            "outer_cancel={cancel_outer}: second drain must leave zero retained handles"
        );
    }

    // Control (b): Real revive task parked behind a held `Store::begin_identity_write_txn` —
    // neither normal shutdown nor outer-cancel + second drain may let releasing the transaction
    // afterward flip the candidate to `Respawned`.
    for cancel_outer in [false, true] {
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let rid = "s_n1_real_ckpt";
        seed_live_acp(&store, "a_n1_real", "n1-real", rid).await;
        let mut cfg = fast_config(true);
        cfg.revive_crash_loop_window_ms = 60;
        let state = AppState::wire_with_registry(
            store.clone(),
            &cfg,
            registry_with_probe(ProbeState::default()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        wait_for(Duration::from_secs(2), || async {
            state.agent.is_harness_alive(&SessionId(rid.into())) == Some(true)
        })
        .await;
        let tx = store
            .begin_identity_write_txn("n1_hold_checkpoint")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        if cancel_outer {
            let mut shutdown = Box::pin(state.shutdown_startup_revive_coordinator());
            std::future::poll_fn(|cx| {
                assert!(matches!(shutdown.as_mut().poll(cx), Poll::Pending));
                Poll::Ready(())
            })
            .await;
            drop(shutdown);
            tokio::time::timeout(
                Duration::from_secs(2),
                state.shutdown_startup_revive_coordinator(),
            )
            .await
            .expect("shutdown must settle while checkpoint writer is held");
        } else {
            tokio::time::timeout(
                Duration::from_secs(2),
                state.shutdown_startup_revive_coordinator(),
            )
            .await
            .expect("shutdown must settle while checkpoint writer is held");
        }
        tx.commit().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let cand = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap()
            .candidates
            .into_iter()
            .find(|c| c.runtime_id == rid)
            .unwrap();
        assert_eq!(
            cand.state,
            StartupReviveCandidateState::InProgress,
            "outer_cancel={cancel_outer}: revive task must not mutate state after shutdown"
        );
        assert_eq!(
            cand.notice_status,
            StartupReviveNoticeStatus::None,
            "outer_cancel={cancel_outer}: notice_status must stay None"
        );
    }
}

#[tokio::test]
async fn n2_automatic_wakes_respect_operator_stop_tombstone_while_explicit_resume_clears_it() {
    use nexus_contracts::{PushRequest, SendRequest, SendTarget};
    use nexus_store::repos::{Sources, Topics};

    // Part A: `push_as_source` normal mirror vs stopped mirror + explicit `launch_agent` resume!
    for stopped in [false, true] {
        let path = unique_split_path(if stopped {
            "n2-src-stop"
        } else {
            "n2-src-live"
        });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n2_src", "n2-src", "s_n2_src").await;
        let probe = ProbeState::default();
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        Sources::new(&store)
            .create("n2-source", "n2-token-hash", "n2-topic", 1_000)
            .await
            .unwrap();
        Topics::new(&store)
            .ensure("n2-topic", "proj")
            .await
            .unwrap();
        Topics::new(&store)
            .subscribe("n2-topic", "s_n2_src", None)
            .await
            .unwrap();

        if stopped {
            state
                .remove_agent(&admin_caller("proj"), None, "n2-src", true)
                .await
                .unwrap();
        }
        let pushed = state
            .push_as_source(
                &admin_caller("proj"),
                PushRequest {
                    source: "n2-source".into(),
                    topic: None,
                    summary: Some("n2 source wake".into()),
                    body: "source body".into(),
                    meta: None,
                },
            )
            .await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            pushed.is_ok(),
            "source commit must succeed regardless of stopped={stopped}: {pushed:?}"
        );
        let spawns = probe.spawns.load(Ordering::SeqCst);
        let live = state.agent.is_harness_alive(&SessionId("s_n2_src".into())) == Some(true);
        let tombstone = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s_n2_src", "a_n2_src");
        assert_eq!(
            spawns,
            usize::from(!stopped),
            "stopped={stopped}: automatic source wake must never spawn over operator-stop tombstone"
        );
        assert_eq!(live, !stopped, "stopped={stopped}: live state mismatch");
        assert_eq!(
            tombstone, stopped,
            "stopped={stopped}: tombstone must remain intact after automatic wake"
        );

        if stopped {
            // Committed delivery must remain `pending` (accepted, NOT DLQ'd or faked delivered).
            let mut rows = store
                .conn
                .query(
                    "SELECT state FROM in_flight WHERE recipient_session = 's_n2_src'",
                    (),
                )
                .await
                .unwrap();
            let row = rows.next().await.unwrap().expect("in_flight row exists");
            assert_eq!(row.get::<String>(0).unwrap(), "pending");

            // Explicit operator resume/launch (`launch_agent`) MUST override and clear tombstone!
            let resumed = state
                .launch_agent(
                    SpawnRequest {
                        kind: HarnessId::new("other").unwrap(),
                        name: Some("n2-src".into()),
                        identity_policy: None,
                        cwd: Some("/tmp".into()),
                        project: Some("proj".into()),
                        role: None,
                        initial_prompt: None,
                        resume: None,
                        harness_args: Vec::new(),
                        headless: true,
                        backend: None,
                        auto_reply: None,
                        launch_config: None,
                        model: None,
                        effort: None,
                    },
                    "proj",
                    Some(&admin_caller("proj")),
                )
                .await
                .expect("explicit launch_agent must override and clear operator-stop tombstone");
            assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
            assert_eq!(
                state.agent.is_harness_alive(&resumed.session_id),
                Some(true)
            );
            let cleared = !DaemonState::new(&store)
                .startup_revive_operator_stopped()
                .await
                .unwrap()
                .contains(&resumed.session_id.0, "a_n2_src");
            assert!(
                cleared,
                "explicit launch_agent must clear operator-stop tombstone"
            );
        }

        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n2-src", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
    }

    // Part B: Equivalent automatic wake callers (`wake_dm_agent` + `routing` notify wake)
    // must obey the exact same boundary (normal wakes; stopped stays offline & pending).
    for stopped in [false, true] {
        let path = unique_split_path(if stopped { "n2-dm-stop" } else { "n2-dm-live" });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n2_dm", "n2-dm", "s_n2_dm").await;
        let probe = ProbeState::default();
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        if stopped {
            state
                .remove_agent(&admin_caller("proj"), None, "n2-dm", true)
                .await
                .unwrap();
        }
        let sent = state
            .bus
            .send(
                &admin_caller("proj"),
                SendRequest {
                    to: SendTarget::Dm {
                        name: Some("n2-dm".into()),
                        agent_id: None,
                    },
                    body: "dm wake check".into(),
                    summary: None,
                    idempotency_key: None,
                    mention: Vec::new(),
                    metadata: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        state.wake_dm_agent(
            Some("n2-dm".into()),
            Some(nexus_contracts::AgentId("a_n2_dm".into())),
            "proj".into(),
            sent.message_id.clone(),
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            usize::from(!stopped),
            "wake_dm_agent (stopped={stopped}) must honor operator-stop tombstone"
        );
        assert_eq!(
            state.agent.is_harness_alive(&SessionId("s_n2_dm".into())) == Some(true),
            !stopped
        );
        let tombstone = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s_n2_dm", "a_n2_dm");
        assert_eq!(tombstone, stopped);
        if stopped {
            let mut rows = store
                .conn
                .query(
                    "SELECT state FROM in_flight WHERE message_id = ?1",
                    libsql::params![sent.message_id.0.clone()],
                )
                .await
                .unwrap();
            let row = rows.next().await.unwrap().expect("dm in_flight row");
            assert_eq!(row.get::<String>(0).unwrap(), "pending");
        }
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n2-dm", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
    }

    // Part C: Verified notification wake (`drive_verified_notification_routes` via command_worker)
    // obeys the exact same boundary: normal wakes; stopped commits `pending` with spawns=0, live=false, tombstone=true!
    for stopped in [false, true] {
        use nexus_contracts::NotifyCommandRequest;
        use nexus_notify::{Notify, RouteRule, RoutingRules};
        use nexus_store::command_kinds;
        use nexus_store::repos::{CommandIntents, NewCommandIntent};

        const TIMESTAMP: i64 = 1_784_000_000_000;
        const RAW_BODY: &str = r#"{"source":"ci","payload":{"marker":"PUBLIC-NOTIFY-RECLAIM"}}"#;
        const SIGNATURE: &str =
            "sha256=885609237a82d763d6361c1b7310be67ba6c194be50142dbca3006fb81f34607";

        let path = unique_split_path(if stopped {
            "n2-ntf-stop"
        } else {
            "n2-ntf-live"
        });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n2_ntf", "n2-ntf", "s_n2_ntf").await;
        let probe = ProbeState::default();
        let mut cfg = fast_config(false);
        cfg.hmac_secret = "notify-test-secret".into();
        let mut state =
            AppState::wire_with_registry(store.clone(), &cfg, registry_with_probe(probe.clone()));
        state.notify = Arc::new(Notify::new(
            state.store.clone(),
            state.bus.clone(),
            Arc::new(state.ws.clone()),
            RoutingRules::new(vec![RouteRule {
                source: Some("ci".into()),
                topic: None,
                to: "n2-ntf".into(),
            }]),
        ));
        state.wait_for_runtime_identity_ready().await.unwrap();
        Topics::new(&store).ensure("pub", "proj").await.unwrap();
        if stopped {
            state
                .remove_agent(&admin_caller("proj"), None, "n2-ntf", true)
                .await
                .unwrap();
        }
        let env = NotifyCommandRequest {
            raw_body: RAW_BODY.into(),
            timestamp: TIMESTAMP.to_string(),
            signature: SIGNATURE.into(),
        };
        CommandIntents::new(&store)
            .insert_pending(NewCommandIntent {
                command_id: format!("cmd_n2_ntf_{stopped}"),
                kind: command_kinds::notification::NOTIFY.into(),
                project: "proj".into(),
                caller_name: "ci".into(),
                caller_session_id: Some("source:ci".into()),
                caller_agent_id: None,
                caller_runtime_id: Some("source:ci".into()),
                caller_client_key: None,
                caller_principal_id: None,
                caller_kind: Some("notification".into()),
                caller_tier: Some("agent".into()),
                idempotency_key: Some(format!("idem_n2_ntf_{stopped}")),
                request_json: serde_json::to_string(&env).unwrap(),
                created_at: TIMESTAMP,
            })
            .await
            .unwrap();
        assert!(nexus::daemon::command_worker::process_next(&state)
            .await
            .unwrap());
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            usize::from(!stopped),
            "verified notification wake (stopped={stopped}) must honor operator-stop tombstone"
        );
        assert_eq!(
            state.agent.is_harness_alive(&SessionId("s_n2_ntf".into())) == Some(true),
            !stopped
        );
        let tombstone = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s_n2_ntf", "a_n2_ntf");
        assert_eq!(tombstone, stopped);
        if stopped {
            let mut rows = store
                .conn
                .query(
                    "SELECT state FROM in_flight WHERE recipient_session = 's_n2_ntf'",
                    (),
                )
                .await
                .unwrap();
            let row = rows
                .next()
                .await
                .unwrap()
                .expect("verified notify in_flight row");
            assert_eq!(
                row.get::<String>(0).unwrap(),
                "pending",
                "stopped verified notification delivery must remain pending, never target_unreachable"
            );
        }
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n2-ntf", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn n4_launch_tail_never_erases_newer_operator_stop_with_normal_and_clear_fail_mirrors() {
    // Part A: Explicit durable-agent-ID resume — a later `remove_agent(kill)` queued behind
    // Phase-3 `LifecycleLease` must win with live=false and tombstone preserved (`stopped=true`),
    // while the normal no-later-stop mirror clears a preexisting tombstone and stays live.
    for later_stop in [false, true] {
        let path = unique_split_path(if later_stop {
            "n4-res-stop"
        } else {
            "n4-res-live"
        });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n4_res", "n4-res", "s_n4_res").await;
        let open_gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(open_gate.clone()),
            ..Default::default()
        };
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        if !later_stop {
            DaemonState::new(&store)
                .record_startup_revive_operator_stop("s_n4_res", Some("a_n4_res"), now())
                .await
                .unwrap();
        }
        // Keep this known runtime selected by the explicit durable-agent-id launch path.
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active=1, stopped_at=NULL WHERE runtime_id='s_n4_res'",
                (),
            )
            .await
            .unwrap();
        let presence = store.lock_presence_transition().await;
        let copy = state.clone();
        let launch = tokio::spawn(async move {
            copy.launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("other").unwrap(),
                    name: Some("a_n4_res".into()),
                    identity_policy: None,
                    cwd: Some("/tmp".into()),
                    project: Some("proj".into()),
                    role: None,
                    initial_prompt: None,
                    resume: None,
                    harness_args: Vec::new(),
                    headless: true,
                    backend: None,
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                },
                "proj",
                Some(&admin_caller("proj")),
            )
            .await
        });
        wait_for(Duration::from_secs(2), || async {
            probe.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        open_gate.notify_waiters();
        // Publication has occurred, but the Phase-3 lifecycle lease is still held while the
        // binder waits for our presence transition. Queue the later operator stop before the
        // older launch can release that lease.
        wait_for(Duration::from_secs(2), || async {
            state.agent.is_harness_alive(&SessionId("s_n4_res".into())) == Some(true)
        })
        .await;
        let stop = if later_stop {
            let copy = state.clone();
            let task = tokio::spawn(async move {
                copy.remove_agent(&admin_caller("proj"), None, "n4-res", true)
                    .await
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(
                !task.is_finished(),
                "stop must be queued behind Phase-3 lease"
            );
            Some(task)
        } else {
            None
        };
        drop(presence);
        if let Some(stop) = stop {
            tokio::time::timeout(Duration::from_secs(2), stop)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        let result = tokio::time::timeout(Duration::from_secs(2), launch)
            .await
            .unwrap()
            .unwrap();
        let live = state.agent.is_harness_alive(&SessionId("s_n4_res".into())) == Some(true);
        let stopped = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s_n4_res", "a_n4_res");
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n4-res", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
        assert!(
            result.is_ok() || later_stop,
            "normal explicit resume must succeed: {result:?}"
        );
        assert_eq!(
            live, !later_stop,
            "later operator stop must retire the published runtime"
        );
        assert_eq!(
            stopped, later_stop,
            "the older launch tail must not clear the stop that won after publication"
        );
    }

    // Part B: R1-symmetry on explicit resume — SQLite UPDATE failure while clearing the
    // preexisting tombstone fails closed and rolls back the published runtime; dropping the
    // trigger lets explicit resume succeed and clear the tombstone.
    {
        let path = unique_split_path("n4-res-clear-fail");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n4_fc", "n4-fc", "s_n4_fc").await;
        let probe = ProbeState::default();
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        state
            .remove_agent(&admin_caller("proj"), None, "n4-fc", true)
            .await
            .unwrap();
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active=1, stopped_at=NULL WHERE runtime_id='s_n4_fc'",
                (),
            )
            .await
            .unwrap();
        store
            .identity_conn()
            .execute_batch(
                "CREATE TRIGGER n4_reject_clear_update
                 BEFORE UPDATE ON daemon_state
                 WHEN NEW.key = 'startup_revive_operator_stopped'
                 BEGIN SELECT RAISE(ABORT, 'injected explicit resume clear failure'); END;",
            )
            .await
            .unwrap();
        let req = SpawnRequest {
            kind: HarnessId::new("other").unwrap(),
            name: Some("a_n4_fc".into()),
            identity_policy: None,
            cwd: Some("/tmp".into()),
            project: Some("proj".into()),
            role: None,
            initial_prompt: None,
            resume: None,
            harness_args: Vec::new(),
            headless: true,
            backend: None,
            auto_reply: None,
            launch_config: None,
            model: None,
            effort: None,
        };
        let err = state
            .launch_agent(req.clone(), "proj", Some(&admin_caller("proj")))
            .await
            .expect_err("explicit resume must fail closed when operator_stopped clear fails");
        assert!(
            err.message
                .contains("injected explicit resume clear failure"),
            "got: {err:?}"
        );
        assert_eq!(
            state.agent.is_harness_alive(&SessionId("s_n4_fc".into())),
            Some(false),
            "failed clear must roll back published runtime"
        );
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s_n4_fc", "a_n4_fc"));
        store
            .identity_conn()
            .execute_batch(
                "DROP TRIGGER n4_reject_clear_update;
                 UPDATE agent_runtimes SET active=1, stopped_at=NULL WHERE runtime_id='s_n4_fc';",
            )
            .await
            .unwrap();
        let ok = state
            .launch_agent(req, "proj", Some(&admin_caller("proj")))
            .await
            .expect("explicit resume succeeds after trigger removed");
        assert_eq!(ok.session_id.0, "s_n4_fc");
        assert_eq!(
            state.agent.is_harness_alive(&SessionId("s_n4_fc".into())),
            Some(true)
        );
        assert!(!DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains("s_n4_fc", "a_n4_fc"));
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n4-fc", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
    }

    // Part C: Fresh-spawn replacement path — a later `remove_agent(kill)` winning mid-launch
    // must NOT have its newer tombstone erased by the older fresh launch's completion tail.
    for later_stop in [false, true] {
        let path = unique_split_path(if later_stop {
            "n4-fresh-stop"
        } else {
            "n4-fresh-live"
        });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n4_fr", "n4-fr", "s_n4_fr_old").await;
        let open_gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(open_gate.clone()),
            ..Default::default()
        };
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_probe(probe.clone()),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        state
            .remove_agent(&admin_caller("proj"), None, "n4-fr", true)
            .await
            .unwrap();
        let copy = state.clone();
        let launch = tokio::spawn(async move {
            copy.launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("other").unwrap(),
                    name: Some("n4-fr".into()),
                    identity_policy: None,
                    cwd: Some("/tmp".into()),
                    project: Some("proj".into()),
                    role: None,
                    initial_prompt: None,
                    resume: None,
                    harness_args: Vec::new(),
                    headless: true,
                    backend: None,
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                },
                "proj",
                Some(&admin_caller("proj")),
            )
            .await
        });
        wait_for(Duration::from_secs(2), || async {
            probe.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        if later_stop {
            state
                .remove_agent(&admin_caller("proj"), None, "n4-fr", true)
                .await
                .unwrap();
        }
        open_gate.notify_waiters();
        let result = tokio::time::timeout(Duration::from_secs(2), launch)
            .await
            .unwrap()
            .unwrap();
        let active_sid = Sessions::new(&store)
            .find_unique_by_name_any_project("n4-fr")
            .await
            .unwrap()
            .map(|r| r.session_id);
        let live = active_sid
            .as_ref()
            .is_some_and(|sid| state.agent.is_harness_alive(sid) == Some(true));
        let stopped = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains(
                active_sid.as_ref().map(|s| s.0.as_str()).unwrap_or(""),
                "a_n4_fr",
            );
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n4-fr", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
        assert_eq!(
            result.is_ok(),
            !later_stop,
            "fresh launch later_stop={later_stop}: result={result:?}"
        );
        assert_eq!(live, !later_stop, "fresh launch live state mismatch");
        assert_eq!(
            stopped, later_stop,
            "fresh launch tail must not clear newer operator stop"
        );
    }
}

struct StrictInitialProbe {
    inner: ProbeAdapter,
    completed: Arc<AtomicUsize>,
    inject_entered: Arc<AtomicUsize>,
    inject_gate: Option<Arc<Notify>>,
}

#[async_trait]
impl Adapter for StrictInitialProbe {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.inner.open_session().await
    }
    async fn resume(&self, key: &str) -> Result<(), NexusError> {
        self.inner.resume(key).await
    }
    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.inner.inject(prompt).await
    }
    async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<StreamEvent>, AdapterInjectError> {
        self.inner.inject(prompt).await?;
        self.inject_entered.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.inject_gate {
            gate.notified().await;
        }
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(Vec::new())
    }
    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        self.inner.stream_updates().await
    }
    async fn kill(&self) {
        self.inner.kill().await
    }
    fn is_alive(&self) -> bool {
        self.inner.is_alive()
    }
}

fn registry_with_strict_initial(
    probe: ProbeState,
    completed: Arc<AtomicUsize>,
    inject_entered: Arc<AtomicUsize>,
    inject_gate: Option<Arc<Notify>>,
) -> AdapterRegistry {
    let mut reg = AdapterRegistry::new();
    reg.register(
        &HarnessId::new("other").unwrap(),
        Arc::new(move |_ctx| {
            Arc::new(StrictInitialProbe {
                inner: ProbeAdapter {
                    state: probe.clone(),
                    alive: Arc::new(AtomicBool::new(false)),
                },
                completed: completed.clone(),
                inject_entered: inject_entered.clone(),
                inject_gate: inject_gate.clone(),
            }) as Arc<dyn Adapter>
        }),
    );
    reg
}

#[tokio::test(flavor = "current_thread")]
async fn n5_fresh_initial_prompt_fenced_against_stop_check_to_entry_and_clear_fail_with_mirrors() {
    // Part A: Strict-completion N5 adverse control + normal mirror.
    // Stop accepted while fresh launch is still opening must prevent initial-prompt injection
    // and terminal completion completely (injections=0, terminal_completions=0, live=false,
    // stopped=true, Err(-32004)), while the normal mirror runs once and clears the old stop.
    for later_stop in [false, true] {
        let path = unique_split_path(if later_stop {
            "n5-init-stop"
        } else {
            "n5-init-live"
        });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n5_init", "n5-init", "s_n5_init_old").await;
        let open_gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(open_gate.clone()),
            ..Default::default()
        };
        let completed = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_strict_initial(probe.clone(), completed.clone(), entered.clone(), None),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        state
            .remove_agent(&admin_caller("proj"), None, "n5-init", true)
            .await
            .unwrap();
        let copy = state.clone();
        let launch = tokio::spawn(async move {
            copy.launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("other").unwrap(),
                    name: Some("n5-init".into()),
                    identity_policy: None,
                    cwd: Some("/tmp".into()),
                    project: Some("proj".into()),
                    role: None,
                    initial_prompt: Some("N5_INITIAL_PROMPT".into()),
                    resume: None,
                    harness_args: Vec::new(),
                    headless: true,
                    backend: None,
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                },
                "proj",
                Some(&admin_caller("proj")),
            )
            .await
        });
        wait_for(Duration::from_secs(2), || async {
            probe.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        if later_stop {
            state
                .remove_agent(&admin_caller("proj"), None, "n5-init", true)
                .await
                .unwrap();
        }
        open_gate.notify_waiters();
        let result = tokio::time::timeout(Duration::from_secs(2), launch)
            .await
            .unwrap()
            .unwrap();
        let injected = probe.injected.lock().unwrap().clone();
        let selected = Sessions::new(&store)
            .find_unique_by_name_any_project("n5-init")
            .await
            .unwrap();
        let live = selected
            .as_ref()
            .is_some_and(|row| state.agent.is_harness_alive(&row.session_id) == Some(true));
        let stopped = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains(
                selected
                    .as_ref()
                    .map(|r| r.session_id.0.as_str())
                    .unwrap_or(""),
                "a_n5_init",
            );
        let terminal = completed.load(Ordering::SeqCst);
        let kills = probe.kills.load(Ordering::SeqCst);
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n5-init", true)
            .await;
        drop(daemon);
        cleanup_db(&path);

        if later_stop {
            let err = result.expect_err("stopped fresh launch must return Err(-32004)");
            assert_eq!(err.code, -32004);
            assert!(
                injected.is_empty(),
                "stopped fresh launch must never inject initial prompt: {injected:?}"
            );
            assert_eq!(
                terminal, 0,
                "stopped fresh launch must have zero terminal completions"
            );
            assert!(!live, "stopped fresh launch must not remain live");
            assert!(stopped, "operator-stop tombstone must be preserved");
            assert_eq!(
                kills, 1,
                "stopped fresh launch must tear down opened adapter"
            );
        } else {
            assert!(result.is_ok(), "normal mirror must succeed: {result:?}");
            assert_eq!(injected.len(), 1, "normal mirror must inject once");
            assert_eq!(terminal, 1, "normal mirror must complete once");
            assert!(live, "normal mirror must remain live");
            assert!(!stopped, "normal mirror must clear preexisting stop");
            assert_eq!(kills, 0, "normal mirror must not kill live adapter");
        }
    }

    // Part B: Post-admission stop during in-flight initial prompt (N4 mirror + non-blocking gate).
    // LifecycleLease must be released after atomic first-poll entry so `remove_agent(kill)` does
    // NOT block on the prompt completion wait, and its newer stop tombstone is NEVER erased by
    // the launch tail once the prompt finishes.
    {
        let path = unique_split_path("n5-inflight-stop");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n5_mid", "n5-mid", "s_n5_mid_old").await;
        let inject_gate = Arc::new(Notify::new());
        let probe = ProbeState::default();
        let completed = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_strict_initial(
                probe.clone(),
                completed.clone(),
                entered.clone(),
                Some(inject_gate.clone()),
            ),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        state
            .remove_agent(&admin_caller("proj"), None, "n5-mid", true)
            .await
            .unwrap();
        let copy = state.clone();
        let launch = tokio::spawn(async move {
            copy.launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("other").unwrap(),
                    name: Some("n5-mid".into()),
                    identity_policy: None,
                    cwd: Some("/tmp".into()),
                    project: Some("proj".into()),
                    role: None,
                    initial_prompt: Some("N5_MID_PROMPT".into()),
                    resume: None,
                    harness_args: Vec::new(),
                    headless: true,
                    backend: None,
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                },
                "proj",
                Some(&admin_caller("proj")),
            )
            .await
        });
        wait_for(Duration::from_secs(2), || async {
            entered.load(Ordering::SeqCst) == 1
        })
        .await;
        // Stop arrives while initial prompt is parked awaiting completion: must NOT deadlock!
        tokio::time::timeout(
            Duration::from_secs(2),
            state.remove_agent(&admin_caller("proj"), None, "n5-mid", true),
        )
        .await
        .expect("remove_agent(kill) must not be blocked by in-flight initial prompt completion")
        .unwrap();
        inject_gate.notify_waiters();
        let result = tokio::time::timeout(Duration::from_secs(2), launch)
            .await
            .unwrap()
            .unwrap();
        let selected = Sessions::new(&store)
            .find_unique_by_name_any_project("n5-mid")
            .await
            .unwrap();
        let live = selected
            .as_ref()
            .is_some_and(|row| state.agent.is_harness_alive(&row.session_id) == Some(true));
        let stopped = DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains(
                selected
                    .as_ref()
                    .map(|r| r.session_id.0.as_str())
                    .unwrap_or(""),
                "a_n5_mid",
            );
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n5-mid", true)
            .await;
        drop(daemon);
        cleanup_db(&path);

        let err = result.expect_err("stop during in-flight initial prompt must reject launch");
        assert_eq!(err.code, -32004);
        assert!(
            !live,
            "runtime stopped during initial prompt must not be live"
        );
        assert!(
            stopped,
            "newer operator-stop tombstone written during initial prompt must never be erased"
        );
    }

    // Part C: Clear-persistence failure (R1-symmetry) + clean recovery mirror.
    // Failing the durable clear of a preexisting operator stop must fail closed and tear down
    // BEFORE injecting the initial prompt (injections=0, terminal_completions=0).
    {
        let path = unique_split_path("n5-clear-fail");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_n5_cf", "n5-cf", "s_n5_cf_old").await;
        let probe = ProbeState::default();
        let completed = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let state = AppState::wire_with_registry(
            store.clone(),
            &fast_config(false),
            registry_with_strict_initial(probe.clone(), completed.clone(), entered.clone(), None),
        );
        state.wait_for_runtime_identity_ready().await.unwrap();
        state
            .remove_agent(&admin_caller("proj"), None, "n5-cf", true)
            .await
            .unwrap();
        store
            .identity_conn()
            .execute_batch(
                "CREATE TRIGGER n5_reject_clear_update
                 BEFORE UPDATE ON daemon_state
                 WHEN NEW.key = 'startup_revive_operator_stopped'
                 BEGIN SELECT RAISE(ABORT, 'injected n5 clear failure'); END;",
            )
            .await
            .unwrap();
        let req = SpawnRequest {
            kind: HarnessId::new("other").unwrap(),
            name: Some("n5-cf".into()),
            identity_policy: None,
            cwd: Some("/tmp".into()),
            project: Some("proj".into()),
            role: None,
            initial_prompt: Some("N5_CLEAR_FAIL_PROMPT".into()),
            resume: None,
            harness_args: Vec::new(),
            headless: true,
            backend: None,
            auto_reply: None,
            launch_config: None,
            model: None,
            effort: None,
        };
        let err = state
            .launch_agent(req.clone(), "proj", Some(&admin_caller("proj")))
            .await
            .expect_err("failed operator-stop clear must fail closed before initial prompt");
        assert!(
            err.message.contains("injected n5 clear failure"),
            "got: {err:?}"
        );
        assert!(
            probe.injected.lock().unwrap().is_empty(),
            "clear failure must prevent initial prompt injection"
        );
        assert_eq!(completed.load(Ordering::SeqCst), 0);
        assert_eq!(probe.kills.load(Ordering::SeqCst), 1);
        let selected = Sessions::new(&store)
            .find_unique_by_name_any_project("n5-cf")
            .await
            .unwrap();
        let live = selected
            .as_ref()
            .is_some_and(|row| state.agent.is_harness_alive(&row.session_id) == Some(true));
        assert!(!live, "failed clear must tear down runtime");
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains(
                selected
                    .as_ref()
                    .map(|r| r.session_id.0.as_str())
                    .unwrap_or(""),
                "a_n5_cf",
            ));

        // Drop trigger -> recovery mirror succeeds cleanly.
        store
            .identity_conn()
            .execute_batch("DROP TRIGGER n5_reject_clear_update")
            .await
            .unwrap();
        let ok = state
            .launch_agent(req, "proj", Some(&admin_caller("proj")))
            .await
            .expect("retry after clearing trigger must succeed");
        assert_eq!(probe.injected.lock().unwrap().len(), 1);
        assert_eq!(completed.load(Ordering::SeqCst), 1);
        assert_eq!(state.agent.is_harness_alive(&ok.session_id), Some(true));
        assert!(!DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains(&ok.session_id.0, "a_n5_cf"));
        state.shutdown_startup_revive_coordinator().await;
        let _ = state
            .remove_agent(&admin_caller("proj"), None, "n5-cf", true)
            .await;
        drop(daemon);
        cleanup_db(&path);
    }
}

#[tokio::test]
async fn published_stability_watch_does_not_serialize_other_agents_launches() {
    let path = unique_split_path("t627-stability-concurrency");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    for (aid, name, sid) in [
        ("a_t627_a", "first", "s_t627_a"),
        ("a_t627_b", "second", "s_t627_b"),
    ] {
        seed_live_acp(&store, aid, name, sid).await;
    }
    DaemonState::new(&store)
        .set_boot_epoch("boot_t627", now())
        .await
        .unwrap();
    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let mut config = fast_config(true);
    config.revive_max_concurrency = 1;
    config.revive_attempt_timeout_ms = 10_000;
    config.revive_crash_loop_window_ms = 60_000;
    let state =
        AppState::wire_with_registry(store.clone(), &config, registry_with_probe(probe.clone()));
    state.wait_for_runtime_identity_ready().await.unwrap();
    // Always stop retained tasks, including when a regression assertion panics.
    let checks = async {
        wait_for(Duration::from_secs(3), || async {
            probe.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(75)).await;
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            1,
            "unpublished launches still obey cap=1"
        );
        gate.notify_one();
        wait_for(Duration::from_secs(3), || async {
            probe.spawns.load(Ordering::SeqCst) == 2
        })
        .await;
        gate.notify_one();
        wait_for(Duration::from_secs(3), || async {
            ["s_t627_a", "s_t627_b"]
                .iter()
                .all(|sid| state.agent.is_harness_alive(&SessionId((*sid).into())) == Some(true))
        })
        .await;
        let report = state.startup_revive_status().await.unwrap();
        assert_eq!(
            report.in_progress, 2,
            "independent post-publication stability watches overlap"
        );
        assert!(report
            .candidates
            .iter()
            .all(|candidate| candidate.attempts == 1));
        assert!(probe.injected.lock().unwrap().is_empty());
        for sid in ["s_t627_a", "s_t627_b"] {
            assert!(Inbox::new(&store)
                .pending_for(&SessionId(sid.into()), "proj", 20)
                .await
                .unwrap()
                .is_empty());
        }
    };
    use futures::FutureExt;
    let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
    state.shutdown_startup_revive_coordinator().await;
    let report = state.startup_revive_status().await.unwrap();
    assert_eq!(
        report.respawned, 0,
        "shutdown during stability cannot publish a late terminal success"
    );
    drop(state);
    drop(daemon);
    cleanup_db(&path);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

fn config_case() -> Config {
    let mut config = fast_config(true);
    // Exercise native boot/recovery mechanisms independently from heartbeat reporting.
    // T-636 moves steady-state restart scheduling to an optional operator tool.
    config.heartbeat_ttl_ms = 600_000;
    config
}

async fn recovery_request(
    state: &AppState,
    method: &str,
    params: serde_json::Value,
) -> nexus_contracts::Response {
    let mut caller = admin_caller("proj");
    caller.session = SessionId("local-operator".into());
    nexus::daemon::routing::route_request(
        state,
        Some(caller),
        serde_json::from_value(
            serde_json::json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
        )
        .unwrap(),
    )
    .await
}

async fn snapshot_case(state: &AppState, sid: &str) -> serde_json::Value {
    let response = recovery_request(
        state,
        "recoverySnapshot",
        serde_json::json!({"sessionId":sid}),
    )
    .await;
    assert!(
        response.error.is_none(),
        "snapshot failed: {:?}",
        response.error
    );
    response.result.unwrap()
}

async fn recover_once(state: &AppState, sid: &str) -> nexus_contracts::Response {
    let snapshot = snapshot_case(state, sid).await;
    assert_eq!(snapshot["desired"], "running");
    assert_eq!(snapshot["status"], "exited");
    assert_eq!(snapshot["resumable"], true);
    recovery_request(
        state,
        "recover",
        serde_json::json!({
        "sessionId":sid,"expectedRevision":snapshot["revision"]}),
    )
    .await
}

async fn assert_silent(store: &Store, state: &AppState, probe: &ProbeState, sid: &str) {
    assert!(
        probe.injected.lock().unwrap().is_empty(),
        "supervision must inject no notices, prompts or turns"
    );
    assert!(
        Inbox::new(store)
            .pending_for(&SessionId(sid.into()), "proj", 20)
            .await
            .unwrap()
            .is_empty(),
        "empty-inbox recovery must not manufacture a delivery"
    );
    let report = state.startup_revive_status().await.unwrap();
    assert_eq!(report.notice_pending, 0);
    assert!(report
        .candidates
        .iter()
        .all(|candidate| candidate.notice_status == "none"));
}

async fn wait_ready(state: &AppState, probe: &ProbeState, sid: &str, opens: usize) {
    wait_for(Duration::from_secs(8), || async {
        probe.spawns.load(Ordering::SeqCst) == opens
            && state.agent.is_harness_alive(&SessionId(sid.into())) == Some(true)
            && state.startup_revive_status().await.is_some_and(|report| {
                report.candidates.iter().any(|candidate| {
                    candidate.runtime_id == sid
                        && matches!(candidate.state.as_str(), "respawned" | "adopted")
                })
            })
    })
    .await;
    let runtime = AgentRuntimes::new(&state.store)
        .find_by_runtime_id(sid)
        .await
        .unwrap()
        .unwrap();
    assert!(runtime.active && runtime.stopped_at.is_none());
}

#[tokio::test]
async fn empty_inbox_exit_waits_for_opted_in_conditional_recovery_without_a_prompt() {
    let path = unique_split_path("t636-empty-inbox-exit");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let sid = "s_t636_empty";
    seed_live_acp(&store, "a_t636_empty", "t636-empty", sid).await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_t636_empty", now())
        .await
        .unwrap();
    let probe = ProbeState::default();
    let state = AppState::wire_with_registry(
        store.clone(),
        &config_case(),
        registry_with_probe(probe.clone()),
    );
    state.set_revive_readiness_timing_for_test(25);
    let checks = async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        state.start_startup_revive_coordinator().await;
        wait_ready(&state, &probe, sid, 1).await;
        assert_silent(&store, &state, &probe, sid).await;
        // Initial readiness is settled, not merely a successful open inside the crash window.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
        probe.exit_native_processes();

        // Verdict: post-healthy restart is optional-tool policy. The published daemon does
        // nothing until an operator tool submits one exact conditional recovery request.
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
        let recovery = recover_once(&state, sid).await;
        assert!(recovery.error.is_none(), "{:?}", recovery.error);
        wait_ready(&state, &probe, sid, 2).await;
        assert_silent(&store, &state, &probe, sid).await;

        // Only now supply an actual user prompt: the ready successor must accept it once.
        state
            .agent
            .prompt(&SessionId(sid.into()), "the actual later message".into())
            .await
            .unwrap();
        // AgentPort::prompt admits a fire-and-forget relay. Observe the adapter's
        // eventual write, not the return of admission, before checking exact content.
        wait_for(Duration::from_secs(2), || async {
            probe.injected.lock().unwrap().len() == 1
        })
        .await;
        let delivered = probe.injected.lock().unwrap().clone();
        assert_eq!(delivered, vec!["the actual later message".to_string()]);
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 2);
    };
    let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn transient_recovery_failure_waits_for_external_retry_without_input() {
    let path = unique_split_path("t636-transient-retry");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let sid = "s_t636_retry";
    seed_live_acp(&store, "a_t636_retry", "t636-retry", sid).await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_t636_retry", now())
        .await
        .unwrap();
    let probe = ProbeState::default();
    let config = config_case();
    let state =
        AppState::wire_with_registry(store.clone(), &config, registry_with_probe(probe.clone()));
    state.set_revive_readiness_timing_for_test(25);
    let checks = async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        state.start_startup_revive_coordinator().await;
        wait_ready(&state, &probe, sid, 1).await;
        assert_silent(&store, &state, &probe, sid).await;
        probe.fail_open_numbers.lock().unwrap().push(2);
        probe.exit_native_processes();
        assert!(recover_once(&state, sid).await.error.is_some());
        // Verdict: retry pacing belongs to the opted-in external caller. Failed recover is
        // one attempt; waiting or an inbox-free tick cannot create another native open.
        tokio::time::sleep(Duration::from_millis(config.revive_base_backoff_ms + 250)).await;
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 2);
        assert!(recover_once(&state, sid).await.error.is_none());
        wait_ready(&state, &probe, sid, 3).await;
        assert_silent(&store, &state, &probe, sid).await;
        let times = probe.open_times.lock().unwrap();
        assert_eq!(
            times.len(),
            3,
            "one initial open, one failed recovery, one successful retry"
        );
        assert!(
            times[2].duration_since(times[1])
                >= Duration::from_millis(config.revive_base_backoff_ms),
            "a transient native-open failure must not become a tight restart loop"
        );
    };
    let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn operator_stop_during_failed_recovery_backoff_prevents_any_successor() {
    let path = unique_split_path("t636-stop-backoff");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let sid = "s_t636_stop";
    seed_live_acp(&store, "a_t636_stop", "t636-stop", sid).await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_t636_stop", now())
        .await
        .unwrap();
    let probe = ProbeState::default();
    let mut config = config_case();
    config.revive_base_backoff_ms = 1_000;
    config.revive_max_backoff_ms = 1_000;
    let state =
        AppState::wire_with_registry(store.clone(), &config, registry_with_probe(probe.clone()));
    state.set_revive_readiness_timing_for_test(25);
    let checks = async {
        state.wait_for_runtime_identity_ready().await.unwrap();
        state.start_startup_revive_coordinator().await;
        wait_ready(&state, &probe, sid, 1).await;
        assert_silent(&store, &state, &probe, sid).await;
        probe.fail_open_numbers.lock().unwrap().push(2);
        probe.exit_native_processes();
        let failed = recover_once(&state, sid).await;
        assert!(failed.error.is_some());
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 2);
        let retry = snapshot_case(&state, sid).await;
        state
            .remove_agent(&admin_caller("proj"), None, "t636-stop", true)
            .await
            .unwrap();
        // Verdict: Stop defeats an optional tool's previously read retry intent, as well as
        // an old timer. The conditional request must never clear the stop tombstone.
        let stale = recovery_request(
            &state,
            "recover",
            serde_json::json!({
            "sessionId":sid,"expectedRevision":retry["revision"]}),
        )
        .await;
        assert_eq!(stale.error.unwrap().code, nexus_contracts::codes::CONFLICT);
        tokio::time::sleep(Duration::from_millis(1_300)).await;
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            2,
            "an operator stop must cancel the owed retry"
        );
        assert!(DaemonState::new(&store)
            .startup_revive_operator_stopped()
            .await
            .unwrap()
            .contains(sid, "a_t636_stop"));
        let report = state.startup_revive_status().await.unwrap();
        let candidate = report
            .candidates
            .iter()
            .find(|candidate| candidate.runtime_id == sid)
            .unwrap();
        assert_eq!(candidate.state, "skipped");
        assert_eq!(candidate.reason_code.as_deref(), Some("operator_stopped"));
        assert_ne!(
            state.agent.is_harness_alive(&SessionId(sid.into())),
            Some(true)
        );
        assert_silent(&store, &state, &probe, sid).await;
    };
    let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    drop(state);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
async fn recovery_cap_and_failed_health_survive_a_new_coordinator_boot() {
    let path = unique_split_path("t636-cap-reboot");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let sid = "s_t636_cap";
    seed_live_acp(&store, "a_t636_cap", "t636-cap", sid).await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_t636_cap_1", now())
        .await
        .unwrap();
    let probe = ProbeState::default();
    let config = config_case();
    // Verdict: bounded boot recovery and its durable cap stay in core; steady-state retry
    // policy does not. Exhaust boot attempts directly rather than inventing a new exit episode.
    probe.fail_from_open.store(1, Ordering::SeqCst);
    let first =
        AppState::wire_with_registry(store.clone(), &config, registry_with_probe(probe.clone()));
    first.set_revive_readiness_timing_for_test(25);
    let mut rebooted: Option<AppState> = None;
    let mut first_stopped = false;
    let checks = async {
        first.wait_for_runtime_identity_ready().await.unwrap();
        first.start_startup_revive_coordinator().await;
        assert_silent(&store, &first, &probe, sid).await;
        wait_for(Duration::from_secs(8), || async {
            first
                .startup_revive_status()
                .await
                .is_some_and(|report| report.failed == 1)
        })
        .await;
        let capped = first.startup_revive_status().await.unwrap();
        let candidate = capped
            .candidates
            .iter()
            .find(|candidate| candidate.runtime_id == sid)
            .unwrap();
        assert_eq!(candidate.attempts, config.revive_max_attempts);
        let opens = probe.spawns.load(Ordering::SeqCst);
        assert!(opens > 1 && opens <= 1 + config.revive_max_attempts as usize);
        assert_silent(&store, &first, &probe, sid).await;
        first.shutdown_startup_revive_coordinator().await;
        first.teardown_owned_transports_for_shutdown().await;
        first_stopped = true;

        // A fresh AppState owns a new coordinator/token; restart is not a fourth retry grant.
        DaemonState::new(&store)
            .set_boot_epoch("boot_t636_cap_2", now())
            .await
            .unwrap();
        let next = AppState::wire_with_registry(
            store.clone(),
            &config,
            registry_with_probe(probe.clone()),
        );
        next.set_revive_readiness_timing_for_test(25);
        rebooted = Some(next);
        let next = rebooted.as_ref().unwrap();
        next.wait_for_runtime_identity_ready().await.unwrap();
        next.start_startup_revive_coordinator().await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            opens,
            "restart must not reset an exhausted budget"
        );
        let report = next.startup_revive_status().await.unwrap();
        let candidate = report
            .candidates
            .iter()
            .find(|candidate| candidate.runtime_id == sid)
            .expect("capped runtime health must remain visible after boot");
        assert_eq!(candidate.state, "failed");
        assert_eq!(candidate.attempts, config.revive_max_attempts);
        assert!(candidate.reason_code.is_some());
        assert_silent(&store, next, &probe, sid).await;
    };
    let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
    if let Some(next) = &rebooted {
        next.shutdown_startup_revive_coordinator().await;
        next.teardown_owned_transports_for_shutdown().await;
    }
    if !first_stopped {
        first.shutdown_startup_revive_coordinator().await;
        first.teardown_owned_transports_for_shutdown().await;
    }
    drop(rebooted);
    drop(first);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_retry_open_is_fenced_by_shutdown_without_a_second_budget_reset() {
    use nexus_contracts::{RuntimeSupervisionReason as Reason, RuntimeSupervisionState as Health};

    for shutdown_during_open in [false, true] {
        let path = unique_split_path(if shutdown_during_open {
            "t636-explicit-open-shutdown"
        } else {
            "t636-explicit-open-live"
        });
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid, name) = ("a_t636_explicit", "s_t636_explicit", "t636-explicit");
        seed_live_acp(&store, aid, name, sid).await;
        DaemonState::new(&store)
            .set_boot_epoch("boot_t636_explicit", now())
            .await
            .unwrap();
        let gate = Arc::new(Notify::new());
        let probe = ProbeState {
            open_gate: Some(gate.clone()),
            ..Default::default()
        };
        let config = config_case();
        let state = AppState::wire_with_registry(
            store.clone(),
            &config,
            registry_with_probe(probe.clone()),
        );
        let mut launch = None;
        let checks = async {
            // Reserve the boot coordinator before the first fixture yield, then
            // wait for presume-dead. Ingress readiness alone precedes both.
            state.hold_automatic_supervision_for_test().await.unwrap();
            assert_eq!(probe.spawns.load(Ordering::SeqCst), 0);
            let prior_generation = DaemonState::new(&store)
                .mutate_startup_revive_checked_tx("t636_explicit_cap_seed", now(), |plan, _| {
                    let candidate = plan
                        .as_mut()
                        .unwrap()
                        .candidates
                        .iter_mut()
                        .find(|candidate| candidate.runtime_id == sid)
                        .unwrap();
                    candidate.state = StartupReviveCandidateState::Failed;
                    candidate.attempts = config.revive_max_attempts;
                    candidate.supervision_transition(
                        Health::Capped,
                        Some(Reason::RetryLimit),
                        config.revive_max_attempts,
                        now(),
                        None,
                    )?;
                    Ok(candidate.supervision.as_ref().unwrap().generation)
                })
                .await
                .unwrap();
            // Select the existing durable target through the public explicit-resume path.
            // No automatic coordinator worker is started by this fixture.
            store
                .identity_conn()
                .execute(
                    "UPDATE agent_runtimes SET active=1, stopped_at=NULL WHERE runtime_id=?1",
                    libsql::params![sid],
                )
                .await
                .unwrap();
            let selected = Sessions::new(&store)
                .active_runtime_session_for_agent(aid)
                .await
                .unwrap()
                .expect("fixture selects the retained runtime for explicit resume");
            assert_eq!(selected.session_id.0, sid);
            let copy = state.clone();
            launch = Some(tokio::spawn(async move {
                copy.launch_agent(
                    SpawnRequest {
                        kind: HarnessId::new("other").unwrap(),
                        name: Some(aid.into()),
                        identity_policy: None,
                        cwd: Some("/tmp".into()),
                        project: Some("proj".into()),
                        role: None,
                        initial_prompt: None,
                        resume: None,
                        harness_args: Vec::new(),
                        headless: true,
                        backend: None,
                        auto_reply: None,
                        launch_config: None,
                        model: None,
                        effort: None,
                    },
                    "proj",
                    Some(&admin_caller("proj")),
                )
                .await
            }));
            wait_for(Duration::from_secs(2), || async {
                probe.spawns.load(Ordering::SeqCst) == 1
            })
            .await;
            let staged = DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .unwrap()
                .candidates
                .into_iter()
                .find(|candidate| candidate.runtime_id == sid)
                .unwrap();
            assert_eq!(staged.state, StartupReviveCandidateState::Pending);
            assert_eq!(
                staged.attempts, 0,
                "explicit retry owns one budget reset before native open"
            );
            assert_eq!(
                staged.supervision.as_ref().unwrap().generation,
                prior_generation + 1
            );
            assert_eq!(
                staged.supervision.as_ref().unwrap().report.state,
                Health::Restarting
            );
            assert_ne!(
                state.agent.is_harness_alive(&SessionId(sid.into())),
                Some(true)
            );

            if shutdown_during_open {
                // The open future is still blocked. Shutdown must fence this ordinary
                // explicit call even though it is not a coordinator-owned worker task.
                state.teardown_owned_transports_for_shutdown().await;
            }
            gate.notify_waiters();
            let result = tokio::time::timeout(Duration::from_secs(2), launch.as_mut().unwrap())
                .await
                .expect("explicit open must settle after release/cancellation")
                .unwrap();
            launch.take();
            let after = DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .unwrap()
                .candidates
                .into_iter()
                .find(|candidate| candidate.runtime_id == sid)
                .unwrap();
            assert_eq!(
                after.attempts, 0,
                "completion/shutdown must not spend another attempt"
            );
            assert_eq!(
                after.supervision.as_ref().unwrap().generation,
                prior_generation + 1,
                "completion must not reset the explicit episode again"
            );
            if shutdown_during_open {
                assert!(
                    result.is_err(),
                    "a late explicit open must not report successful publication: {result:?}"
                );
                assert_ne!(
                    state.agent.is_harness_alive(&SessionId(sid.into())),
                    Some(true)
                );
                assert!(
                    !AgentRuntimes::new(&store)
                        .find_by_runtime_id(sid)
                        .await
                        .unwrap()
                        .unwrap()
                        .active,
                    "an open released after teardown must not reactivate the durable runtime"
                );
                assert_ne!(
                    after.supervision.as_ref().unwrap().report.state,
                    Health::Watching,
                    "shutdown must not publish a late Watching checkpoint"
                );
            } else {
                assert!(
                    result.is_ok(),
                    "normal explicit-open mirror must publish: {result:?}"
                );
                assert_eq!(
                    state.agent.is_harness_alive(&SessionId(sid.into())),
                    Some(true)
                );
                assert_eq!(after.state, StartupReviveCandidateState::Adopted);
                assert_eq!(
                    after.supervision.as_ref().unwrap().report.state,
                    Health::Watching
                );
            }
            assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
            assert_silent(&store, &state, &probe, sid).await;
        };
        let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
        if let Some(task) = launch {
            task.abort();
            let _ = task.await;
        }
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
}

#[tokio::test]
async fn boot_failed_checkpoint_keeps_exact_charge_until_storage_recovers() {
    use nexus_contracts::RuntimeSupervisionState as Health;

    // Verdict: unfinished boot claims still require durable reconciliation. A successful native
    // readiness closes that episode; testing another failure starts a separate boot fixture.
    for release_checkpoint in [true, false] {
        let path = unique_split_path("t636-boot-checkpoint");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid) = ("a_t636_checkpoint", "s_t636_checkpoint");
        seed_live_acp(&store, aid, "t636-checkpoint", sid).await;
        DaemonState::new(&store)
            .set_boot_epoch("boot_t636_checkpoint", now())
            .await
            .unwrap();
        let probe = ProbeState::default();
        probe.fail_open_numbers.lock().unwrap().push(1);
        // Install before the first boot recovery attempt; pending attempt zero is allowed.
        store
            .identity_conn()
            .execute_batch(
                "CREATE TRIGGER t636_refuse_failed_attempt_checkpoint
             BEFORE UPDATE OF value ON daemon_state
             WHEN NEW.key = 'startup_revive_state' AND EXISTS (
               SELECT 1 FROM json_each(NEW.value, '$.candidates') AS candidate
               WHERE json_extract(candidate.value, '$.runtime_id') = 's_t636_checkpoint'
                 AND json_extract(candidate.value, '$.state') = 'pending'
                 AND CAST(json_extract(candidate.value, '$.attempts') AS INTEGER) > 0
             )
             BEGIN SELECT RAISE(ABORT, 'injected failed-attempt checkpoint refusal'); END;",
            )
            .await
            .unwrap();
        let state = AppState::wire_with_registry(
            store.clone(),
            &config_case(),
            registry_with_probe(probe.clone()),
        );
        state.set_revive_readiness_timing_for_test(25);
        let checks = async {
            state.wait_for_runtime_identity_ready().await.unwrap();
            state.start_startup_revive_coordinator().await;
            wait_for(Duration::from_secs(8), || async {
                probe.spawns.load(Ordering::SeqCst) == 1
                    && capped_candidate(&store, sid).await.state
                        == StartupReviveCandidateState::InProgress
            })
            .await;
            let interrupted = capped_candidate(&store, sid).await;
            let generation = interrupted.supervision.as_ref().unwrap().generation;
            assert_eq!(interrupted.attempts, 1);
            assert_eq!(
                interrupted
                    .supervision
                    .as_ref()
                    .unwrap()
                    .report
                    .restart_attempts,
                1
            );
            assert_eq!(
                interrupted.supervision.as_ref().unwrap().report.state,
                Health::Restarting
            );
            tokio::time::sleep(Duration::from_millis(1_200)).await;
            assert_eq!(
                probe.spawns.load(Ordering::SeqCst),
                1,
                "failed checkpoint persistence must hold native admission"
            );
            let retained = capped_candidate(&store, sid).await;
            assert_eq!(retained.state, StartupReviveCandidateState::InProgress);
            assert_eq!(
                retained.attempts, 1,
                "storage retries cannot consume another native attempt"
            );
            assert_eq!(
                retained.supervision.as_ref().unwrap().generation,
                generation
            );
            assert_no_recovery_input(&store, &state, &probe, sid).await;

            if release_checkpoint {
                store
                    .identity_conn()
                    .execute_batch("DROP TRIGGER t636_refuse_failed_attempt_checkpoint")
                    .await
                    .unwrap();
                // The retained boot worker reconciles its existing charge; no new message, turn,
                // operator resume, controller restart or budget reset is supplied.
                wait_ready(&state, &probe, sid, 2).await;
                let recovered = capped_candidate(&store, sid).await;
                assert_eq!(recovered.attempts, 2);
                assert_eq!(
                    recovered.supervision.as_ref().unwrap().generation,
                    generation
                );
                assert_eq!(
                    recovered
                        .supervision
                        .as_ref()
                        .unwrap()
                        .report
                        .restart_attempts,
                    2
                );
                assert_eq!(
                    recovered.supervision.as_ref().unwrap().report.state,
                    Health::Watching
                );
                assert_eq!(probe.spawns.load(Ordering::SeqCst), 2);
            } else {
                // A known failed native open stays charged through shutdown, even when SQL
                // refuses its checkpoint. A second drain after storage recovers cannot refund it.
                state.shutdown_startup_revive_coordinator().await;
                assert_eq!(capped_candidate(&store, sid).await, retained);
                store
                    .identity_conn()
                    .execute_batch("DROP TRIGGER t636_refuse_failed_attempt_checkpoint")
                    .await
                    .unwrap();
                state.shutdown_startup_revive_coordinator().await;
                assert_eq!(capped_candidate(&store, sid).await, retained);
                assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
            }
            assert_no_recovery_input(&store, &state, &probe, sid).await;
        };
        let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
        let _ = store
            .identity_conn()
            .execute_batch("DROP TRIGGER IF EXISTS t636_refuse_failed_attempt_checkpoint")
            .await;
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        drop(state);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
}

async fn capped_candidate(store: &Store, sid: &str) -> StartupReviveCandidate {
    DaemonState::new(store)
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .into_iter()
        .find(|candidate| candidate.runtime_id == sid)
        .unwrap()
}

async fn advance_capped_deadline(store: &Store, aid: &str, sid: &str) {
    use nexus_contracts::{RuntimeSupervisionReason as Reason, RuntimeSupervisionState as Health};
    let clock_now = now();
    DaemonState::new(store)
        .mutate_startup_revive_checked_tx(
            "t636_advance_slow_deadline",
            clock_now,
            |plan, stopped| {
                assert!(
                    !stopped.contains(sid, aid),
                    "clock action must never reopen an operator stop"
                );
                let c = plan
                    .as_mut()
                    .unwrap()
                    .candidates
                    .iter_mut()
                    .find(|candidate| candidate.runtime_id == sid && candidate.agent_id == aid)
                    .unwrap();
                assert_eq!(c.state, StartupReviveCandidateState::Failed);
                let limit = c.supervision.as_ref().unwrap().report.attempt_limit;
                assert!(c.attempts >= limit);
                let attempts = c.attempts;
                let generation = c.supervision.as_ref().unwrap().generation;
                c.supervision_transition(
                    Health::Backoff,
                    Some(Reason::RetryLimit),
                    limit,
                    clock_now,
                    Some(clock_now.saturating_sub(1)),
                )?;
                assert_eq!(
                    c.attempts, attempts,
                    "clock advancement does not refill the burst budget"
                );
                assert_eq!(c.supervision.as_ref().unwrap().generation, generation);
                Ok(())
            },
        )
        .await
        .unwrap();
}

async fn assert_no_recovery_input(store: &Store, state: &AppState, probe: &ProbeState, sid: &str) {
    assert_silent(store, state, probe, sid).await;
    assert!(
        !nexus_store::repos::CommandIntents::new(store)
            .has_pending_harness_prompt_for_session(sid, now())
            .await
            .unwrap(),
        "native recovery must not manufacture a prompt intent"
    );
    let mut rows = store
        .conn
        .query(
            "SELECT COUNT(*) FROM in_flight WHERE recipient_session=?1",
            libsql::params![sid],
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0,
        "recovery must create no pending, terminal or acknowledged synthetic deliveries"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn boot_cap_is_not_a_policy_timer_and_conditional_recovery_preserves_its_budget() {
    use nexus_contracts::RuntimeSupervisionState as Health;

    // The mock obeys native process semantics: session/new cannot retry a failed native open.
    for connected in [false, true] {
        let state = ProbeState::default();
        state.fail_from_open.store(1, Ordering::SeqCst);
        let adapter = ProbeAdapter {
            state: state.clone(),
            alive: Arc::new(AtomicBool::new(connected)),
        };
        assert!(adapter.resume("retained-native-root").await.is_err());
        assert_eq!(state.spawns.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.new_session_only().await.is_ok(), connected);
        assert_eq!(state.spawns.load(Ordering::SeqCst), 1);
        assert_eq!(adapter.is_alive(), connected);
        assert!(state.injected.lock().unwrap().is_empty());
    }

    for operator_stopped in [false, true] {
        let path = unique_split_path("t636-cap-policy-boundary");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid, name) = ("a_t636_slow", "s_t636_slow", "t636-slow");
        seed_live_acp(&store, aid, name, sid).await;
        DaemonState::new(&store)
            .set_boot_epoch("boot_t636_slow_1", now())
            .await
            .unwrap();
        let probe = ProbeState::default();
        probe.fail_from_open.store(1, Ordering::SeqCst);
        let mut config = config_case();
        config.revive_max_attempts = 2;
        let first = AppState::wire_with_registry(
            store.clone(),
            &config,
            registry_with_probe(probe.clone()),
        );
        first.set_revive_readiness_timing_for_test(25);
        let mut next: Option<AppState> = None;
        let mut first_stopped = false;
        let checks = async {
            first.wait_for_runtime_identity_ready().await.unwrap();
            first.start_startup_revive_coordinator().await;
            wait_for(Duration::from_secs(8), || async {
                first
                    .startup_revive_status()
                    .await
                    .is_some_and(|report| report.failed == 1)
            })
            .await;
            let cap = capped_candidate(&store, sid).await;
            assert_eq!(cap.attempts, config.revive_max_attempts);
            let due = cap.supervision.as_ref().unwrap().report.next_retry_at_ms;
            let generation = cap.supervision.as_ref().unwrap().generation;
            let boot_opens = config.revive_max_attempts as usize;
            assert_eq!(probe.spawns.load(Ordering::SeqCst), boot_opens);
            assert_no_recovery_input(&store, &first, &probe, sid).await;
            first.shutdown_startup_revive_coordinator().await;
            first.teardown_owned_transports_for_shutdown().await;
            first_stopped = true;

            DaemonState::new(&store)
                .set_boot_epoch("boot_t636_slow_2", now())
                .await
                .unwrap();
            let reboot = AppState::wire_with_registry(
                store.clone(),
                &config,
                registry_with_probe(probe.clone()),
            );
            reboot.set_revive_readiness_timing_for_test(25);
            next = Some(reboot);
            let reboot = next.as_ref().unwrap();
            reboot.wait_for_runtime_identity_ready().await.unwrap();
            reboot.start_startup_revive_coordinator().await;
            tokio::time::sleep(Duration::from_millis(250)).await;
            let retained = capped_candidate(&store, sid).await;
            assert_eq!(retained.state, StartupReviveCandidateState::Failed);
            assert_eq!(retained.attempts, cap.attempts);
            assert_eq!(
                retained.supervision.as_ref().unwrap().generation,
                generation
            );
            assert_eq!(
                retained
                    .supervision
                    .as_ref()
                    .unwrap()
                    .report
                    .next_retry_at_ms,
                due
            );
            assert_eq!(
                probe.spawns.load(Ordering::SeqCst),
                boot_opens,
                "reboot cannot refill a cap"
            );

            // Verdict: a retained legacy cooldown is evidence, never steady-state authority.
            // Advancing it does not start a hidden retry. Optional callers own their schedule.
            advance_capped_deadline(&store, aid, sid).await;
            tokio::time::sleep(Duration::from_millis(350)).await;
            assert_eq!(probe.spawns.load(Ordering::SeqCst), boot_opens);
            assert_eq!(capped_candidate(&store, sid).await.attempts, cap.attempts);
            assert!(recover_once(reboot, sid).await.error.is_some());
            assert_eq!(probe.spawns.load(Ordering::SeqCst), boot_opens + 1);
            let failed = capped_candidate(&store, sid).await;
            assert_eq!(
                failed.attempts, cap.attempts,
                "conditional recovery does not mutate a policy budget"
            );
            assert_eq!(failed.supervision.as_ref().unwrap().generation, generation);
            assert_no_recovery_input(&store, reboot, &probe, sid).await;

            // The fake native condition improves. That fact alone cannot schedule another open.
            probe.fail_from_open.store(0, Ordering::SeqCst);
            let retry = snapshot_case(reboot, sid).await;
            tokio::time::sleep(Duration::from_millis(250)).await;
            assert_eq!(probe.spawns.load(Ordering::SeqCst), boot_opens + 1);
            if operator_stopped {
                reboot
                    .remove_agent(&admin_caller("proj"), None, name, true)
                    .await
                    .unwrap();
                let stale = recovery_request(
                    reboot,
                    "recover",
                    serde_json::json!({
                    "sessionId":sid,"expectedRevision":retry["revision"]}),
                )
                .await;
                assert_eq!(stale.error.unwrap().code, nexus_contracts::codes::CONFLICT);
                tokio::time::sleep(Duration::from_millis(750)).await;
                assert_eq!(probe.spawns.load(Ordering::SeqCst), boot_opens + 1);
                assert!(DaemonState::new(&store)
                    .startup_revive_operator_stopped()
                    .await
                    .unwrap()
                    .contains(sid, aid));
                assert_ne!(
                    reboot.agent.is_harness_alive(&SessionId(sid.into())),
                    Some(true)
                );
                let stopped = capped_candidate(&store, sid).await;
                assert_eq!(stopped.state, StartupReviveCandidateState::Skipped);
                assert_eq!(stopped.reason_code.as_deref(), Some("operator_stopped"));
                assert_eq!(
                    stopped.supervision.as_ref().unwrap().report.state,
                    Health::Disabled
                );
                assert!(stopped
                    .supervision
                    .as_ref()
                    .unwrap()
                    .report
                    .next_retry_at_ms
                    .is_none());
                assert_eq!(stopped.attempts, cap.attempts);
            } else {
                assert!(recover_once(reboot, sid).await.error.is_none());
                wait_ready(reboot, &probe, sid, boot_opens + 2).await;
                let ready = capped_candidate(&store, sid).await;
                assert_eq!(
                    ready.attempts, cap.attempts,
                    "native recovery cannot implicitly reset a budget"
                );
                assert_eq!(ready.supervision.as_ref().unwrap().generation, generation);
                assert_eq!(
                    ready.supervision.as_ref().unwrap().report.state,
                    Health::Watching
                );
            }
            assert_no_recovery_input(&store, reboot, &probe, sid).await;
        };
        let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
        if let Some(reboot) = &next {
            reboot.shutdown_startup_revive_coordinator().await;
            reboot.teardown_owned_transports_for_shutdown().await;
        }
        if !first_stopped {
            first.shutdown_startup_revive_coordinator().await;
            first.teardown_owned_transports_for_shutdown().await;
        }
        drop(next);
        drop(first);
        drop(store);
        drop(daemon);
        cleanup_db(&path);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    }
}

#[tokio::test]
async fn bad_optional_counter_never_prevents_boot_or_operator_stop() {
    use nexus_store::repos::daemon_state::runtime_recovery_intent_key;
    for raw in ["{invalid".to_string(),
        serde_json::json!({"agent_id":"a_t636_counter","revision":9007199254740991_u64,"desired":"running"}).to_string()] {
        let path = unique_split_path("t636-invalid-intent");
        let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let (aid, sid, name) = ("a_t636_counter", "s_t636_counter", "t636-counter");
        seed_live_acp(&store, aid, name, sid).await;
        store.identity_conn().execute("INSERT INTO daemon_state (key,value,updated_at) VALUES (?1,?2,1)",
            libsql::params![runtime_recovery_intent_key(sid), raw]).await.unwrap();
        let probe = ProbeState::default();
        let state = AppState::wire_with_registry(store.clone(), &config_case(), registry_with_probe(probe.clone()));
        state.set_revive_readiness_timing_for_test(25);
        let checks = async {
            state.wait_for_runtime_identity_ready().await.unwrap();
            state.start_startup_revive_coordinator().await;
            wait_ready(&state, &probe, sid, 1).await;
            assert!(recovery_request(&state, "recoverySnapshot", serde_json::json!({"sessionId":sid})).await.error.is_some());
            state.remove_agent(&admin_caller("proj"), None, name, true).await.unwrap();
            assert!(DaemonState::new(&store).startup_revive_operator_stopped().await.unwrap().contains(sid, aid));
            assert_ne!(state.agent.is_harness_alive(&SessionId(sid.into())), Some(true));
            assert!(probe.kills.load(Ordering::SeqCst) > 0, "Stop must tear down the native process despite optional metadata");
            assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
            assert_no_recovery_input(&store, &state, &probe, sid).await;
        };
        let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        drop(state); drop(store); drop(daemon); cleanup_db(&path);
        if let Err(panic) = result { std::panic::resume_unwind(panic); }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn confirmed_failed_open_cleanup_survives_reboot_without_automatic_boot_revival() {
    let path = unique_split_path("t636-cleanup-proof-reboot");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let (aid, sid) = ("a_t636_cleanup", "s_t636_cleanup");
    seed_live_acp(&store, aid, "t636-cleanup", sid).await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_cleanup_1", now())
        .await
        .unwrap();
    let probe = ProbeState::default();
    let first = AppState::wire_with_registry(
        store.clone(),
        &config_case(),
        registry_with_probe(probe.clone()),
    );
    first.set_revive_readiness_timing_for_test(25);
    let mut rebooted: Option<AppState> = None;
    let mut first_stopped = false;
    let checks = async {
        first.wait_for_runtime_identity_ready().await.unwrap();
        first.start_startup_revive_coordinator().await;
        wait_ready(&first, &probe, sid, 1).await;
        probe.exit_native_processes();
        probe.fail_open_numbers.lock().unwrap().push(2);
        assert!(recover_once(&first, sid).await.error.is_some());
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 2);
        let charged = capped_candidate(&store, sid).await.attempts;
        assert_no_recovery_input(&store, &first, &probe, sid).await;
        first.shutdown_startup_revive_coordinator().await;
        first.teardown_owned_transports_for_shutdown().await;
        first_stopped = true;

        // No bound adapter survives this AppState. Only the confirmed owned cleanup receipt
        // permits recovery; a generic empty registry is covered by the opposite IPC control.
        DaemonState::new(&store)
            .set_boot_epoch("boot_cleanup_2", now())
            .await
            .unwrap();
        let mut config = config_case();
        config.revive_on_startup = false;
        let next = AppState::wire_with_registry(
            store.clone(),
            &config,
            registry_with_probe(probe.clone()),
        );
        next.hold_automatic_supervision_for_test().await.unwrap();
        rebooted = Some(next);
        let next = rebooted.as_ref().unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(
            probe.spawns.load(Ordering::SeqCst),
            2,
            "boot-disabled core must not run optional policy"
        );
        let snapshot = snapshot_case(next, sid).await;
        assert_eq!(snapshot["status"], "exited");
        assert_eq!(snapshot["resumable"], true);
        assert!(recover_once(next, sid).await.error.is_none());
        assert_eq!(probe.spawns.load(Ordering::SeqCst), 3);
        assert_eq!(
            next.agent.is_harness_alive(&SessionId(sid.into())),
            Some(true)
        );
        assert_eq!(
            capped_candidate(&store, sid).await.attempts,
            charged,
            "conditional recovery cannot refill the retained boot budget"
        );
        assert_no_recovery_input(&store, next, &probe, sid).await;
        next.agent
            .prompt(
                &SessionId(sid.into()),
                "the actual message after cleanup".into(),
            )
            .await
            .unwrap();
        wait_for(Duration::from_secs(2), || async {
            probe.injected.lock().unwrap().len() == 1
        })
        .await;
        assert_eq!(
            *probe.injected.lock().unwrap(),
            vec!["the actual message after cleanup".to_string()]
        );
    };
    let result = std::panic::AssertUnwindSafe(checks).catch_unwind().await;
    if let Some(next) = &rebooted {
        next.shutdown_startup_revive_coordinator().await;
        next.teardown_owned_transports_for_shutdown().await;
    }
    if !first_stopped {
        first.shutdown_startup_revive_coordinator().await;
        first.teardown_owned_transports_for_shutdown().await;
    }
    drop(rebooted);
    drop(first);
    drop(store);
    drop(daemon);
    cleanup_db(&path);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
