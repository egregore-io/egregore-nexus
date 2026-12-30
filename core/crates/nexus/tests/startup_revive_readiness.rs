//! T-459: a locked desktop prerequisite must not launch or exhaust startup revival.
use async_trait::async_trait;
use nexus::daemon::AppState;
use nexus_agent::adapter::{Adapter, AdapterInjectError, StreamEvent};
use nexus_agent::AdapterRegistry;
use nexus_common::{now, Config, NexusError};
use nexus_contracts::{Caller, HarnessId, SessionId, Tier};
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, IdentitySessions, Inbox, NewAgent, NewAgentRuntime,
    NewSession, Sessions,
};
use nexus_store::{DaemonStore, Store};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
static READY: AtomicBool = AtomicBool::new(false);
struct HeldHarness;
impl nexus_harness_core::Harness for HeldHarness {
    fn program(&self) -> &'static str {
        ""
    }
    fn agent_token(&self) -> &'static str {
        "other"
    }
    fn display_name(&self) -> &'static str {
        "Fixture"
    }
    fn revive_readiness(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), &'static str>> + Send>> {
        Box::pin(std::future::ready(if READY.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err("login_keyring_not_ready")
        }))
    }
}
static HELD: HeldHarness = HeldHarness;
static TEST_SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
fn init_contract() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        assert!(nexus::harness_registry::init_harness_registry(&[(
            HarnessId::new("other").unwrap(),
            &HELD
        )]))
    });
}
async fn seed_live_acp(store: &Store, aid: &str, name: &str, sid: &str, harness: &str) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: "proj".into(),
            name: Some(name.into()),
            default_harness: Some(harness.into()),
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
            harness: harness.into(),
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
            agent: Some(harness.into()),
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
                harness: harness.into(),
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
    open_entered: Arc<Notify>,
    open_gate: Option<Arc<Notify>>,
    hang_open: bool,
    crash_after_ms: Option<u64>,
}

struct ProbeAdapter {
    state: ProbeState,
    alive: Arc<AtomicBool>,
}

#[async_trait]
impl Adapter for ProbeAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.state.spawns.fetch_add(1, Ordering::SeqCst);
        self.state.open_entered.notify_waiters();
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

fn registry_with_probe(probe: ProbeState, ready: ProbeState) -> AdapterRegistry {
    let mut reg = AdapterRegistry::new();
    for (kind, probe) in [("other", probe), ("pi", ready)] {
        reg.register(
            &HarnessId::new(kind).unwrap(),
            Arc::new(move |_| {
                Arc::new(ProbeAdapter {
                    state: probe.clone(),
                    alive: Arc::new(AtomicBool::new(false)),
                }) as Arc<dyn Adapter>
            }),
        );
    }
    reg
}
fn admin_caller() -> Caller {
    Caller {
        session: SessionId("s_admin".into()),
        agent_id: None,
        name: "operator".into(),
        tier: Tier::Admin,
        project: "proj".into(),
        locality: Default::default(),
        access: None,
        principal_id: None,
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
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition not met within {timeout:?}");
}

#[tokio::test]
async fn locked_prerequisite_holds_without_spawning_then_unlock_revives_once() {
    let _serial = TEST_SERIAL.lock().await;
    init_contract();
    READY.store(false, Ordering::SeqCst);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("daemon.db");
    let daemon = DaemonStore::open(path.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_held", "held", "s_held", "other").await;
    seed_live_acp(&store, "a_ready", "ready", "s_ready", "pi").await;
    DaemonState::new(&store)
        .set_boot_epoch("boot_keyring", now())
        .await
        .unwrap();
    let probe = ProbeState::default();
    let ready = ProbeState::default();
    let cfg = Config {
        revive_on_startup: true,
        revive_max_concurrency: 1,
        revive_max_attempts: 1,
        revive_crash_loop_window_ms: 20,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(
        store.clone(),
        &cfg,
        registry_with_probe(probe.clone(), ready.clone()),
    );
    state.set_revive_readiness_timing_for_test(40);
    state.wait_for_runtime_identity_ready().await.unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(
        probe.spawns.load(Ordering::SeqCst),
        0,
        "locked keyring must prevent any vendor launch"
    );
    let status = state.startup_revive_status().await.unwrap();
    let held = status
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_held")
        .unwrap();
    assert_eq!(held.attempts, 0, "waiting must not exhaust launch retries");
    assert_eq!(held.reason_code.as_deref(), Some("login_keyring_not_ready"));
    assert_eq!(held.notice_status, "none");
    assert_eq!(status.notice_pending, 0);
    wait_for(Duration::from_secs(3), || async {
        ready.spawns.load(Ordering::SeqCst) == 1
    })
    .await;
    // Readiness holds must stay silent: never inject prompts or bus messages into "triage".
    seed_live_acp(&store, "a_triage", "triage", "s_triage", "pi").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let notices = Inbox::new(&store)
        .pending_for(&SessionId("s_triage".into()), "proj", 10)
        .await
        .unwrap();
    assert!(
        notices.is_empty(),
        "readiness hold must send zero bus/inbox notices to triage"
    );
    let status = state.startup_revive_status().await.unwrap();
    let held = status
        .candidates
        .iter()
        .find(|c| c.runtime_id == "s_held")
        .unwrap();
    assert_eq!(held.reason_code.as_deref(), Some("login_keyring_not_ready"));
    assert_eq!(held.notice_status, "none");
    let waking = {
        let state = state.clone();
        tokio::spawn(async move { state.ensure_alive_agent("a_held").await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !waking.is_finished(),
        "message wake must also wait instead of bypassing readiness"
    );
    assert_eq!(probe.spawns.load(Ordering::SeqCst), 0);
    READY.store(true, Ordering::SeqCst);
    wait_for(Duration::from_secs(8), || async {
        probe.spawns.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(probe.spawns.load(Ordering::SeqCst), 1);
    assert_eq!(waking.await.unwrap().unwrap().0, "s_held");
    // An operator stop while an ordinary wake is held must revoke that wake permanently.
    READY.store(false, Ordering::SeqCst);
    seed_live_acp(&store, "a_stop", "stop-me", "s_stop", "other").await;
    let before = probe.spawns.load(Ordering::SeqCst);
    let stopped_wake = {
        let state = state.clone();
        tokio::spawn(async move { state.ensure_alive_agent("a_stop").await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    state
        .remove_agent(&admin_caller(), None, "stop-me", true)
        .await
        .unwrap();
    READY.store(true, Ordering::SeqCst);
    assert!(tokio::time::timeout(Duration::from_secs(2), stopped_wake)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(probe.spawns.load(Ordering::SeqCst), before);
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn repeated_locked_observed_plans_do_not_mutate_reporting() {
    let _serial = TEST_SERIAL.lock().await;
    init_contract();
    READY.store(false, Ordering::SeqCst);
    let root = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(root.path().join("report.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_report", "report-held", "s_report", "other").await;
    let probe = ProbeState::default();
    let mut registry = registry_with_probe(probe.clone(), ProbeState::default());
    registry.register_observed(
        &HarnessId::new("other").unwrap(),
        Arc::new(move |_| {
            Arc::new(ProbeAdapter {
                state: probe.clone(),
                alive: Arc::new(AtomicBool::new(false)),
            }) as Arc<dyn Adapter>
        }),
        nexus_harness_antigravity::AntigravityAdapter::model_reporting_profile(),
    );
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(store.clone(), &cfg, registry);
    state.set_revive_readiness_timing_for_test(25);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let before = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_report")
        .await
        .unwrap()
        .unwrap();
    let waking = {
        let state = state.clone();
        tokio::spawn(async move { state.ensure_alive_agent("a_report").await })
    };
    tokio::time::sleep(Duration::from_millis(220)).await;
    let after = AgentRuntimes::new(&store)
        .find_by_runtime_id("s_report")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        before.model_report_revision, after.model_report_revision,
        "locked polls must not commit reporting claims"
    );
    assert_eq!(before.model_observer_token, after.model_observer_token);
    assert_eq!(
        before.model_observer_sequence,
        after.model_observer_sequence
    );
    assert_eq!(
        serde_json::to_value(before.model_report).unwrap(),
        serde_json::to_value(after.model_report).unwrap()
    );
    state.shutdown_startup_revive_coordinator().await;
    let _ = waking.await;
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn pending_mail_and_explicit_requeue_do_not_block_other_recipients() {
    let _serial = TEST_SERIAL.lock().await;
    init_contract();
    for explicit in [false, true] {
        READY.store(false, Ordering::SeqCst);
        let root = tempfile::tempdir().unwrap();
        let daemon = DaemonStore::open(root.path().join("mail.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_live_acp(&store, "a_mail_held", "mail-held", "s_a_mail_held", "other").await;
        seed_live_acp(&store, "a_mail_ready", "mail-ready", "s_z_mail_ready", "pi").await;
        let held = ProbeState::default();
        let ready = ProbeState::default();
        let cfg = Config {
            revive_on_startup: false,
            revive_max_concurrency: 1,
            ..Config::default()
        };
        let state = AppState::wire_with_registry(
            store.clone(),
            &cfg,
            registry_with_probe(held.clone(), ready.clone()),
        );
        state.set_revive_readiness_timing_for_test(25);
        state.wait_for_runtime_identity_ready().await.unwrap();
        let send = |name| {
            let state = state.clone();
            async move {
                state
                    .bus
                    .send(
                        &admin_caller(),
                        nexus_contracts::SendRequest {
                            to: nexus_contracts::SendTarget::dm_name(name),
                            body: "queued fixture".into(),
                            summary: None,
                            idempotency_key: None,
                            mention: vec![],
                            metadata: None,
                            auto_reply: false,
                        },
                    )
                    .await
                    .unwrap();
            }
        };
        send("mail-held").await;
        let drive = |state: AppState| {
            tokio::spawn(async move {
                if explicit {
                    state.drive_explicit_delivery_requeue().await;
                } else {
                    state.respawn_pending_agents().await;
                }
            })
        };
        let driving = drive(state.clone());
        tokio::time::sleep(Duration::from_millis(120)).await;
        // Repeated sweeps and explicit requeues must coalesce, not stack spawn waiters.
        for _ in 0..25 {
            state.respawn_pending_agents().await;
            state.drive_explicit_delivery_requeue().await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(state.background_recovery_count_for_test(), 1);

        send("mail-ready").await;
        let later_driving = drive(state.clone());
        wait_for(Duration::from_secs(2), || async {
            ready.spawns.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(held.spawns.load(Ordering::SeqCst), 0);
        state.shutdown_startup_revive_coordinator().await;
        let _ = driving.await;
        let _ = later_driving.await;
        state.teardown_owned_transports_for_shutdown().await;
    }
}

#[tokio::test]
async fn startup_and_ordinary_wake_share_one_unpublished_spawn() {
    let _serial = TEST_SERIAL.lock().await;
    init_contract();
    READY.store(true, Ordering::SeqCst);
    let root = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(root.path().join("race.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_race", "race", "s_race", "other").await;
    let gate = Arc::new(Notify::new());
    let probe = ProbeState {
        open_gate: Some(gate.clone()),
        ..Default::default()
    };
    let cfg = Config {
        revive_on_startup: true,
        revive_crash_loop_window_ms: 20,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(
        store,
        &cfg,
        registry_with_probe(probe.clone(), ProbeState::default()),
    );
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(2), || async {
        probe.spawns.load(Ordering::SeqCst) == 1
    })
    .await;
    let waking = {
        let state = state.clone();
        tokio::spawn(async move { state.ensure_alive_agent("a_race").await })
    };
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(
        probe.spawns.load(Ordering::SeqCst),
        1,
        "second caller must not spawn an unpublished duplicate"
    );
    gate.notify_waiters();
    assert_eq!(waking.await.unwrap().unwrap().0, "s_race");
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
}
#[tokio::test]
async fn older_explicit_resume_cannot_outlive_later_stop() {
    let _serial = TEST_SERIAL.lock().await;
    init_contract();
    READY.store(false, Ordering::SeqCst);
    let root = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(root.path().join("race.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_bravo", "bravo-fixture", "s_bravo", "other").await;
    let probe = ProbeState::default();
    let cfg = Config {
        revive_on_startup: false,
        ..Config::default()
    };
    let state = AppState::wire_with_registry(
        store.clone(),
        &cfg,
        registry_with_probe(probe.clone(), ProbeState::default()),
    );
    state.set_revive_readiness_timing_for_test(40);
    state.wait_for_runtime_identity_ready().await.unwrap();
    let cp = state.clone();
    let wake = tokio::spawn(async move { cp.ensure_alive_agent("a_bravo").await });
    tokio::time::sleep(Duration::from_millis(120)).await;
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET active=1, stopped_at=NULL WHERE runtime_id='s_bravo'",
            (),
        )
        .await
        .unwrap();
    let cp = state.clone();
    let older = tokio::spawn(async move {
        cp.launch_agent(
            nexus_contracts::SpawnRequest {
                kind: HarnessId::new("other").unwrap(),
                name: Some("a_bravo".into()),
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
                return_when_starting: false,
            },
            "proj",
            Some(&admin_caller()),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    if older.is_finished() {
        panic!("did not reach spawn wait: {:?}", older.await);
    }
    state
        .remove_agent(&admin_caller(), None, "bravo-fixture", true)
        .await
        .unwrap();
    READY.store(true, Ordering::SeqCst);
    let _ = tokio::time::timeout(Duration::from_secs(3), wake)
        .await
        .unwrap()
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(3), older)
        .await
        .unwrap()
        .unwrap();
    let stopped = DaemonState::new(&store)
        .startup_revive_operator_stopped()
        .await
        .unwrap()
        .contains("s_bravo", "a_bravo");
    let opens = probe.spawns.load(Ordering::SeqCst);
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    assert!(
        result.is_err() && stopped && opens == 0,
        "older resume ok={} stopped={} opens={}",
        result.is_ok(),
        stopped,
        opens
    );
}

#[tokio::test]
async fn cold_unbound_appserver_must_validate_resume_instead_of_reporting_adopted() {
    let _serial = TEST_SERIAL.lock().await;
    init_contract();
    let root = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(root.path().join("cold-appserver.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    seed_live_acp(&store, "a_cold", "cold-appserver", "s_cold", "codex").await;
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET transport='codex-appserver' WHERE runtime_id='s_cold'",
            (),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET transport='codex-appserver', harness_session_id=NULL WHERE session_id='s_cold'",
            (),
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE identity_sessions SET native_resume_key=NULL WHERE runtime_id='s_cold'",
            (),
        )
        .await
        .unwrap();
    let cfg = Config {
        revive_on_startup: true,
        ..Config::default()
    };
    let state = AppState::wire_pty(store, &cfg);
    state.wait_for_runtime_identity_ready().await.unwrap();
    wait_for(Duration::from_secs(3), || async {
        state
            .startup_revive_status()
            .await
            .is_some_and(|s| s.adopted + s.failed > 0)
    })
    .await;
    let status = state.startup_revive_status().await.unwrap();
    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    assert_eq!(
        status.adopted, 0,
        "unbound transport None is not live identity proof"
    );
    assert_eq!(status.failed, 1, "missing native resume must reach existing route validation without launching any real vendor");
    assert_eq!(
        status.candidates[0].reason_code.as_deref(),
        Some("missing_native_session_id")
    );
}
