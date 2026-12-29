//! T-1864 registry truth, mux-host build tracking, dead-process transition, and `nexus agents doctor` tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::app::agents_doctor::AgentsDoctorRequest;
use nexus::daemon::AppState;
use nexus_common::Config;
use nexus_contracts::{HarnessId, InputHealth, Presence, SessionId};
use nexus_pty::HarnessInput;
use nexus_store::repos::{AgentRuntimes, Agents, DeveloperEvents, NewAgent, Sessions};
use nexus_store::Store;

const PROJECT: &str = "default";

struct ToggleableInput {
    alive: AtomicBool,
    unresponsive: AtomicBool,
}

#[async_trait]
impl HarnessInput for ToggleableInput {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn check_input_health(&self) -> InputHealth {
        if !self.alive.load(Ordering::SeqCst) {
            InputHealth::Dead
        } else if self.unresponsive.load(Ordering::SeqCst) {
            InputHealth::Unresponsive("simulated stalled composer".into())
        } else {
            InputHealth::Healthy
        }
    }
}

#[tokio::test]
async fn agents_doctor_reports_null_pid_stale_busy_and_stalled_deliveries() {
    let tmp_dir = tempfile::Builder::new()
        .prefix("t1864r3")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = tmp_dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.heartbeat_ttl_ms = 60_000;
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let sid = SessionId("s_t1864_doctor_drift".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t1864_doctor_drift".into(),
            project: PROJECT.into(),
            name: Some("rover-sim".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            "a_t1864_doctor_drift",
            Some("rover-sim"),
            PROJECT,
            HarnessId::new("agy").unwrap(),
            None,
            "ck_t1864_doc",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();

    // Simulate Rover's 8.3.62 state: active runtime with os_pid=NULL, stale busy presence,
    // no active turn, and a delivery_stalled event with a pending delivery.
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::Busy)
        .await
        .unwrap();
    DeveloperEvents::new(&store)
        .append_agent_lifecycle_with_data(
            "rover-sim",
            &sid,
            "delivery_stalled",
            Some("stalled"),
            Some("{\"consecutive_deferrals\":5}"),
            nexus_common::now(),
        )
        .await
        .unwrap();

    let report = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("rover-sim".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(!report.healthy);
    assert_eq!(report.total_agents, 1);
    assert_eq!(report.unhealthy_agents, 1);
    let entry = &report.agents[0];
    assert_eq!(entry.name, "rover-sim");
    assert!(entry.registry_os_pid.is_none());
    assert!(entry
        .discrepancies
        .iter()
        .any(|d| d == "active_with_null_os_pid"));
    assert!(entry
        .discrepancies
        .iter()
        .any(|d| d == "busy_without_active_turn"));
    assert!(entry
        .discrepancies
        .iter()
        .any(|d| d == "active_with_unbound_backend"));

    // Periodic activity liveness pass must clear stale busy across BOTH sessions and agent_runtimes.
    state.reconcile_activity_liveness_once().await;
    let sess = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sess.presence.as_deref(), Some("online"));
    assert_eq!(rt.presence.as_deref(), Some("online"));

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn dead_process_transitions_runtime_to_stopped_while_unresponsive_stays_report_only() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60; // keeper ticks every 30ms
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let sid = SessionId("s_t1864_dead_transition".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t1864_dead_transition".into(),
            project: PROJECT.into(),
            name: Some("crash-sim".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            "a_t1864_dead_transition",
            Some("crash-sim"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_t1864_crash",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let input = Arc::new(ToggleableInput {
        alive: AtomicBool::new(true),
        unresponsive: AtomicBool::new(false),
    });
    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.transport().bind(sid.clone(), input.clone());

    // Simulate external SIGKILL (process exited -> InputHealth::Dead).
    input.alive.store(false, Ordering::SeqCst);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let rt = AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid.0)
            .await
            .unwrap()
            .unwrap();
        let sess = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        if !rt.active && sess.presence.as_deref() == Some("offline") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "dead process must transition runtime to stopped/offline (got active={}, presence={:?})",
            rt.active,
            sess.presence
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    state.teardown_owned_transports_for_shutdown().await;
}

#[test]
fn mux_manifest_tracks_owning_build_and_falls_back_to_proc_exe() {
    let manifest_with_exe = nexus_mux::MuxManifest {
        session_id: "s_mux_build".into(),
        pid: std::process::id(),
        child_pid: None,
        scope_unit: None,
        socket_path: "/tmp/test.sock".into(),
        token: "tok".into(),
        protocol_version: nexus_mux::PROTOCOL_VERSION,
        cols: 80,
        rows: 24,
        created_at_ms: 1,
        host_exe: Some("/opt/nexus/desktop-058/runtime/bin/nexus".into()),
        host_version: Some("8.3.62".into()),
    };
    assert_eq!(
        manifest_with_exe.resolved_host_exe().as_deref(),
        Some("/opt/nexus/desktop-058/runtime/bin/nexus")
    );

    // Legacy manifest without host_exe deserializes cleanly and resolves live /proc/<pid>/exe on Linux.
    let legacy_json = serde_json::json!({
        "session_id": "s_mux_legacy",
        "pid": std::process::id(),
        "child_pid": null,
        "scope_unit": null,
        "socket_path": "/tmp/legacy.sock",
        "token": "tok",
        "protocol_version": 2,
        "cols": 80,
        "rows": 24,
        "created_at_ms": 1
    });
    let legacy: nexus_mux::MuxManifest = serde_json::from_value(legacy_json).unwrap();
    assert!(legacy.host_exe.is_none());
    #[cfg(target_os = "linux")]
    assert!(
        legacy.resolved_host_exe().is_some(),
        "legacy manifest for live pid must resolve /proc/<pid>/exe on Linux"
    );
}

#[tokio::test]
async fn prompt_readiness_rejects_blocking_dialog_accepts_busy_tray_and_reports_unknown_without_cycling(
) {
    use nexus_contracts::PromptReadiness;
    use nexus_pty::TuiSubmitStrategy;

    // 1. Structural TUI parser checks for Antigravity:
    //    - Blocking dialog with no input anchor is NOT prompt-ready.
    let dialog_pane = "Allow this command?\n  1. Allow once\n  2. Deny\n";
    assert!(
        TuiSubmitStrategy::Antigravity
            .blocking_dialog(dialog_pane)
            .is_some(),
        "blocking dialog must be detected"
    );
    assert!(
        !TuiSubmitStrategy::Antigravity.prompt_or_busy_queue_ready(dialog_pane),
        "blocking dialog with no input anchor must NOT be prompt-ready"
    );

    //    - Coherent screen with no input anchor and no dialog is NOT prompt-ready.
    let no_anchor_pane = "Antigravity initializing...\nLoading workspace...\n";
    assert!(
        !TuiSubmitStrategy::Antigravity.prompt_or_busy_queue_ready(no_anchor_pane),
        "screen without input anchor must NOT be prompt-ready"
    );

    //    - Valid tall busy task tray below closed composer IS prompt/queue ready.
    let mut busy_tray_lines = vec![
        "────────────────────────────────────────".to_string(),
        "> ".to_string(),
        "────────────────────────────────────────".to_string(),
    ];
    for i in 1..=12 {
        busy_tray_lines.push(format!("● [18:01:{i:02}] Running tool step {i}"));
    }
    busy_tray_lines.push("────────────────────────────────────────".to_string());
    busy_tray_lines.push("esc to cancel".to_string());
    let busy_tray_pane = busy_tray_lines.join("\n");
    assert!(
        TuiSubmitStrategy::Antigravity.prompt_or_busy_queue_ready(&busy_tray_pane),
        "valid busy agy task tray must remain prompt/queue ready"
    );

    // 2. End-to-end daemon checks: coarse InputHealth::Healthy + NotReady/Unknown prompt readiness.
    struct PromptReadinessInput {
        readiness: std::sync::Mutex<PromptReadiness>,
    }

    #[async_trait]
    impl HarnessInput for PromptReadinessInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_input_health(&self) -> InputHealth {
            InputHealth::Healthy
        }
        fn check_prompt_readiness(&self) -> PromptReadiness {
            self.readiness.lock().unwrap().clone()
        }
    }

    let tmp_dir = tempfile::Builder::new()
        .prefix("t1864r3")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = tmp_dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.heartbeat_ttl_ms = 60_000;
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let sid = SessionId("s_t1864_prompt_truth".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_t1864_prompt_truth".into(),
            project: PROJECT.into(),
            name: Some("agy-dialog".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            "a_t1864_prompt_truth",
            Some("agy-dialog"),
            PROJECT,
            HarnessId::new("agy").unwrap(),
            None,
            "ck_t1864_prompt",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();

    let input = Arc::new(PromptReadinessInput {
        readiness: std::sync::Mutex::new(PromptReadiness::NotReady(
            "blocking_dialog:a native dialog is open".into(),
        )),
    });
    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.transport().bind(sid.clone(), input.clone());

    // (a) Blocking dialog: InputHealth is Healthy, but doctor & ensure_alive_agent MUST refuse ready.
    let doc_dialog = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("agy-dialog".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(!doc_dialog.agents[0].prompt_ready);
    assert_eq!(
        doc_dialog.agents[0].prompt_readiness,
        "not_ready:blocking_dialog:a native dialog is open"
    );
    assert!(doc_dialog.agents[0]
        .discrepancies
        .iter()
        .any(|d| d.starts_with("prompt_not_ready:blocking_dialog")));
    let resume_dialog = state.ensure_alive_agent("a_t1864_prompt_truth").await;
    assert!(
        resume_dialog.is_err(),
        "ensure_alive_agent must not report AlreadyLive ready when a blocking dialog is open"
    );

    // (b) Unknown readiness: reported honestly WITHOUT detaching/cycling the healthy owner.
    *input.readiness.lock().unwrap() =
        PromptReadiness::Unknown("terminal_screen_unavailable".into());
    let doc_unknown = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("agy-dialog".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(!doc_unknown.agents[0].prompt_ready);
    assert_eq!(
        doc_unknown.agents[0].prompt_readiness,
        "unknown:terminal_screen_unavailable"
    );
    assert!(doc_unknown.agents[0]
        .discrepancies
        .iter()
        .any(|d| d == "prompt_readiness_unknown:terminal_screen_unavailable"));
    let resume_unknown = state
        .ensure_alive_agent("a_t1864_prompt_truth")
        .await
        .expect_err("unknown prompt readiness must not claim wake ready");
    assert_eq!(
        resume_unknown.code,
        nexus_contracts::codes::PRECONDITION_FAILED
    );
    assert!(
        sup.transport().is_bound(&sid),
        "unknown prompt readiness must NOT destructively cycle or detach a healthy owner"
    );

    // (c) Positive prompt/queue ready: doctor reports prompt_ready=true and ensure_alive_agent succeeds.
    *input.readiness.lock().unwrap() = PromptReadiness::Ready;
    let doc_ready = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("agy-dialog".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(doc_ready.agents[0].prompt_ready);
    assert_eq!(doc_ready.agents[0].prompt_readiness, "ready");
    assert_eq!(
        state
            .ensure_alive_agent("a_t1864_prompt_truth")
            .await
            .unwrap(),
        sid
    );

    // (d) Bound PTY without OS PIDs returns Ok(false) from try_stamp_bound_process_ledger.
    assert_eq!(
        sup.try_stamp_bound_process_ledger(&sid).await.unwrap(),
        false
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn reconcile_routes_dead_unbound_pty_through_fenced_recovery_and_respects_stop() {
    use nexus_store::repos::DaemonState;

    let tmp_dir = tempfile::Builder::new()
        .prefix("t1864rec")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp_dir.path().join("nh");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let nexus_home_str = nexus_home.to_string_lossy().to_string();
    let _env = nexus::cli::ambient::TestEnvGuard::new(&[
        ("NEXUS_HOME", Some(nexus_home_str.as_str())),
        (nexus_pty::systemd_scope::NO_SYSTEMD_SCOPE_ENV, Some("1")),
    ]);

    let daemon_store =
        nexus_store::DaemonStore::open(tmp_dir.path().join("id.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let mut config = Config::default();
    config.heartbeat_ttl_ms = 60_000;
    config.revive_on_startup = false;
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    // Case 1: Dead unbound PTY with Running intent and stale manifest -> fenced recovery + native absence attested.
    let sid = SessionId("s_t1864_dead_mux".into());
    let aid = "a_t1864_dead_mux";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: PROJECT.into(),
            name: Some("dead-mux".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            aid,
            Some("dead-mux"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_t1864_dead_mux",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    DaemonState::new(&store)
        .enroll_runtime_recovery_intent(&sid.0, aid, nexus_common::now())
        .await
        .unwrap();
    let stale_manifest = nexus_mux::MuxManifest {
        session_id: sid.0.clone(),
        pid: 999_999,
        child_pid: Some(999_998),
        scope_unit: None,
        socket_path: nexus_mux::mux_socket_path(&nexus_home, &sid.0),
        token: "stale-tok".into(),
        protocol_version: nexus_mux::PROTOCOL_VERSION,
        cols: 80,
        rows: 24,
        created_at_ms: 1,
        host_exe: None,
        host_version: None,
    };
    nexus_mux::write_manifest(&nexus_home, &stale_manifest).unwrap();

    state.reconcile_activity_liveness_once().await;

    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    let sess = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert!(!rt.active, "dead unbound PTY must move runtime to stopped");
    assert_eq!(sess.presence.as_deref(), Some("offline"));
    assert!(
        nexus_mux::read_manifest(&nexus_home, &sid.0)
            .unwrap()
            .is_none(),
        "stale mux manifest must be cleaned up"
    );
    let intent = DaemonState::new(&store)
        .runtime_recovery_intent(&sid.0)
        .await
        .unwrap()
        .expect("running recovery intent preserved");
    assert!(
        intent.native_absence.is_some(),
        "dead unbound PTY must route through fenced report_unhealthy_session recovery and attest native absence"
    );

    // Case 2: Operator-stopped live mux session must NOT be re-adopted by periodic reconcile.
    let sid_stop = SessionId("s_t1864_stop_mux".into());
    let aid_stop = "a_t1864_stop_mux";
    let sock_stop = nexus_mux::mux_socket_path(&nexus_home, &sid_stop.0);
    let mut cfg = nexus_mux::MuxHostConfig::new(
        &sid_stop.0,
        &nexus_home,
        sock_stop,
        uuid::Uuid::new_v4().to_string(),
        "/bin/sh",
    );
    cfg.args = vec!["-c".into(), "sleep 30".into()];
    cfg.cwd = Some(std::path::PathBuf::from("/tmp"));
    cfg.cols = 80;
    cfg.rows = 24;
    let harness = nexus_pty::MuxHarness::spawn_in_process(cfg)
        .await
        .expect("spawn in-process mux session");
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid_stop.into(),
            project: PROJECT.into(),
            name: Some("stopped-mux".into()),
            default_harness: Some("other".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid_stop,
            aid_stop,
            Some("stopped-mux"),
            PROJECT,
            HarnessId::new("other").unwrap(),
            None,
            "ck_t1864_stop_mux",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    DaemonState::new(&store)
        .record_startup_revive_operator_stop(&sid_stop.0, Some(aid_stop), nexus_common::now())
        .await
        .unwrap();

    state.reconcile_activity_liveness_once().await;

    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    assert!(
        !sup.transport().is_bound(&sid_stop),
        "periodic reconcile must NEVER re-adopt an operator-stopped mux session"
    );

    let _ = harness.kill();
    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn real_routing_codex_pid_only_acp_same_mode_resume_and_worker_agent_unrecognized_tail() {
    use nexus::daemon::routing::route_request;
    use nexus_agent::{Adapter, AdapterRegistry, MockAdapter};
    use nexus_contracts::{Caller, Locality, PromptReadiness, Tier};
    use serde_json::json;

    let tmp_dir = tempfile::Builder::new()
        .prefix("t1864r3")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = tmp_dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.heartbeat_ttl_ms = 60_000;

    let mut registry = AdapterRegistry::new();
    registry.register(
        &HarnessId::new("claude").unwrap(),
        Arc::new(|_| Arc::new(MockAdapter::new()) as Arc<dyn Adapter>),
    );
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let operator = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: PROJECT.into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    // (1) Codex PID-only runtime (live process PID, no bound JSON-RPC channel):
    //     must report Unknown (never Ready) through real RoutingTurnExec and agents_doctor.
    let sid_codex = SessionId("s_t1864_codex_pid_only".into());
    let aid_codex = "a_t1864_codex_pid_only";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid_codex.into(),
            project: PROJECT.into(),
            name: Some("codex-pid-only".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid_codex,
            aid_codex,
            Some("codex-pid-only"),
            PROJECT,
            HarnessId::new("codex").unwrap(),
            None,
            "ck_t1864_codex_pid_only",
            Some("/tmp".into()),
            "codex-appserver",
            None,
        )
        .await
        .unwrap();
    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.codex_transport()
        .mark_live_with_pid(sid_codex.clone(), std::process::id());

    assert_eq!(
        state.agent.check_prompt_readiness(&sid_codex),
        PromptReadiness::Unknown("app_server_pid_only_unbound".into()),
        "PID-only Codex must report Unknown through real RoutingTurnExec"
    );
    let codex_doc = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("codex-pid-only".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(!codex_doc.healthy);
    assert!(!codex_doc.agents[0].prompt_ready);
    assert_eq!(
        codex_doc.agents[0].prompt_readiness,
        "unknown:app_server_pid_only_unbound"
    );
    assert!(codex_doc.agents[0]
        .discrepancies
        .iter()
        .any(|d| d == "prompt_readiness_unknown:app_server_pid_only_unbound"));

    // (2) Healthy headless ACP through real RoutingTurnExec + real nexus_agent::Agent:
    //     must report Ready in doctor and PASS same-mode headless resume (switched=false).
    let launched = state
        .launch_agent(
            nexus_contracts::SpawnRequest {
                kind: HarnessId::new("claude").unwrap(),
                name: Some("acp-healthy".into()),
                identity_policy: None,
                cwd: Some("/tmp".into()),
                project: Some(PROJECT.into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
                auto_reply: None,
                launch_config: None,
                model: None,
                effort: None,
            },
            PROJECT,
            Some(&operator),
        )
        .await
        .expect("launch healthy headless ACP agent");
    let sid_acp = launched.session_id;
    // Stamp a live native resume key so same-mode switch validation passes cleanly.
    state
        .identity
        .set_resume_key(&sid_acp, "claude-native-conv-t1864")
        .await
        .unwrap();

    assert_eq!(
        state.agent.check_prompt_readiness(&sid_acp),
        PromptReadiness::Ready,
        "healthy live headless ACP must report Ready through real RoutingTurnExec"
    );
    let acp_doc = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("acp-healthy".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(acp_doc.agents[0].prompt_ready);
    assert_eq!(acp_doc.agents[0].prompt_readiness, "ready");
    assert_eq!(acp_doc.agents[0].acp_live, Some(true));

    let same_mode_resp = route_request(
        &state,
        Some(operator.clone()),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 101,
            "method": "switchMode",
            "params": {
                "sessionId": sid_acp.0,
                "headless": true
            }
        }))
        .unwrap(),
    )
    .await;
    assert!(
        same_mode_resp.error.is_none(),
        "healthy headless ACP same-mode resume must pass, got error: {:?}",
        same_mode_resp.error
    );
    assert_eq!(
        same_mode_resp
            .result
            .as_ref()
            .and_then(|v| v.get("switched"))
            .and_then(|v| v.as_bool()),
        Some(false)
    );

    // (3) Rover .63 19:40:23 readiness case: active agy with os_pid=NULL, busy presence,
    //     unrecognized_composer_tail (no prompt anchor or busy tray), and 5 deferrals.
    assert!(
        !nexus_pty::TuiSubmitStrategy::Antigravity
            .prompt_or_busy_queue_ready("rendered output without composer prompt or busy tray\n"),
        "unrecognized agy composer tail must fail positive prompt/busy-queue readiness"
    );
    struct UnrecognizedTailInput;
    #[async_trait]
    impl HarnessInput for UnrecognizedTailInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_input_health(&self) -> InputHealth {
            InputHealth::Healthy
        }
        fn check_prompt_readiness(&self) -> PromptReadiness {
            PromptReadiness::NotReady("unrecognized_composer_tail".into())
        }
    }
    let sid_worker_agent = SessionId("s_reg_rover_tail".into());
    let aid_worker_agent = "a_reg_rover_tail";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid_worker_agent.into(),
            project: PROJECT.into(),
            name: Some("rover-tail".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid_worker_agent,
            aid_worker_agent,
            Some("rover-tail"),
            PROJECT,
            HarnessId::new("agy").unwrap(),
            None,
            "ck_reg_rover_tail",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    state
        .identity
        .set_resume_key(&sid_worker_agent, "11111111-2222-4333-8444-555555555555")
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid_worker_agent, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid_worker_agent.0, Presence::Busy)
        .await
        .unwrap();
    nexus_store::repos::Inbox::new(&store)
        .enqueue(
            &nexus_contracts::MessageId("m_stalled_composer_tail".into()),
            &sid_worker_agent,
        )
        .await
        .unwrap();
    DeveloperEvents::new(&store)
        .append_agent_lifecycle_with_data(
            "rover-tail",
            &sid_worker_agent,
            "delivery_stalled",
            Some("stalled"),
            Some("{\"message_id\":\"m_stalled_composer_tail\",\"consecutive_deferrals\":5,\"reason\":\"unrecognized_composer_tail\"}"),
            nexus_common::now(),
        )
        .await
        .unwrap();
    sup.transport()
        .bind(sid_worker_agent.clone(), Arc::new(UnrecognizedTailInput));

    let worker_agent_doc = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("rover-tail".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(!worker_agent_doc.healthy);
    assert!(worker_agent_doc.agents[0].registry_os_pid.is_none());
    assert!(!worker_agent_doc.agents[0].prompt_ready);
    assert_eq!(
        worker_agent_doc.agents[0].prompt_readiness,
        "not_ready:unrecognized_composer_tail"
    );
    assert!(worker_agent_doc.agents[0].delivery_stalled);
    assert!(worker_agent_doc.agents[0]
        .discrepancies
        .iter()
        .any(|d| d == "active_with_null_os_pid"));
    assert!(worker_agent_doc.agents[0]
        .discrepancies
        .iter()
        .any(|d| d == "prompt_not_ready:unrecognized_composer_tail"));

    let worker_agent_same_mode = route_request(
        &state,
        Some(operator),
        serde_json::from_value(json!({
            "jsonrpc": "2.0",
            "id": 102,
            "method": "switchMode",
            "params": {
                "sessionId": sid_worker_agent.0,
                "headless": false
            }
        }))
        .unwrap(),
    )
    .await;
    assert_eq!(
        worker_agent_same_mode.error.as_ref().map(|e| e.code),
        Some(nexus_contracts::codes::PRECONDITION_FAILED),
        "busy agy with unrecognized_composer_tail must refuse silent no-op on same-mode resume"
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn agy_quota_screen_reports_quota_exhausted_never_busy_in_doctor_and_clears() {
    use nexus::daemon::pty_supervisor::SetupScreenKind;
    use nexus_pty::{ScreenModelBackend, TerminalAttachment, TerminalBackend, TerminalWriter};

    struct NoopWriter;
    impl TerminalWriter for NoopWriter {
        fn write_bytes(&self, _data: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }
    struct MockTerminal {
        tx: tokio::sync::broadcast::Sender<Vec<u8>>,
    }
    impl TerminalBackend for MockTerminal {
        fn attach(&self) -> TerminalAttachment {
            TerminalAttachment {
                reader: self.tx.subscribe(),
                writer: Arc::new(NoopWriter),
            }
        }
        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((100, 24))
        }
    }

    let tmp_dir = tempfile::Builder::new()
        .prefix("t1864qt")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = tmp_dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.heartbeat_ttl_ms = 60_000;
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let mut ws_rx = state.ws.subscribe();

    let sid = SessionId("s_reg_rover_quota_tui".into());
    let aid = "a_reg_rover_quota_tui";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: PROJECT.into(),
            name: Some("rover-quota".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            aid,
            Some("rover-quota"),
            PROJECT,
            HarnessId::new("agy").unwrap(),
            None,
            "ck_reg_rover_quota_tui",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::Busy)
        .await
        .unwrap();

    let (tx, _rx) = tokio::sync::broadcast::channel(16);
    let screen = ScreenModelBackend::wrap(Arc::new(MockTerminal { tx: tx.clone() }));
    let quota_frame = concat!(
        "\x1b[2J\x1b[H",
        "──────────────────────────────────────────\r\n",
        "You have reached your model quota limit.\r\n",
        "Your quota will reset in 3h 45m.\r\n",
        "> 1. Switch model\r\n",
        "  2. Wait for quota reset\r\n",
        "──────────────────────────────────────────\r\n",
        "Enter to select · Esc to cancel\r\n",
    );
    tx.send(quota_frame.as_bytes().to_vec()).unwrap();
    for _ in 0..40 {
        if screen.contents().contains("quota limit") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        screen.contents().contains("quota limit"),
        "expected quota prompt on screen, got: {:?}",
        screen.contents()
    );

    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.attach_headed_screen_for_test(
        sid.clone(),
        screen.clone(),
        SetupScreenKind::Tui(nexus_pty::TuiSubmitStrategy::Antigravity),
    );
    sup.transport().bind(
        sid.clone(),
        Arc::new(ToggleableInput {
            alive: AtomicBool::new(true),
            unresponsive: AtomicBool::new(false),
        }),
    );

    // 1. Poll headed screens: busy -> quota_exhausted (NEVER busy).
    state.poll_setup_screens_once().await;

    let srow = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    let rt = AgentRuntimes::new(&store)
        .find_by_runtime_id(&sid.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(srow.presence.as_deref(), Some("quota_exhausted"));
    assert_eq!(rt.presence.as_deref(), Some("quota_exhausted"));

    // 2. Activity liveness must NEVER flip quota_exhausted back to busy.
    state
        .activity_liveness
        .record_proxy_request_seen(&sid.0, nexus_common::now());
    state.reconcile_activity_liveness_once().await;
    let srow_after_reconcile = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        srow_after_reconcile.presence.as_deref(),
        Some("quota_exhausted"),
        "activity liveness must never overwrite quota_exhausted with busy"
    );

    // 3. Doctor surfaces quota_exhausted + reset time.
    let doc = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("rover-quota".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(!doc.healthy);
    assert_eq!(doc.agents.len(), 1);
    let entry = &doc.agents[0];
    assert_eq!(entry.registry_presence, "quota_exhausted");
    assert!(entry.quota_exhausted);
    assert_eq!(entry.quota_reset_at.as_deref(), Some("in 3h 45m"));
    assert!(!entry.prompt_ready);
    assert_eq!(
        entry.prompt_readiness,
        "not_ready:quota_exhausted:resets=in 3h 45m"
    );
    assert!(entry
        .discrepancies
        .iter()
        .any(|d| d == "quota_exhausted:resets=in 3h 45m"));

    // 4. Verify WS broadcast carries quota_exhausted + resetAt for Lens.
    let mut saw_status_quota = false;
    let mut saw_update_quota = false;
    while let Ok(ev) = ws_rx.try_recv() {
        let Some(params) = ev.params else {
            continue;
        };
        if ev.method == "agent.status"
            && params.get("sessionId").and_then(|v| v.as_str()) == Some(sid.0.as_str())
            && params.get("presence").and_then(|v| v.as_str()) == Some("quota_exhausted")
        {
            saw_status_quota = true;
        } else if ev.method == "agent.update"
            && params.get("sessionId").and_then(|v| v.as_str()) == Some(sid.0.as_str())
            && params.pointer("/data/kind").and_then(|v| v.as_str()) == Some("quota_exhausted")
        {
            assert_eq!(
                params.pointer("/data/resetAt").and_then(|v| v.as_str()),
                Some("in 3h 45m")
            );
            saw_update_quota = true;
        }
    }
    assert!(
        saw_status_quota,
        "must emit WsEvent::AgentStatus(QuotaExhausted)"
    );
    assert!(
        saw_update_quota,
        "must emit WsEvent::AgentUpdate(quota_exhausted) with resetAt"
    );

    // 5. Clear the quota screen back to a ready prompt -> recovers to online.
    let ready_frame = concat!(
        "\x1b[2J\x1b[H",
        "──────────────────────────────────────────\r\n",
        "> \r\n",
        "──────────────────────────────────────────\r\n",
        "? for shortcuts\r\n",
    );
    tx.send(ready_frame.as_bytes().to_vec()).unwrap();
    for _ in 0..40 {
        if screen.contents().contains("? for shortcuts") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    state.poll_setup_screens_once().await;
    let recovered = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.presence.as_deref(), Some("online"));

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn google_proxy_errors_attribute_quota_exhausted_with_account_and_model_never_busy() {
    use nexus::daemon::proxy_control::events::{ingest_proxy_event, ProxyDeliveryEvent};
    use nexus_contracts::model_report::{
        ModelEvidenceCapability, ModelEvidenceSlot, ModelObservation, ModelObservationSource,
        ModelReportBackend, RuntimeModelReport,
    };
    use nexus_contracts::{Caller, Locality, Tier};

    let tmp_dir = tempfile::Builder::new()
        .prefix("t1864gp")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = tmp_dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.heartbeat_ttl_ms = 60_000;
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let sid = SessionId("s_reg_rover_google_proxy".into());
    let aid = "a_reg_rover_google_proxy";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: PROJECT.into(),
            name: Some("rover-google".into()),
            default_harness: Some("agy".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            aid,
            Some("rover-google"),
            PROJECT,
            HarnessId::new("agy").unwrap(),
            None,
            "ck_reg_rover_google_proxy",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    let now_ms = nexus_common::now();
    store
        .identity_conn()
        .execute(
            "INSERT INTO account_bindings \
             (agent_id, harness, account_id, provider_id, profile_mode, env_overrides_json, \
              env_unset_json, expected_handle, proxy_url, status, attachments_version, \
              updated_at_iso, signed_by, signature, updated_at) \
             VALUES (?1, ?2, ?3, 'test.accounts', 'host_default', '{}', '[]', NULL, NULL, 'active', 1, \
                     '2026-12-19T00:00:00Z', 'op', 'sig', ?4)",
            libsql::params![aid, "antigravity", "acc_01ROOKGOOGLE", now_ms],
        )
        .await
        .unwrap();

    let report = RuntimeModelReport {
        backend: ModelReportBackend::new("agy-native").unwrap(),
        observer_active: true,
        report_revision: 1,
        configured: ModelEvidenceSlot::Unknown {
            capability: ModelEvidenceCapability::Unsupported,
            reason: None,
        },
        turn_selected: ModelEvidenceSlot::Unknown {
            capability: ModelEvidenceCapability::Unsupported,
            reason: None,
        },
        response_reported: ModelEvidenceSlot::Observed {
            capability: ModelEvidenceCapability::Supported,
            observation: ModelObservation {
                model_id: "gemini-2.5-pro".into(),
                provider_id: Some("google".into()),
                source: ModelObservationSource::new("google.cloudcode").unwrap(),
                observed_at: now_ms,
                native_session_id: None,
                native_turn_id: None,
                native_message_id: None,
                native_reported_at: Some(now_ms),
            },
        },
        telemetry: None,
    };
    assert!(
        AgentRuntimes::new(&store)
            .claim_model_observer(&sid.0, aid, None, "obs_rover_test", &report)
            .await
            .unwrap(),
        "claim_model_observer must persist initial model report"
    );

    let op = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "nexus-proxy".into(),
        project: PROJECT.into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: None,
    };

    // Case 1: Google 429 rate_limit without wire account_ref/model -> daemon attributes both from store.
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::Busy)
        .await
        .unwrap();
    let err_ts = now_ms + 1_000;
    ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            session_id: Some(sid.0.clone()),
            agent_id: Some(aid.into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            status: Some(429),
            error_kind: Some("rate_limit".into()),
            retry_after_ms: Some(180_000),
            ts: Some(err_ts),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Pinned nexus-proxy emits passive `quota_observed` headers immediately after `proxy_error`
    // for the SAME 429 response; passive headers MUST NOT clear `quota_exhausted`.
    ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "quota_observed".into(),
            session_id: Some(sid.0.clone()),
            agent_id: Some(aid.into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            account_ref: Some("acc_01ROOKGOOGLE".into()),
            retry_after_sec: Some(180.0),
            windows: Some(vec![serde_json::json!({
                "window": "5h",
                "usedPercent": 100.0,
                "resetsAt": err_ts + 180_000
            })]),
            ts: Some(err_ts + 5),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let srow = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        srow.presence.as_deref(),
        Some("quota_exhausted"),
        "passive quota_observed headers on the same 429 must never clear quota_exhausted"
    );
    let doc = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("rover-google".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert!(doc.agents[0].quota_exhausted);
    assert_eq!(
        doc.agents[0].quota_account_ref.as_deref(),
        Some("acc_01ROOKGOOGLE")
    );
    assert_eq!(doc.agents[0].quota_model.as_deref(), Some("gemini-2.5-pro"));
    assert_eq!(doc.agents[0].quota_reset_at.as_deref(), Some("in 3m"));

    // Stale, missing-timestamp, missing-status, or non-2xx usage_observed MUST NOT clear `quota_exhausted`.
    for (stale_ts, stale_status) in [
        (Some(err_ts - 10), Some(200)),
        (Some(err_ts), Some(200)),
        (Some(err_ts + 100), Some(429)),
        (Some(err_ts + 100), None),
        (None, Some(200)),
        (None, None),
    ] {
        ingest_proxy_event(
            &state,
            &op,
            ProxyDeliveryEvent {
                kind: "usage_observed".into(),
                session_id: Some(sid.0.clone()),
                agent_id: Some(aid.into()),
                harness: Some("agy".into()),
                provider: Some("google".into()),
                model: Some("gemini-2.5-pro".into()),
                status: stale_status,
                input_tokens: Some(10),
                output_tokens: Some(5),
                ts: stale_ts,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let still_quota = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            still_quota.presence.as_deref(),
            Some("quota_exhausted"),
            "stale/missing-evidence/non-2xx usage_observed (ts={stale_ts:?}, status={stale_status:?}) must not clear quota_exhausted"
        );
    }

    // Strictly newer successful 2xx usage_observed clears quota_exhausted -> online.
    ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            session_id: Some(sid.0.clone()),
            agent_id: Some(aid.into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            model: Some("gemini-2.5-pro".into()),
            status: Some(200),
            input_tokens: Some(120),
            output_tokens: Some(40),
            ts: Some(err_ts + 200),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let srow_cleared = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(srow_cleared.presence.as_deref(), Some("online"));

    // Case 2: Google 503 overload with RESOURCE_EXHAUSTED + reset time in reason.
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();
    ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            session_id: Some(sid.0.clone()),
            agent_id: Some(aid.into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            status: Some(503),
            error_kind: Some("overload".into()),
            reason: Some(
                "RESOURCE_EXHAUSTED: model capacity exhausted; your quota will reset in 2h 15m"
                    .into(),
            ),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let doc2 = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("rover-google".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert_eq!(doc2.agents[0].registry_presence, "quota_exhausted");
    assert!(doc2.agents[0].quota_exhausted);
    assert_eq!(doc2.agents[0].quota_reset_at.as_deref(), Some("in 2h 15m"));
    assert_eq!(
        doc2.agents[0].quota_account_ref.as_deref(),
        Some("acc_01ROOKGOOGLE")
    );
    assert_eq!(
        doc2.agents[0].quota_model.as_deref(),
        Some("gemini-2.5-pro")
    );

    // Case 3: Google 403 provider_error with explicit quota message, account_ref, and model.
    ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "proxy_error".into(),
            session_id: Some(sid.0.clone()),
            agent_id: Some(aid.into()),
            harness: Some("agy".into()),
            provider: Some("google".into()),
            account_ref: Some("acc_01EXPLICIT".into()),
            model: Some("gemini-2.5-flash".into()),
            status: Some(403),
            error_kind: Some("provider_error".into()),
            reason: Some("Quota exceeded for quota metric; resets at 11:00 PM".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let doc3 = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("rover-google".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    assert_eq!(doc3.agents[0].registry_presence, "quota_exhausted");
    assert_eq!(
        doc3.agents[0].quota_account_ref.as_deref(),
        Some("acc_01EXPLICIT")
    );
    assert_eq!(
        doc3.agents[0].quota_model.as_deref(),
        Some("gemini-2.5-flash")
    );
    assert_eq!(
        doc3.agents[0].quota_reset_at.as_deref(),
        Some("at 11:00 PM")
    );

    state.teardown_owned_transports_for_shutdown().await;
}

#[tokio::test]
async fn headed_claude_active_turn_and_streaming_no_prompt_anchor_never_false_wedge() {
    use nexus::daemon::pty_supervisor::SetupScreenKind;
    use nexus_pty::{ScreenModelBackend, TerminalAttachment, TerminalBackend, TerminalWriter};

    struct NoopWriter;
    impl TerminalWriter for NoopWriter {
        fn write_bytes(&self, _data: &[u8]) -> Result<(), String> {
            Ok(())
        }
    }
    struct MockTerminal {
        tx: tokio::sync::broadcast::Sender<Vec<u8>>,
    }
    impl TerminalBackend for MockTerminal {
        fn attach(&self) -> TerminalAttachment {
            TerminalAttachment {
                reader: self.tx.subscribe(),
                writer: Arc::new(NoopWriter),
            }
        }
        fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
            Ok(())
        }
        fn current_size(&self) -> Option<(u16, u16)> {
            Some((100, 24))
        }
    }
    struct ClaudeReadinessInput {
        screen: Arc<ScreenModelBackend>,
    }
    #[async_trait::async_trait]
    impl HarnessInput for ClaudeReadinessInput {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            Ok(())
        }
        async fn compact(&self) -> Result<(), String> {
            Ok(())
        }
        fn is_alive(&self) -> bool {
            true
        }
        fn check_input_health(&self) -> nexus_pty::InputHealth {
            nexus_pty::InputHealth::Healthy
        }
        fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
            let full = self.screen.contents();
            if let Some(dialog) = nexus_pty::TuiSubmitStrategy::Claude.blocking_dialog(&full) {
                return nexus_pty::PromptReadiness::NotReady(format!("blocking_dialog:{dialog}"));
            }
            if nexus_pty::TuiSubmitStrategy::Claude.prompt_or_busy_queue_ready(&full) {
                return nexus_pty::PromptReadiness::Ready;
            }
            nexus_pty::PromptReadiness::NotReady("no_prompt_anchor".into())
        }
    }

    let tmp_dir = tempfile::Builder::new()
        .prefix("claude_doc")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = tmp_dir.path().join("nexus.db");
    let daemon = nexus_store::DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split daemon store");
    let store = Arc::new(daemon.compatibility_store());
    let mut config = Config::default();
    config.db_path = db_path.to_string_lossy().into_owned();
    config.heartbeat_ttl_ms = 60_000;
    let state = AppState::wire_pty(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();
    state.plugin_manager.mark_boot_migrations_settled();

    let sid = SessionId("s_headed_claude_doctor".into());
    let aid = "a_headed_claude_doctor";
    Agents::new(&store)
        .create(NewAgent {
            agent_id: aid.into(),
            project: PROJECT.into(),
            name: Some("triage-sim".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    state
        .register_and_wake(
            &sid,
            aid,
            Some("triage-sim"),
            PROJECT,
            HarnessId::new("claude").unwrap(),
            None,
            "ck_headed_claude_doctor",
            Some("/tmp".into()),
            "pty",
            None,
        )
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET os_pid = ?1 WHERE runtime_id = ?2",
            (std::process::id() as i64, sid.0.as_str()),
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::Busy)
        .await
        .unwrap();

    let (tx, _rx) = tokio::sync::broadcast::channel(16);
    let screen = ScreenModelBackend::wrap(Arc::new(MockTerminal { tx: tx.clone() }));
    let sup = state.pty_supervisor().expect("wire_pty mounts supervisor");
    sup.attach_headed_screen_for_test(
        sid.clone(),
        screen.clone(),
        SetupScreenKind::Tui(nexus_pty::TuiSubmitStrategy::Claude),
    );
    sup.transport().bind(
        sid.clone(),
        Arc::new(ClaudeReadinessInput {
            screen: screen.clone(),
        }),
    );

    // 1. Headed Claude actively working with `esc to interrupt` in footer (even when native
    //    hook forwarder has not observed NativeOpen, e.g. adopted runtime): doctor MUST see
    //    active_turn = true and ZERO busy_without_active_turn discrepancy.
    let busy_footer_frame = concat!(
        "\x1b[2J\x1b[H",
        "Thinking through the review...\r\n",
        "──────────────────────────────────────────\r\n",
        "❯ \r\n",
        "──────────────────────────────────────────\r\n",
        "  ⏵⏵ bypass permissions on · esc to interrupt\r\n",
    );
    tx.send(busy_footer_frame.as_bytes().to_vec()).unwrap();
    for _ in 0..40 {
        if screen.contents().contains("esc to interrupt") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let doc1 = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("triage-sim".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    let e1 = &doc1.agents[0];
    assert!(
        e1.active_turn,
        "Claude footer `esc to interrupt` must count as active_turn: {e1:?}"
    );
    assert!(
        !e1.discrepancies
            .iter()
            .any(|d| d == "busy_without_active_turn"),
        "headed Claude mid-turn must never report busy_without_active_turn: {:?}",
        e1.discrepancies
    );

    // 2. Headed Claude mid-turn streaming/compacting where the composer momentarily scrolls
    //    off-screen (`no_prompt_anchor`, zero blocking dialog) + live proxy request: doctor
    //    MUST NOT report `prompt_not_ready:no_prompt_anchor` or `busy_without_active_turn`.
    state
        .activity_liveness
        .record_proxy_request_seen(&sid.0, nexus_common::now());
    Sessions::new(&store)
        .set_presence(&sid, Presence::Busy)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .set_presence(&sid.0, Presence::Busy)
        .await
        .unwrap();
    let streaming_no_anchor = concat!(
        "\x1b[2J\x1b[H",
        "Streaming long diff output line 1\r\n",
        "Streaming long diff output line 2\r\n",
        "Compacting conversation...\r\n",
    );
    tx.send(streaming_no_anchor.as_bytes().to_vec()).unwrap();
    for _ in 0..40 {
        if screen.contents().contains("Compacting conversation") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let doc2 = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("triage-sim".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    let e2 = &doc2.agents[0];
    assert_eq!(e2.prompt_readiness, "busy_active_turn", "e2={e2:?}");
    assert!(
        !e2.discrepancies
            .iter()
            .any(|d| d == "prompt_not_ready:no_prompt_anchor" || d == "busy_without_active_turn"),
        "busy headed Claude without composer anchor must not false-wedge: {:?}",
        e2.discrepancies
    );

    // 3. Genuine blocking permission dialog on headed Claude MUST still be flagged as
    //    `prompt_not_ready:blocking_dialog:...`.
    let dialog_frame = concat!(
        "\x1b[2J\x1b[H",
        "Do you want to proceed?\r\n",
        "❯ 1. Yes\r\n",
        "  2. No\r\n",
    );
    tx.send(dialog_frame.as_bytes().to_vec()).unwrap();
    for _ in 0..40 {
        if screen.contents().contains("Do you want to proceed?") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let doc3 = state
        .agents_doctor(AgentsDoctorRequest {
            name: Some("triage-sim".into()),
            include_stopped: false,
        })
        .await
        .unwrap();
    let e3 = &doc3.agents[0];
    assert!(
        e3.discrepancies
            .iter()
            .any(|d| d.starts_with("prompt_not_ready:blocking_dialog:")),
        "genuine Claude blocking dialog must still be reported: {:?}",
        e3.discrepancies
    );

    state.teardown_owned_transports_for_shutdown().await;
}
