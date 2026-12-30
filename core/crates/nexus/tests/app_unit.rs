//! Integration coverage formerly embedded in daemon/app.rs.
//!
//! Keep this target behavior-oriented: app.rs contains production wiring only, while these tests
//! exercise the same launch, revive, removal, and source-lifecycle contracts through exported seams.

use nexus::daemon::app::{
    harness_from_token, headed_runtime_from_agent_token, launch_route, pending_respawn_delay_ms,
    revive_route, teardown_route, AppState, LaunchRoute, ReviveRoute, TeardownRoute,
};
use nexus_common::{now, Config};
use nexus_contracts::{Caller, Kind, Message, SessionId, SpawnRequest, Tier};
use nexus_harness_core::{native_harness_program, HeadedRuntimeKind, NativeProcessPlatform};
use nexus_store::repos::{Inbox, Messages, NativeThreadBindings, NewSession, Sessions};
use nexus_store::types::SessionRow;
use nexus_store::Store;
use std::path::PathBuf;
use std::sync::Arc;

#[cfg(unix)]
use nexus::daemon::pty_supervisor::{PtyBackend, PtySupervisor};
#[cfg(unix)]
#[path = "support/shared_codex_stop_fixture.rs"]
mod shared_codex_stop_fixture;

/// Run removal controls outside the operator's identity, endpoints, homes and service bus.
/// Returns true only in the checked private child, before any AppState is wired.
fn removal_test_isolated(test_name: &str) -> bool {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    const MARKER: &str = "NEXUS_R4_APP_TEST";
    const ROOT: &str = "NEXUS_R4_APP_ROOT";
    const DIRS: &[(&str, &str)] = &[
        ("HOME", "home"),
        ("NEXUS_HOME", "nexus"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_RUNTIME_DIR", "runtime"),
        ("TMPDIR", "tmp"),
        ("CODEX_HOME", "codex"),
        ("CLAUDE_CONFIG_DIR", "claude"),
        ("GEMINI_CLI_HOME", "agy"),
    ];
    if let Some(marker) = std::env::var_os(MARKER) {
        assert_eq!(marker, test_name, "wrong private removal child marker");
        let root = PathBuf::from(std::env::var_os(ROOT).expect("missing private removal root"));
        assert!(root.is_absolute() && root.is_dir());
        for (key, relative) in DIRS {
            assert_eq!(
                std::env::var_os(key),
                Some(root.join(relative).into_os_string())
            );
            assert!(root.join(relative).is_dir());
        }
        assert_eq!(std::env::var("PATH").unwrap(), "/usr/bin:/bin");
        assert_eq!(std::env::var("NEXUS_NO_SYSTEMD_SCOPE").unwrap(), "1");
        assert_eq!(std::env::var("NEXUS_NO_AUTOSTART").unwrap(), "1");
        for (key, _) in std::env::vars_os() {
            assert!(
                DIRS.iter().any(|(allowed, _)| key == *allowed)
                    || [
                        MARKER,
                        ROOT,
                        "PATH",
                        "NEXUS_NO_SYSTEMD_SCOPE",
                        "NEXUS_NO_AUTOSTART"
                    ]
                    .iter()
                    .any(|allowed| key == *allowed),
                "unexpected environment key in private removal child: {:?}",
                key
            );
        }
        return true;
    }

    let root = tempfile::Builder::new()
        .prefix("nx-r4-app-")
        .tempdir()
        .unwrap();
    for (_, relative) in DIRS {
        let path = root.path().join(relative);
        std::fs::create_dir_all(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
    let stdout = root.path().join("stdout.log");
    let stderr = root.path().join("stderr.log");
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
        .env_clear()
        .current_dir(root.path())
        .env("PATH", "/usr/bin:/bin")
        .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
        .env("NEXUS_NO_AUTOSTART", "1")
        .env(MARKER, test_name)
        .env(ROOT, root.path())
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap());
    for (key, relative) in DIRS {
        command.env(key, root.path().join(relative));
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command.spawn().expect("spawn isolated removal control");
    let deadline = Instant::now() + Duration::from_secs(45);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            #[cfg(unix)]
            unsafe {
                // The still-owned child leads a fresh group created above, never an ambient PID.
                libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL);
            }
            let _ = child.kill();
            let _ = child.wait();
            panic!("private removal control exceeded 45s: {test_name}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let stdout = std::fs::read_to_string(stdout).unwrap();
    let stderr = std::fs::read_to_string(stderr).unwrap();
    assert!(
        status.success() && stdout.contains("1 passed; 0 failed;"),
        "private removal control {test_name} failed:\n{}\n{}",
        stdout,
        stderr
    );
    false
}

const PENDING_RESPAWN_BASE_BACKOFF_MS: i64 = 30_000;
const PENDING_RESPAWN_MAX_BACKOFF_MS: i64 = 5 * 60_000;
const PENDING_RESPAWN_TOMBSTONE_FAILURES: u32 = 3;

fn passive_pty_program() -> &'static str {
    #[cfg(windows)]
    {
        "cmd.exe"
    }
    #[cfg(not(windows))]
    {
        "cat"
    }
}

fn kind_token(kind: Kind) -> &'static str {
    kind.as_str()
}

fn tier_token(tier: Tier) -> &'static str {
    tier.token()
}

/// Build a minimal in-memory store suitable for wiring tests (no live I/O).
async fn mem_store() -> Arc<Store> {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    store
}

fn owner_row(name: &str, project: &str, transport: &str) -> SessionRow {
    SessionRow {
        session_id: SessionId(format!("s_{name}")),
        name: Some(name.to_string()),
        agent: Some("claude".to_string()),
        kind: "agent".to_string(),
        role: None,
        tier: "agent".to_string(),
        harness_session_id: Some("claude-native-1".to_string()),
        client_key: Some(format!("ck_{name}")),
        cwd: Some("/tmp/claude".to_string()),
        project: project.to_string(),
        current_work: None,
        presence: Some("online".to_string()),
        paused: false,
        paused_by: None,
        callback_url: None,
        last_heartbeat: None,
        created_at: 0,
        transport: Some(transport.to_string()),
        metadata_json: None,
        agent_id: None,
    }
}

#[tokio::test]
async fn launch_identity_without_name_stages_stable_id_only() {
    let store = mem_store().await;
    let state = AppState::wire(store, &Config::default());
    let session = SessionId("s_stage_launch".into());
    let req = SpawnRequest {
        kind: hid("codex"),
        name: None,
        identity_policy: None,
        cwd: None,
        project: None,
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
    };

    let identity = state
        .resolve_launch_identity_for_session(&req, "default", &session)
        .await
        .unwrap();

    assert_eq!(identity.agent_id, "a_s_stage_launch");
    assert_eq!(identity.name, None);
    assert_eq!(identity.project, "default");
}

#[tokio::test]
async fn claude_daemon_revive_tail_uses_stored_native_resume_id() {
    let store = mem_store().await;
    let state = AppState::wire_pty(store.clone(), &Config::default());
    let row = owner_row("clara", "default", "pty");
    let repo = nexus_harness_claude::storage::ClaudeRuntimeStateRepo::new(&store);
    repo.upsert_launch(nexus_harness_claude::storage::ClaudeRuntimeLaunch {
        runtime_id: row.session_id.clone(),
        bridge_dir: PathBuf::from("/tmp/claude-bridge-clara"),
        claude_session_id: None,
        launch_cwd: PathBuf::from("/tmp/claude"),
        transcript_path: None,
        bridge_pid: None,
        hook_pids_json: None,
    })
    .await
    .unwrap();
    repo.set_claude_session_id(&row.session_id, "claude-native-clara")
        .await
        .unwrap();

    let tail = state
        .headed_revive_tail_for_row(&row, &hid("claude"))
        .await
        .unwrap();

    assert_eq!(tail, ["--resume", "claude-native-clara"]);
}

#[tokio::test]
async fn claude_daemon_revive_tail_rejects_missing_native_resume_id() {
    let store = mem_store().await;
    let state = AppState::wire_pty(store, &Config::default());
    let mut row = owner_row("clara", "default", "pty");
    row.harness_session_id = None;

    let err = state
        .headed_revive_tail_for_row(&row, &hid("claude"))
        .await
        .unwrap_err();

    assert_eq!(err.code, nexus_contracts::codes::INVALID_PARAMS);
    assert!(
        err.message.contains("--resume"),
        "error should explain exact Claude resume requirement: {}",
        err.message
    );
}

#[tokio::test]
async fn codex_resume_finish_ignores_lifecycle_telemetry_failure() {
    let store = mem_store().await;
    let session = SessionId("s_osprey".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("osprey".into()),
            agent: Some("codex".into()),
            kind: kind_token(Kind::Agent).into(),
            role: None,
            tier: tier_token(Tier::Agent).into(),
            harness_session_id: Some("codex-thread-1".into()),
            client_key: Some("ck_osprey".into()),
            cwd: Some("/tmp/osprey".into()),
            project: "default".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET presence = 'offline' WHERE session_id = ?1",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO messages (
                message_id, from_name, kind, to_name, body, provenance, project, created_at
             ) VALUES (
                'm_codex_resume_pending', 'operator', 'dm', 'osprey', 'resume me',
                '{\"from\":\"operator\",\"kind\":\"agent\",\"thread\":null,\"topic\":null,\"stamp\":null}',
                'default', 1
             )",
            (),
        )
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO in_flight (
                in_flight_id, message_id, recipient_session, state
             ) VALUES (
                'if_codex_resume_pending', 'm_codex_resume_pending', ?1, 'pending'
             )",
            libsql::params![session.0.clone()],
        )
        .await
        .unwrap();
    store
        .conn
        .execute("DROP TABLE developer_events", ())
        .await
        .unwrap();
    let state = AppState::wire(store.clone(), &Config::default());

    let returned = state
        .finish_codex_appserver_resume("osprey", &session, "default", false)
        .await
        .unwrap();

    assert_eq!(returned, session);
    let row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .expect("codex session remains addressable");
    assert_eq!(row.presence.as_deref(), Some("online"));
    assert!(row.last_heartbeat.is_some());

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
    loop {
        let state: String = store
            .conn
            .query(
                "SELECT state FROM in_flight WHERE in_flight_id = 'if_codex_resume_pending'",
                (),
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        if state != "pending" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Codex resume must materialize online before ringing pending mail"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn pending_respawn_backoff_caps_and_tombstones_after_threshold() {
    assert_eq!(pending_respawn_delay_ms(1), PENDING_RESPAWN_BASE_BACKOFF_MS);
    assert_eq!(
        pending_respawn_delay_ms(3),
        PENDING_RESPAWN_BASE_BACKOFF_MS * 4
    );
    assert_eq!(pending_respawn_delay_ms(99), PENDING_RESPAWN_MAX_BACKOFF_MS);

    let store = mem_store().await;
    let state = AppState::wire(store, &Config::default());
    let session = SessionId("s_backoff".into());
    let first = state.record_pending_respawn_failure(&session, 1_000);
    assert_eq!(first.failures, 1);
    assert!(state.pending_respawn_backoff_for(&session, 1_001).is_some());
    assert!(state
        .pending_respawn_backoff_for(&session, first.next_retry_at)
        .is_none());

    let second = state.record_pending_respawn_failure(&session, first.next_retry_at);
    let third = state.record_pending_respawn_failure(&session, second.next_retry_at);
    assert_eq!(third.failures, PENDING_RESPAWN_TOMBSTONE_FAILURES);

    state.clear_pending_respawn_backoff(&session);
    assert!(state
        .pending_respawn_backoff_for(&session, third.next_retry_at - 1)
        .is_none());
}

#[tokio::test]
async fn first_failed_bootstrap_revive_keeps_delivery_pending() {
    let store = mem_store().await;
    let state = AppState::wire_with_registry(
        store.clone(),
        &Config::default(),
        nexus_agent::AdapterRegistry::new(),
    );
    let session = SessionId("s_bootstrap_pull_consumer".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("bootstrap-pull-consumer".into()),
            agent: Some("codex".into()),
            kind: kind_token(Kind::Agent).into(),
            role: None,
            tier: tier_token(Tier::Agent).into(),
            harness_session_id: None,
            client_key: Some("ck_bootstrap_pull_consumer".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    let message = Message {
        id: nexus_contracts::ids::MessageId("m_bootstrap_pull_consumer".into()),
        project: nexus_contracts::ids::ProjectId("default".into()),
        from: "operator".into(),
        scope: nexus_contracts::enums::Scope::Dm,
        thread: None,
        topic: None,
        body: "arrived while listener was bootstrapping".into(),
        summary: None,
        provenance: nexus_contracts::message::Provenance {
            from: "operator".into(),
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: now(),
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store).insert(&message).await.unwrap();
    Inbox::new(&store)
        .enqueue(&message.id, &session)
        .await
        .unwrap();

    state.wake_dm_agent(
        Some("bootstrap-pull-consumer".into()),
        None,
        "default".into(),
        message.id.clone(),
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if state.pending_respawn_backoff_for(&session, now()).is_some() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the first failed revive must enter backoff instead of terminalizing the row"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let mut rows = store
        .conn
        .query(
            "SELECT state, error_code, attempt_count FROM in_flight WHERE message_id = ?1",
            libsql::params![message.id.0],
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().expect("delivery row");
    assert_eq!(row.get::<String>(0).unwrap(), "pending");
    assert_eq!(row.get::<Option<String>>(1).unwrap(), None);
    assert_eq!(row.get::<i64>(2).unwrap(), 0);
}

#[tokio::test]
async fn third_failed_bootstrap_revive_moves_delivery_to_dlq() {
    let store = mem_store().await;
    let state = AppState::wire_with_registry(
        store.clone(),
        &Config::default(),
        nexus_agent::AdapterRegistry::new(),
    );
    let session = SessionId("s_exhausted_pull_consumer".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("exhausted-pull-consumer".into()),
            agent: Some("codex".into()),
            kind: kind_token(Kind::Agent).into(),
            role: None,
            tier: tier_token(Tier::Agent).into(),
            harness_session_id: None,
            client_key: Some("ck_exhausted_pull_consumer".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    let message = Message {
        id: nexus_contracts::ids::MessageId("m_exhausted_pull_consumer".into()),
        project: nexus_contracts::ids::ProjectId("default".into()),
        from: "operator".into(),
        scope: nexus_contracts::enums::Scope::Dm,
        thread: None,
        topic: None,
        body: "cannot remain pending forever".into(),
        summary: None,
        provenance: nexus_contracts::message::Provenance {
            from: "operator".into(),
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: now(),
        auto_reply: false,
        relay: None,
    };
    Messages::new(&store).insert(&message).await.unwrap();
    Inbox::new(&store)
        .enqueue(&message.id, &session)
        .await
        .unwrap();
    state.record_pending_respawn_failure(&session, 0);
    state.record_pending_respawn_failure(&session, 0);

    state.wake_dm_agent(
        Some("exhausted-pull-consumer".into()),
        None,
        "default".into(),
        message.id.clone(),
    );

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let mut rows = store
            .conn
            .query(
                "SELECT state, error_code, attempt_count FROM in_flight WHERE message_id = ?1",
                libsql::params![message.id.0.clone()],
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().expect("delivery row");
        let delivery_state = row.get::<String>(0).unwrap();
        if delivery_state == "error" {
            assert_eq!(
                row.get::<Option<String>>(1).unwrap().as_deref(),
                Some(nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE)
            );
            assert_eq!(row.get::<i64>(2).unwrap(), 0);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the third failed revive must terminalize the delivery; state={delivery_state}; backoff={:?}",
            state.pending_respawn_backoff_for(&session, now())
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn respawn_pending_agents_preserves_dead_recipient_failure_in_dlq() {
    let store = mem_store().await;
    let state = AppState::wire(store.clone(), &Config::default());
    let message = Message {
        id: nexus_contracts::ids::MessageId("m_orphan_respawn".into()),
        project: nexus_contracts::ids::ProjectId("default".into()),
        from: "operator".into(),
        scope: nexus_contracts::enums::Scope::Dm,
        thread: None,
        topic: None,
        body: "cannot deliver".into(),
        summary: None,
        provenance: nexus_contracts::message::Provenance {
            from: "operator".into(),
            kind: Kind::Human,
            locality: Default::default(),
            access: None,
            via: None,
            node: None,
            thread: None,
            topic: None,
            stamp: None,
        },
        created_at: now(),
        auto_reply: false,
        relay: None,
    };
    nexus_store::repos::Messages::new(&store)
        .insert(&message)
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, \
             recipient_agent_id, state) VALUES \
             ('if_orphan_respawn', 'm_orphan_respawn', 's_missing_respawn', NULL, 'pending')",
            (),
        )
        .await
        .unwrap();

    state.respawn_pending_agents().await;

    let mut rows = store
        .conn
        .query(
            "SELECT state, error_code FROM in_flight \
             WHERE in_flight_id = 'if_orphan_respawn'",
            (),
        )
        .await
        .unwrap();
    let row = rows
        .next()
        .await
        .unwrap()
        .expect("dead-letter row retained");
    assert_eq!(row.get::<String>(0).unwrap(), "error");
    assert_eq!(row.get::<String>(1).unwrap(), "target_dead");
}

/// After `wire_pty`, both the PTY supervisor (headed path) AND the ACP `Agent` (headless path)
/// must be mounted so the daemon can serve both launch modes in the same process.
///
/// - `pty_supervisor().is_some()` — the supervisor is present for headed/tmux launches
/// - `agent_concrete.is_some()`  — the ACP `Agent` is present for headless ACP launches
///
/// Before this task, `wire_pty` delegated to `wire_with_turn_exec`, which hard-wired
/// `agent_concrete = None`, making headless launches impossible even though the `RoutingTurnExec`
/// was ready to dispatch them.
#[tokio::test]
async fn wire_pty_mounts_both_pty_supervisor_and_acp_agent() {
    let store = mem_store().await;
    let config = Config::default();
    let state = AppState::wire_pty(store, &config);

    assert!(
        state.pty_supervisor().is_some(),
        "wire_pty must install a PtySupervisor for headed (PTY/tmux) launches"
    );
    assert!(
        state.has_acp_agent(),
        "wire_pty must install the ACP Agent (agent_concrete) for headless launches"
    );
}

/// Regression guard: `wire_with_registry` and `wire_with_turn_exec` callers are unchanged.
///
/// - `wire_with_registry` must still have `agent_concrete = Some` (its own ACP agent) and no PTY
///   supervisor (`pty = None`).
/// - `wire_with_turn_exec` must still have `agent_concrete = None` and no PTY supervisor.
///
/// These assert that `wire_pty` preserves the behaviour
/// of the other two wiring paths.
#[tokio::test]
async fn wire_with_registry_and_wire_with_turn_exec_unchanged_by_task5() {
    use nexus_contracts::AgentTurnExecutionPort;

    // wire_with_registry: ACP agent present, no PTY supervisor
    let store_a = mem_store().await;
    let state_a = AppState::wire_with_registry(
        store_a,
        &Config::default(),
        nexus_agent::AdapterRegistry::with_builtins(),
    );
    assert!(
        state_a.has_acp_agent(),
        "wire_with_registry must still set agent_concrete"
    );
    assert!(
        state_a.pty_supervisor().is_none(),
        "wire_with_registry must not install a PTY supervisor"
    );

    // wire_with_turn_exec: no ACP agent, no PTY supervisor
    struct NoopTurnExec;
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for NoopTurnExec {
        async fn inject_turn(
            &self,
            _r: &nexus_contracts::ids::SessionId,
            _b: &nexus_contracts::NexusBatch,
        ) -> nexus_contracts::ports::PortResult<()> {
            Ok(())
        }
        async fn launch(
            &self,
            _r: nexus_contracts::SpawnRequest,
        ) -> nexus_contracts::ports::PortResult<nexus_contracts::SpawnResponse> {
            unimplemented!()
        }
        async fn remove(
            &self,
            _r: nexus_contracts::RemoveRequest,
        ) -> nexus_contracts::ports::PortResult<nexus_contracts::RemoveResponse> {
            unimplemented!()
        }
        async fn prompt(
            &self,
            _r: &nexus_contracts::ids::SessionId,
            _t: String,
        ) -> nexus_contracts::ports::PortResult<()> {
            Ok(())
        }
    }
    let store_b = mem_store().await;
    let state_b =
        AppState::wire_with_turn_exec(store_b, &Config::default(), Arc::new(NoopTurnExec));
    assert!(
        !state_b.has_acp_agent(),
        "wire_with_turn_exec must still leave agent_concrete = None"
    );
    assert!(
        state_b.pty_supervisor().is_none(),
        "wire_with_turn_exec must not install a PTY supervisor"
    );
}

#[tokio::test]
async fn codex_thread_discovery_callback_waits_for_session_registration() {
    use nexus_contracts::AgentTurnExecutionPort;
    use nexus_store::repos::{NewSession, Sessions};

    struct CallbackNoopTurnExec;
    #[async_trait::async_trait]
    impl AgentTurnExecutionPort for CallbackNoopTurnExec {
        async fn inject_turn(
            &self,
            _r: &nexus_contracts::ids::SessionId,
            _b: &nexus_contracts::NexusBatch,
        ) -> nexus_contracts::ports::PortResult<()> {
            Ok(())
        }
        async fn launch(
            &self,
            _r: nexus_contracts::SpawnRequest,
        ) -> nexus_contracts::ports::PortResult<nexus_contracts::SpawnResponse> {
            unimplemented!()
        }
        async fn remove(
            &self,
            _r: nexus_contracts::RemoveRequest,
        ) -> nexus_contracts::ports::PortResult<nexus_contracts::RemoveResponse> {
            unimplemented!()
        }
        async fn prompt(
            &self,
            _r: &nexus_contracts::ids::SessionId,
            _t: String,
        ) -> nexus_contracts::ports::PortResult<()> {
            Ok(())
        }
    }

    let store = mem_store().await;
    let state = AppState::wire_with_turn_exec(
        store.clone(),
        &Config::default(),
        Arc::new(CallbackNoopTurnExec),
    );
    let callback = state.codex_thread_persistence_callback();
    let session = SessionId("s_codex_discovery_race".into());
    let thread_id = "codex-thread-race".to_string();

    tokio::spawn(callback(session.clone(), thread_id.clone()));
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("osprey".into()),
            agent: Some("codex".into()),
            kind: kind_token(Kind::Agent).into(),
            role: None,
            tier: tier_token(Tier::Agent).into(),
            harness_session_id: None,
            client_key: Some("ck_osprey".into()),
            cwd: Some("/tmp/osprey".into()),
            project: "default".into(),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&session, "a_osprey")
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    let binding = loop {
        if let Some(binding) = NativeThreadBindings::new(&store)
            .find("codex", &thread_id)
            .await
            .unwrap()
        {
            break binding;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "callback did not claim durable Codex thread binding after registration"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };

    let row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .expect("session row should exist");
    assert_eq!(row.harness_session_id.as_deref(), Some(thread_id.as_str()));
    assert_eq!(binding.agent_id, "a_osprey");
    assert_eq!(binding.last_runtime_id.as_deref(), Some(session.0.as_str()));
}

// ── revive_route truth table ─────────────────────────────────────────────────────────────────

#[cfg(unix)]
#[tokio::test]
async fn actual_codex_callback_cannot_rewind_replacement_resume_authority() {
    use nexus_contracts::{EventSink, WsEvent};
    use nexus_harness_codex::{BridgeLaunchOptions, CodexBridge, SupervisorOpts, ThreadDiscovered};
    use nexus_store::repos::{Agents, IdentitySessions, NewAgent, NewIdentitySession};
    struct Sink;
    #[async_trait::async_trait]
    impl EventSink for Sink {
        async fn emit(&self, _: WsEvent) {}
    }
    let root = std::env::temp_dir().join(format!(
        "codex-actual-callback-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = root.join("session");
    let home = root.join("home");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(home.join("sessions")).unwrap();
    for thread in ["callback-old", "callback-new"] {
        std::fs::write(
            home.join("sessions")
                .join(format!("rollout-{thread}.jsonl")),
            format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{thread}\"}}}}\n"),
        )
        .unwrap();
    }
    let daemon = nexus_store::DaemonStore::open(root.join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());
    let session = SessionId("s_callback_replacement".into());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_callback".into(),
            project: "default".into(),
            name: Some("callback".into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_callback".into(),
            project: "default".into(),
            harness: "codex".into(),
            mode: "headed".into(),
            backend: Some("pty".into()),
            cwd: None,
            native_resume_key: None,
            client_key: Some("callback-client".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: session.clone(),
            name: Some("callback".into()),
            agent: Some("codex".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("callback-client".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&session, "a_callback")
        .await
        .unwrap();
    let state = AppState::wire_with_registry(
        store.clone(),
        &Config::default(),
        nexus_agent::AdapterRegistry::new(),
    );
    let actual = state.codex_thread_persistence_callback();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let new_written = Arc::new(tokio::sync::Notify::new());
    let callback: ThreadDiscovered = Arc::new({
        let entered = entered.clone();
        let release = release.clone();
        let new_written = new_written.clone();
        move |session, thread| {
            let future = actual(session, thread.clone());
            let entered = entered.clone();
            let release = release.clone();
            let new_written = new_written.clone();
            Box::pin(async move {
                if thread == "callback-old" {
                    entered.notify_one();
                    release.notified().await;
                }
                future.await;
                if thread == "callback-new" {
                    new_written.notify_one();
                }
            })
        }
    });
    let bridge = CodexBridge::new();
    let opts = SupervisorOpts {
        codex_exe: env!("CARGO_BIN_EXE_nexus_fake_codex_app_server").into(),
        session_dir: dir,
        codex_home: Some(home),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![],
    };
    bridge
        .launch_with_options(
            session.clone(),
            opts.clone(),
            Arc::new(Sink),
            BridgeLaunchOptions {
                known_thread_id: Some("callback-old".into()),
                runtime_store: Some(store.clone()),
                on_thread_discovered: Some(callback.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    entered.notified().await;
    let ready = Arc::new(tokio::sync::Notify::new());
    let mut new = tokio::spawn({
        let bridge = bridge.clone();
        let store = store.clone();
        let session = session.clone();
        let ready = ready.clone();
        async move {
            ready.notify_one();
            bridge
                .launch_with_options(
                    session,
                    opts,
                    Arc::new(Sink),
                    BridgeLaunchOptions {
                        known_thread_id: Some("callback-new".into()),
                        runtime_store: Some(store),
                        on_thread_discovered: Some(callback),
                        ..Default::default()
                    },
                )
                .await
        }
    });
    ready.notified().await;
    let early = tokio::time::timeout(std::time::Duration::from_millis(100), &mut new).await;
    let overtook = early.is_ok();
    release.notify_one();
    if let Ok(result) = early {
        result.unwrap().unwrap();
    } else {
        new.await.unwrap().unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(3), new_written.notified())
        .await
        .unwrap();
    let row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    let capsule = IdentitySessions::new(&store)
        .find(&session.0)
        .await
        .unwrap()
        .unwrap();
    let native = NativeThreadBindings::new(&store)
        .find("codex", "callback-new")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        bridge.transport().bound_thread_id(&session).as_deref(),
        Some("callback-new")
    );
    bridge.kill(&session);
    let _ = std::fs::remove_dir_all(root);
    assert!(
        !overtook,
        "replacement published before the actual old callback completed"
    );
    assert_eq!(row.harness_session_id.as_deref(), Some("callback-new"));
    assert_eq!(capsule.native_resume_key.as_deref(), Some("callback-new"));
    assert_eq!(native.agent_id, "a_callback");
    assert_eq!(native.last_runtime_id.as_deref(), Some(session.0.as_str()));
}

// Pure/hermetic — no I/O.

#[test]
fn revive_route_acp_transport() {
    assert_eq!(revive_route(Some("acp")), ReviveRoute::Acp);
}

#[test]
fn revive_route_pty_transport() {
    assert_eq!(revive_route(Some("pty")), ReviveRoute::Pty);
}

#[test]
fn revive_route_none_transport_is_acp() {
    // A NULL row (self-registered agent or legacy) has no daemon-owned tmux harness to respawn,
    // so revive goes over ACP — the daemon can always synthesize a fresh ACP session. Defaulting
    // to Pty here stranded a registered agent's boot-pending DM (the regression this guards).
    assert_eq!(revive_route(None), ReviveRoute::Acp);
}

#[test]
fn revive_route_unknown_transport_is_acp() {
    // Only the explicit "pty" token has a tmux harness; any unknown future token revives over ACP.
    assert_eq!(revive_route(Some("weird")), ReviveRoute::Acp);
}

#[test]
fn revive_route_codex_appserver_uses_codex_appserver_backend() {
    // Headed codex sessions own a Codex app-server + remote TUI, not ACP or PTY scraping.
    assert_eq!(
        revive_route(Some("codex-appserver")),
        ReviveRoute::CodexAppServer
    );
}

#[test]
fn revive_route_opencode_plugin_uses_plugin_backend() {
    // Headed OpenCode native-plugin sessions own a daemon-local loopback bridge. After a daemon
    // restart, reviving them as ACP (or adopting tmux as the input) leaves pending delivery
    // disconnected from the plugin completion callback.
    assert_eq!(
        revive_route(Some("opencode-plugin")),
        ReviveRoute::OpenCodePlugin
    );
}

// ── teardown_route truth table ────────────────────────────────────────────────────────────────

#[test]
fn teardown_route_acp_transport() {
    assert_eq!(teardown_route(Some("acp")), TeardownRoute::Acp);
}

#[test]
fn teardown_route_pty_transport() {
    assert_eq!(teardown_route(Some("pty")), TeardownRoute::Pty);
}

#[test]
fn teardown_route_none_transport_is_pty() {
    assert_eq!(teardown_route(None), TeardownRoute::Pty);
}

#[test]
fn teardown_route_unknown_transport_is_pty() {
    assert_eq!(teardown_route(Some("weird")), TeardownRoute::Pty);
}

/// Regression: the revive path maps the stored `agent` label back to a Harness to re-resolve
/// the adapter — opencode/hermes must NOT fall through to the Claude default (which would
/// respawn them as claude on revive).
#[test]
fn harness_from_token_resolves_each_runtime() {
    assert_eq!(harness_from_token(Some("codex")), hid("codex"));
    assert_eq!(harness_from_token(Some("opencode")), hid("opencode"));
    assert_eq!(harness_from_token(Some("hermes")), hid("hermes"));
    assert_eq!(harness_from_token(Some("pi")), hid("pi"));
    assert_eq!(harness_from_token(Some("other")), hid("other"));
    // Unknown / legacy / NULL → Claude (historical default for pre-label rows).
    assert_eq!(harness_from_token(None), hid("claude"));
    assert_eq!(harness_from_token(Some("claude")), hid("claude"));
}

#[test]
fn headed_runtime_from_stored_agent_token_preserves_legacy_attach_behavior() {
    assert_eq!(
        headed_runtime_from_agent_token(Some("claude")),
        HeadedRuntimeKind::ClaudeNative
    );
    assert_eq!(
        headed_runtime_from_agent_token(Some("opencode")),
        HeadedRuntimeKind::OpenCodePlugin
    );
    assert_eq!(
        headed_runtime_from_agent_token(Some("hermes")),
        HeadedRuntimeKind::HermesGateway
    );
    assert_eq!(
        headed_runtime_from_agent_token(Some("codex")),
        HeadedRuntimeKind::CodexAppServer
    );
    assert_eq!(
        headed_runtime_from_agent_token(None),
        HeadedRuntimeKind::Screen
    );
    assert_eq!(
        headed_runtime_from_agent_token(Some("legacy-cat")),
        HeadedRuntimeKind::Screen
    );
}

// ── launch_route truth table ─────────────────────────────────────────────────────────────────
// These are pure/hermetic — no spawning, no I/O, no async.

/// Headed Claude with a PTY uses the provider's OS-native executable.
#[test]
fn launch_route_headed_claude_pty_present() {
    assert_eq!(
        launch_route(false, true, &hid("claude")),
        LaunchRoute::Headed(
            native_harness_program("claude", NativeProcessPlatform::current())
                .expect("Claude has a native headed executable")
        ),
    );
}

/// Headed Codex with a PTY uses the provider's OS-native executable.
#[test]
fn launch_route_headed_codex_pty_present() {
    assert_eq!(
        launch_route(false, true, &hid("codex")),
        LaunchRoute::Headed(
            native_harness_program("codex", NativeProcessPlatform::current())
                .expect("Codex has a native headed executable")
        ),
    );
}

/// Headed Pi with PTY present → error: no TUI binary.
#[test]
fn launch_route_headed_pi_no_tui_binary() {
    assert_eq!(
        launch_route(false, true, &hid("pi")),
        LaunchRoute::NoTuiBinary,
    );
}

/// Headless claude with PTY present → ACP path (the core fix: headless beats the pty branch).
#[test]
fn launch_route_headless_claude_pty_present() {
    assert_eq!(
        launch_route(true, true, &hid("claude")),
        LaunchRoute::Headless,
    );
}

/// Headed claude with NO PTY → degrade to ACP (preserves mock-port behaviour).
#[test]
fn launch_route_headed_claude_no_pty() {
    assert_eq!(
        launch_route(false, false, &hid("claude")),
        LaunchRoute::Headless,
    );
}

/// Headless claude with NO PTY → still ACP.
#[test]
fn launch_route_headless_claude_no_pty() {
    assert_eq!(
        launch_route(true, false, &hid("claude")),
        LaunchRoute::Headless,
    );
}

#[tokio::test]
async fn admin_remove_kill_targets_the_resolved_pty_session_only() {
    use nexus_store::repos::{NewSession, Sessions};
    use portable_pty::PtySize;

    let store = mem_store().await;
    let state = AppState::wire_pty(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let supervisor = state
        .pty_supervisor()
        .expect("wire_pty must install a PTY supervisor")
        .clone();
    let cwd = std::env::temp_dir().join(format!("nexus-admin-remove-kill-{}", nexus_common::now()));
    std::fs::create_dir_all(&cwd).unwrap();
    let cwd = cwd.to_string_lossy().into_owned();
    let size = PtySize {
        rows: 24,
        cols: 80,
        pixel_width: 0,
        pixel_height: 0,
    };
    let target = SessionId("s_remove_target_pty".into());
    let survivor = SessionId("s_keep_survivor_pty".into());

    for (session, name) in [(&target, "remove-target"), (&survivor, "keep-survivor")] {
        Sessions::new(&store)
            .create(NewSession {
                session_id: session.clone(),
                name: Some(name.to_string()),
                agent: Some("claude".to_string()),
                kind: kind_token(Kind::Agent).to_string(),
                role: None,
                tier: tier_token(Tier::Agent).to_string(),
                harness_session_id: None,
                client_key: Some(format!("ck_{name}")),
                cwd: Some(cwd.clone()),
                project: "default".to_string(),
                transport: Some("pty".to_string()),
            })
            .await
            .unwrap();
        supervisor
            .launch(
                session,
                passive_pty_program(),
                name,
                Some(name),
                "default",
                &format!("ck_{name}"),
                "/usr/bin/nexus",
                &cwd,
                size,
            )
            .await
            .unwrap();
    }

    let removed = state
        .remove_agent(&admin_caller(), None, "remove-target", true)
        .await
        .unwrap();

    assert_eq!(removed.status, "removed");
    assert!(
        supervisor.pty_backend_kind(&target).is_none(),
        "admin.remove --kill must terminate the resolved target session"
    );
    assert!(
        supervisor.pty_backend_kind(&survivor).is_some(),
        "admin.remove --kill must not re-resolve and kill another live session"
    );
    let target_row = Sessions::new(&store)
        .find_by_session_id(&target)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target_row.presence.as_deref(), Some("offline"));

    supervisor.kill(&survivor);
}

#[cfg(unix)]
mod shared_native_removal {
    use super::*;
    use nexus_contracts::{AgentId, RuntimeSubagentKind, RuntimeSubagentSummary};
    use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
    use nexus_store::repos::{
        AgentAccessGrants, AgentRuntimes, Agents, NewAgent, NewAgentAccessGrant, NewAgentRuntime,
        NewTranscriptArchive, TranscriptArchive,
    };
    use shared_codex_stop_fixture::SharedCodexStopFixture;
    use std::time::Duration;

    struct Fixture {
        state: AppState,
        store: Arc<Store>,
        native: SharedCodexStopFixture,
        alpha_agent: AgentId,
        beta_agent: AgentId,
    }

    impl Fixture {
        async fn new(refused: bool) -> Self {
            let store = mem_store().await;
            let state = AppState::wire_pty(store.clone(), &Config::default());
            state.hold_automatic_supervision_for_test().await.unwrap();
            let native = SharedCodexStopFixture::new(
                state.pty_supervisor().unwrap().clone(),
                env!("CARGO_BIN_EXE_nexus_fake_codex_app_server"),
                refused,
            )
            .await;
            let alpha_agent = AgentId(format!("a_{}", native.alpha.0));
            let beta_agent = AgentId(format!("a_{}", native.beta.0));
            for (sid, aid, name, native_thread) in [
                (
                    &native.alpha,
                    &alpha_agent,
                    "remove-alpha",
                    &native.alpha_thread,
                ),
                (&native.beta, &beta_agent, "keep-beta", &native.beta_thread),
            ] {
                Agents::new(&store)
                    .create(NewAgent {
                        agent_id: aid.0.clone(),
                        project: "default".into(),
                        name: Some(name.into()),
                        default_harness: Some("codex".into()),
                        role: None,
                        tier: Some("agent".into()),
                        owner: None,
                    })
                    .await
                    .unwrap();
                Sessions::new(&store)
                    .create(NewSession {
                        session_id: sid.clone(),
                        name: Some(name.into()),
                        agent: Some("codex".into()),
                        kind: "agent".into(),
                        role: None,
                        tier: "agent".into(),
                        harness_session_id: Some(native_thread.clone()),
                        client_key: Some(format!("ck_{}", sid.0)),
                        cwd: Some(native.root.path().display().to_string()),
                        project: "default".into(),
                        transport: Some("codex-appserver".into()),
                    })
                    .await
                    .unwrap();
                Sessions::new(&store)
                    .set_agent_id(sid, &aid.0)
                    .await
                    .unwrap();
                AgentRuntimes::new(&store)
                    .create(NewAgentRuntime {
                        runtime_id: sid.0.clone(),
                        agent_id: aid.0.clone(),
                        harness: "codex".into(),
                        cwd: Some(native.root.path().display().to_string()),
                        transport: Some("codex-appserver".into()),
                        presence: Some("online".into()),
                        active: true,
                    })
                    .await
                    .unwrap();
            }
            state
                .wake_registry()
                .unwrap()
                .set(&native.alpha, nexus_dispatch::AgentState::Busy);
            state
                .wake_registry()
                .unwrap()
                .set(&native.beta, nexus_dispatch::AgentState::Idle);
            state.subagents.upsert(
                &native.alpha.0,
                Some(&alpha_agent.0),
                RuntimeSubagentSummary {
                    id: "still-running-child".into(),
                    who: "native child".into(),
                    kind: RuntimeSubagentKind::CodexThread,
                    task: Some("must survive refused removal".into()),
                    started_at: 1,
                    model: None,
                    live: true,
                },
            );
            AgentAccessGrants::new(&store)
                .grant(NewAgentAccessGrant {
                    agent_id: beta_agent.0.clone(),
                    principal_project: "default".into(),
                    principal_name: "remove-alpha".into(),
                    principal_session_id: Some(native.alpha.0.clone()),
                    principal_agent_id: Some(alpha_agent.0.clone()),
                    role: "viewer".into(),
                    granted_by_name: "operator".into(),
                    granted_by_project: "default".into(),
                })
                .await
                .unwrap();

            let source = native.root.path().join("alpha-rollout.jsonl");
            let archive = native.root.path().join("alpha-archive.jsonl");
            std::fs::write(
                &source,
                b"{\"fixture\":\"private alpha native recording\"}\n",
            )
            .unwrap();
            CodexRuntimeStateRepo::new(&store)
                .upsert_launch(CodexRuntimeLaunch {
                    runtime_id: native.alpha.clone(),
                    codex_thread_id: Some(native.alpha_thread.clone()),
                    codex_home: native.root.path().join("codex-home"),
                    app_server_sock: native.root.path().join("codex-app-server/codex.sock"),
                    app_server_pid: Some(native.shared_pid),
                    mcp_sidecar_pids_json: None,
                    app_server_adopted: false,
                })
                .await
                .unwrap();
            store
                .conn
                .execute(
                    "UPDATE codex_runtime_state SET rollout_path=?2 WHERE runtime_id=?1",
                    libsql::params![native.alpha.0.clone(), source.display().to_string()],
                )
                .await
                .unwrap();
            // Pin the archive's destination inside this fixture before invoking removal. The
            // real archive writer then cannot resolve an ambient operator HOME destination.
            TranscriptArchive::new(&store)
                .create(NewTranscriptArchive {
                    runtime_id: native.alpha.0.clone(),
                    agent_id: Some(alpha_agent.0.clone()),
                    agent_name: "remove-alpha".into(),
                    project: "default".into(),
                    harness: "codex".into(),
                    source_kind: "file".into(),
                    source_path: source.display().to_string(),
                    archive_path: archive.display().to_string(),
                })
                .await
                .unwrap();
            Self {
                state,
                store,
                native,
                alpha_agent,
                beta_agent,
            }
        }

        async fn assert_facts_retained(&self) {
            assert!(Agents::new(&self.store)
                .find_by_id(&self.alpha_agent.0)
                .await
                .unwrap()
                .is_some());
            let row = Sessions::new(&self.store)
                .find_by_session_id(&self.native.alpha)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.presence.as_deref(), Some("online"));
            assert_eq!(
                row.harness_session_id.as_deref(),
                Some(self.native.alpha_thread.as_str())
            );
            assert!(
                AgentRuntimes::new(&self.store)
                    .find_by_runtime_id(&self.native.alpha.0)
                    .await
                    .unwrap()
                    .unwrap()
                    .active
            );
            assert_eq!(
                self.state.wake_registry().unwrap().get(&self.native.alpha),
                nexus_dispatch::AgentState::Busy
            );
            assert_eq!(
                self.state
                    .subagents
                    .snapshot_for_runtime(&self.native.alpha.0, &[])
                    .len(),
                1
            );
            assert_eq!(
                AgentAccessGrants::new(&self.store)
                    .list_for_agent(&self.beta_agent.0)
                    .await
                    .unwrap()
                    .len(),
                1
            );
            let archive = TranscriptArchive::new(&self.store)
                .find_by_runtime_id(&self.native.alpha.0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(archive.bytes_archived, 0);
            assert_eq!(archive.last_event, None);
            assert!(!self.native.root.path().join("alpha-archive.jsonl").exists());
        }

        async fn close(&self) {
            self.native.close().await;
            self.state.teardown_owned_transports_for_shutdown().await;
        }
    }

    #[tokio::test]
    async fn refused_shared_native_stop_prevents_remove_and_delete_side_effects() {
        if !removal_test_isolated("shared_native_removal::refused_shared_native_stop_prevents_remove_and_delete_side_effects") { return; }
        for delete in [false, true] {
            let f = Fixture::new(true).await;
            f.native.start_alpha().await;
            let mut events = f.state.ws.subscribe();
            let outcome = tokio::time::timeout(Duration::from_secs(8), async {
                if delete {
                    f.state
                        .delete_agent(&admin_caller(), Some(&f.alpha_agent), "remove-alpha")
                        .await
                } else {
                    f.state
                        .remove_agent(&admin_caller(), Some(&f.alpha_agent), "remove-alpha", true)
                        .await
                }
            })
            .await
            .expect("operator removal must settle a native refusal");
            assert_eq!(outcome.unwrap_err().code, nexus_contracts::codes::CONFLICT);
            f.native.assert_exact_alpha_interrupt();
            f.native.assert_alpha_retained();
            f.assert_facts_retained().await;
            while let Ok(event) = events.try_recv() {
                assert_ne!(event.method, "agent.removed");
                if event.method == "agent.status" {
                    assert_ne!(event.params.as_ref().unwrap()["presence"], "offline");
                }
            }
            f.close().await;
        }
    }

    #[tokio::test]
    async fn successful_shared_native_stop_delays_remove_effects_until_exact_native_terminal() {
        if !removal_test_isolated("shared_native_removal::successful_shared_native_stop_delays_remove_effects_until_exact_native_terminal") { return; }
        let f = Fixture::new(false).await;
        f.native.start_alpha().await;
        let mut events = f.state.ws.subscribe();
        let caller = admin_caller();
        let mut removal =
            Box::pin(
                f.state
                    .remove_agent(&caller, Some(&f.alpha_agent), "remove-alpha", true),
            );
        tokio::select! {
            outcome = &mut removal => panic!("removal settled before native terminal: {outcome:?}"),
            _ = f.native.wait_interrupt_ack() => {}
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut removal)
                .await
                .is_err()
        );
        f.native.assert_alpha_retained();
        f.assert_facts_retained().await;
        f.native.release_interrupt();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), removal)
                .await
                .unwrap()
                .unwrap()
                .status,
            "removed"
        );
        f.native.assert_alpha_removed();
        let row = Sessions::new(&f.store)
            .find_by_session_id(&f.native.alpha)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.presence.as_deref(), Some("offline"));
        assert_eq!(
            f.state.wake_registry().unwrap().get(&f.native.alpha),
            nexus_dispatch::AgentState::Offline
        );
        assert!(f
            .state
            .subagents
            .snapshot_for_runtime(&f.native.alpha.0, &[])
            .is_empty());
        assert!(AgentAccessGrants::new(&f.store)
            .list_for_agent(&f.beta_agent.0)
            .await
            .unwrap()
            .is_empty());
        let archive = TranscriptArchive::new(&f.store)
            .find_by_runtime_id(&f.native.alpha.0)
            .await
            .unwrap()
            .unwrap();
        assert!(archive.bytes_archived > 0);
        assert_eq!(archive.last_event.as_deref(), Some("stop"));
        let mut removed = false;
        while let Ok(event) = events.try_recv() {
            removed |= event.method == "agent.removed";
        }
        assert!(removed);
        // Stop/removal retains the conversation row, but its managed backend is now gone.
        // Delete must purge that retained stopped identity without requiring a second kill.
        assert_eq!(
            f.state
                .delete_agent(&caller, Some(&f.alpha_agent), "remove-alpha")
                .await
                .unwrap()
                .status,
            "deleted"
        );
        assert!(Sessions::new(&f.store)
            .find_by_session_id(&f.native.alpha)
            .await
            .unwrap()
            .is_none());
        f.native.assert_alpha_removed();
        f.close().await;
    }
}

#[tokio::test]
async fn untracked_native_teardown_allows_repeated_kill_and_delete() {
    if !removal_test_isolated("untracked_native_teardown_allows_repeated_kill_and_delete") {
        return;
    }
    for with_supervisor in [false, true] {
        let store = mem_store().await;
        let state = if with_supervisor {
            AppState::wire_pty(store.clone(), &Config::default())
        } else {
            AppState::wire_with_registry(
                store.clone(),
                &Config::default(),
                nexus_agent::AdapterRegistry::with_builtins(),
            )
        };
        state.hold_automatic_supervision_for_test().await.unwrap();
        for transport in ["codex-appserver", "pty", "acp"] {
            let name = format!("unbound-{transport}");
            let sid = SessionId(format!("s_{name}"));
            Sessions::new(&store)
                .create(NewSession {
                    session_id: sid.clone(),
                    name: Some(name.clone()),
                    agent: Some("codex".into()),
                    kind: "agent".into(),
                    role: None,
                    tier: "agent".into(),
                    harness_session_id: None,
                    client_key: None,
                    cwd: None,
                    project: "default".into(),
                    transport: Some(transport.into()),
                })
                .await
                .unwrap();
            state.subagents.upsert(
                &sid.0,
                None,
                nexus_contracts::RuntimeSubagentSummary {
                    id: "stale-child".into(),
                    who: "stale child".into(),
                    kind: nexus_contracts::RuntimeSubagentKind::CodexThread,
                    task: None,
                    started_at: 1,
                    model: None,
                    live: true,
                },
            );
            for kill in [true, true, false] {
                assert_eq!(
                    state
                        .remove_agent(&admin_caller(), None, &name, kill)
                        .await
                        .unwrap()
                        .status,
                    "removed"
                );
                assert_eq!(
                    Sessions::new(&store)
                        .find_by_session_id(&sid)
                        .await
                        .unwrap()
                        .unwrap()
                        .presence
                        .as_deref(),
                    Some("offline")
                );
                assert!(state.subagents.snapshot_for_runtime(&sid.0, &[]).is_empty());
            }
            assert_eq!(
                state
                    .delete_agent(&admin_caller(), None, &name)
                    .await
                    .unwrap()
                    .status,
                "deleted"
            );
            assert!(Sessions::new(&store)
                .find_by_session_id(&sid)
                .await
                .unwrap()
                .is_none());
            assert_eq!(
                state
                    .delete_agent(&admin_caller(), None, &name)
                    .await
                    .unwrap()
                    .status,
                "not_found"
            );
            assert_eq!(
                state
                    .remove_agent(&admin_caller(), None, &name, true)
                    .await
                    .unwrap()
                    .status,
                "not_found"
            );
        }
        state.teardown_owned_transports_for_shutdown().await;
    }
}

// ── Source lifecycle tests ────────────────────────────────────────────────────────────────────

fn admin_caller() -> Caller {
    Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("s_test_admin".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn agent_caller() -> Caller {
    Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("s_test_agent".into()),
        name: "bot".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

async fn source_state() -> AppState {
    let store = mem_store().await;
    AppState::wire_with_registry(
        store,
        &Config::default(),
        nexus_agent::AdapterRegistry::with_builtins(),
    )
}

#[tokio::test]
async fn register_source_returns_token_and_stored_row_matches() {
    let state = source_state().await;
    let caller = admin_caller();
    let resp = state
        .register_source(
            &caller,
            nexus_contracts::SourceRegisterRequest {
                name: "gh-ci".into(),
                topic: Some("ci.events".into()),
            },
        )
        .await
        .unwrap();

    // Response carries the plaintext token.
    assert!(
        resp.token.starts_with("src_"),
        "token must have src_ prefix"
    );
    assert_eq!(resp.source.name, "gh-ci");
    assert_eq!(resp.source.topic, "ci.events");
    assert!(resp.source.enabled);
    assert_eq!(resp.source.last_fired_at, None);

    // Stored token equals the returned plaintext.
    let row = nexus_store::repos::Sources::new(&state.store)
        .find("gh-ci")
        .await
        .unwrap()
        .expect("row must exist");
    assert_eq!(
        row.token, resp.token,
        "stored token must equal returned plaintext"
    );
}

#[tokio::test]
async fn register_source_topic_defaults_to_name() {
    let state = source_state().await;
    let resp = state
        .register_source(
            &admin_caller(),
            nexus_contracts::SourceRegisterRequest {
                name: "cron".into(),
                topic: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        resp.source.topic, "cron",
        "default topic must equal the name"
    );
}

#[tokio::test]
async fn show_and_list_reflect_registered_source_without_token() {
    let state = source_state().await;
    let caller = admin_caller();
    state
        .register_source(
            &caller,
            nexus_contracts::SourceRegisterRequest {
                name: "src-a".into(),
                topic: Some("t".into()),
            },
        )
        .await
        .unwrap();

    // show returns the source (no token field).
    let shown = state.show_source("src-a").await.unwrap();
    assert_eq!(shown.name, "src-a");

    // list contains it.
    let list = state.list_sources().await.unwrap();
    assert_eq!(list.sources.len(), 1);
    assert_eq!(list.sources[0].name, "src-a");
}

#[tokio::test]
async fn enable_disable_flips_enabled_field() {
    let state = source_state().await;
    state
        .register_source(
            &admin_caller(),
            nexus_contracts::SourceRegisterRequest {
                name: "toggle".into(),
                topic: None,
            },
        )
        .await
        .unwrap();

    let disabled = state.set_source_enabled("toggle", false).await.unwrap();
    assert!(!disabled.enabled, "should be disabled");

    let enabled = state.set_source_enabled("toggle", true).await.unwrap();
    assert!(enabled.enabled, "should be re-enabled");
}

#[tokio::test]
async fn rotate_changes_token_and_returns_new_plaintext() {
    let state = source_state().await;
    let caller = admin_caller();
    let original = state
        .register_source(
            &caller,
            nexus_contracts::SourceRegisterRequest {
                name: "rotor".into(),
                topic: None,
            },
        )
        .await
        .unwrap();

    let rotated = state.rotate_source(&caller, "rotor").await.unwrap();
    assert_ne!(
        rotated.token, original.token,
        "rotated token must differ from original"
    );
    assert!(
        rotated.token.starts_with("src_"),
        "rotated token must have src_ prefix"
    );

    // Stored token now equals the rotated value.
    let row = nexus_store::repos::Sources::new(&state.store)
        .find("rotor")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.token, rotated.token);
}

#[tokio::test]
async fn source_token_returns_current_plaintext() {
    let state = source_state().await;
    let caller = admin_caller();
    let orig = state
        .register_source(
            &caller,
            nexus_contracts::SourceRegisterRequest {
                name: "vault".into(),
                topic: None,
            },
        )
        .await
        .unwrap();

    let tok_resp = state.source_token(&caller, "vault").await.unwrap();
    assert_eq!(tok_resp.token, orig.token);
    assert_eq!(tok_resp.name, "vault");
}

#[tokio::test]
async fn delete_source_removes_it() {
    let state = source_state().await;
    state
        .register_source(
            &admin_caller(),
            nexus_contracts::SourceRegisterRequest {
                name: "gone".into(),
                topic: None,
            },
        )
        .await
        .unwrap();

    state.delete_source("gone").await.unwrap();

    let not_found = state.show_source("gone").await;
    assert!(not_found.is_err());
    assert_eq!(
        not_found.unwrap_err().code,
        nexus_contracts::codes::NOT_FOUND
    );
}

#[tokio::test]
async fn non_admin_caller_cannot_register_rotate_or_get_token() {
    let state = source_state().await;
    let agent = agent_caller();

    // register → UNAUTHORIZED
    let e = state
        .register_source(
            &agent,
            nexus_contracts::SourceRegisterRequest {
                name: "denied".into(),
                topic: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(e.code, nexus_contracts::codes::UNAUTHORIZED);

    // First register with admin so rotate/token have a target.
    state
        .register_source(
            &admin_caller(),
            nexus_contracts::SourceRegisterRequest {
                name: "allowed".into(),
                topic: None,
            },
        )
        .await
        .unwrap();

    // rotate → UNAUTHORIZED
    let e2 = state.rotate_source(&agent, "allowed").await.unwrap_err();
    assert_eq!(e2.code, nexus_contracts::codes::UNAUTHORIZED);

    // source_token → UNAUTHORIZED
    let e3 = state.source_token(&agent, "allowed").await.unwrap_err();
    assert_eq!(e3.code, nexus_contracts::codes::UNAUTHORIZED);
}

#[tokio::test]
async fn register_duplicate_name_returns_mapped_error() {
    let state = source_state().await;
    let caller = admin_caller();
    state
        .register_source(
            &caller,
            nexus_contracts::SourceRegisterRequest {
                name: "dup".into(),
                topic: None,
            },
        )
        .await
        .unwrap();

    let e = state
        .register_source(
            &caller,
            nexus_contracts::SourceRegisterRequest {
                name: "dup".into(),
                topic: None,
            },
        )
        .await
        .unwrap_err();
    // DuplicateName maps to DUPLICATE_NAME (or similar non-success code).
    assert_ne!(e.code, 0, "duplicate must produce an error code");
}

#[tokio::test]
async fn show_and_token_on_missing_source_return_not_found() {
    let state = source_state().await;
    let caller = admin_caller();

    let e1 = state.show_source("no-such").await.unwrap_err();
    assert_eq!(e1.code, nexus_contracts::codes::NOT_FOUND);

    let e2 = state.source_token(&caller, "no-such").await.unwrap_err();
    assert_eq!(e2.code, nexus_contracts::codes::NOT_FOUND);

    let e3 = state.rotate_source(&caller, "no-such").await.unwrap_err();
    assert_eq!(e3.code, nexus_contracts::codes::NOT_FOUND);
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}
