use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use nexus::cli::commands::resume::{self, ResumeArgs};
use nexus::cli::read_client::ReadClient;
use nexus::cli::store_client::StoreClient;
use nexus::daemon::AppState;
use nexus_agent::{Adapter, AdapterInjectError, AdapterRegistry, MockAdapter, StreamEvent};
use nexus_common::{Config, NexusError};
use nexus_contracts::{
    codes, Kind, Presence, RegisterRequest, SessionId, SpawnRequest, SpawnResponse, Tier,
};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_store::command_kinds;
use nexus_store::repos::{
    AgentRuntimes, CommandIntents, IdentitySessions, NewIdentitySession, NewSession, Sessions,
};
use nexus_store::{DaemonStore, Store};
use std::path::PathBuf;

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn agent(
    name: &str,
    client_key: &str,
    harness: nexus_contracts::HarnessId,
    cwd: &str,
) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness,
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Agent,
        kind: Some(Kind::Agent),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: Some(cwd.into()),
    }
}

fn store_client(store: Arc<Store>) -> StoreClient {
    StoreClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "default",
        Some("ck_operator".into()),
        Tier::Admin,
        Kind::Human,
    )
}

fn read_client(store: Arc<Store>) -> ReadClient {
    ReadClient::from_store_with_caller_for_tests(
        store,
        "operator",
        "default",
        Some("local-operator".into()),
        None,
        Tier::Admin,
    )
}

async fn wait_for_nth_command(store: &Store, count: usize) -> nexus_store::repos::CommandIntentRow {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let mut rows = store
            .conn
            .query(
                "SELECT command_id FROM command_intents ORDER BY created_at, command_id",
                (),
            )
            .await
            .unwrap();
        let mut ids = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            ids.push(row.get::<String>(0).unwrap());
        }
        drop(rows);
        if ids.len() >= count {
            return CommandIntents::new(store)
                .get(&ids[count - 1])
                .await
                .unwrap()
                .unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for command row"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn command_count(store: &Store, kind: Option<&str>) -> usize {
    let (sql, args): (&str, Vec<String>) = if let Some(kind) = kind {
        (
            "SELECT COUNT(*) FROM command_intents WHERE kind = ?1",
            vec![kind.to_string()],
        )
    } else {
        ("SELECT COUNT(*) FROM command_intents", Vec::new())
    };
    let mut rows = if args.is_empty() {
        store.conn.query(sql, ()).await.unwrap()
    } else {
        store.conn.query(sql, [args[0].as_str()]).await.unwrap()
    };
    let row = rows.next().await.unwrap().unwrap();
    row.get::<i64>(0).unwrap() as usize
}

async fn assert_only_detached_revive(store: &Store) {
    assert_eq!(command_count(store, None).await, 1);
    assert_eq!(
        command_count(store, Some(command_kinds::harness::REVIVE)).await,
        1
    );
    for kind in [
        command_kinds::harness::LAUNCH,
        command_kinds::harness::PROMPT,
        command_kinds::identity::ATTACH,
    ] {
        assert_eq!(
            command_count(store, Some(kind)).await,
            0,
            "unexpected command {kind}"
        );
    }
}

async fn seed_codex_resume(state: &AppState, name: &str, thread_id: &str) -> SessionId {
    let registered = state
        .identity
        .register(agent(name, "ck_codex", hid("codex"), "/work/codex"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "codex-appserver")
        .await
        .unwrap();
    sessions
        .set_presence(&registered.session_id, Presence::Offline)
        .await
        .unwrap();
    let codex_state = CodexRuntimeStateRepo::new(&state.store);
    codex_state
        .upsert_launch(CodexRuntimeLaunch {
            runtime_id: registered.session_id.clone(),
            codex_thread_id: None,
            codex_home: PathBuf::from("/tmp/codex-home"),
            app_server_sock: PathBuf::from("/tmp/codex.sock"),
            app_server_pid: None,
            mcp_sidecar_pids_json: None,
            app_server_adopted: false,
        })
        .await
        .unwrap();
    codex_state
        .set_thread(&registered.session_id, thread_id, None)
        .await
        .unwrap();
    registered.session_id
}

#[tokio::test]
async fn cli_resume_submits_exact_canonical_revive_without_launch_attach_or_prompt() {
    let state = state().await;
    let original = seed_codex_resume(&state, "rex", "codex-thread-rex").await;
    let store = store_client(state.store.clone());
    let read = read_client(state.store.clone());

    let task = tokio::spawn(async move {
        resume::resume(
            &store,
            &read,
            ResumeArgs {
                target: "rex".into(),
            },
            false,
        )
        .await
    });

    let row = wait_for_nth_command(&state.store, 1).await;
    CommandIntents::new(&state.store)
        .mark_done(
            &row.command_id,
            &serde_json::to_string(&SpawnResponse {
                session_id: original.clone(),
            })
            .unwrap(),
            2,
        )
        .await
        .unwrap();

    assert_eq!(task.await.unwrap(), ExitCode::SUCCESS);
    assert_eq!(row.kind, command_kinds::harness::REVIVE);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.request_json).unwrap(),
        serde_json::json!({"sessionId":original})
    );
    assert_only_detached_revive(&state.store).await;
}

#[tokio::test]
async fn cli_resume_by_headed_opencode_session_keeps_that_exact_identity() {
    let state = state().await;
    let registered = state
        .identity
        .register(agent(
            "octavia",
            "ck_opencode",
            hid("opencode"),
            "/work/opencode",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "opencode-plugin")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&registered.session_id, "native-opencode-conversation")
        .await
        .unwrap();
    sessions
        .set_presence(&registered.session_id, Presence::Offline)
        .await
        .unwrap();
    let store = store_client(state.store.clone());
    let read = read_client(state.store.clone());
    let target = registered.session_id.0.clone();
    let task =
        tokio::spawn(
            async move { resume::resume(&store, &read, ResumeArgs { target }, false).await },
        );
    let row = wait_for_nth_command(&state.store, 1).await;
    CommandIntents::new(&state.store)
        .mark_done(
            &row.command_id,
            &serde_json::to_string(&SpawnResponse {
                session_id: registered.session_id.clone(),
            })
            .unwrap(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(task.await.unwrap(), ExitCode::SUCCESS);
    assert_eq!(row.kind, command_kinds::harness::REVIVE);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.request_json).unwrap(),
        serde_json::json!({"sessionId":registered.session_id})
    );
    assert_only_detached_revive(&state.store).await;
}

#[tokio::test]
async fn cli_resume_rejects_a_daemon_success_that_replaces_the_selected_session() {
    let state = state().await;
    let original = seed_codex_resume(&state, "unchanged", "codex-original-conversation").await;
    let store = store_client(state.store.clone());
    let read = read_client(state.store.clone());
    let target = original.0.clone();
    let task =
        tokio::spawn(
            async move { resume::resume(&store, &read, ResumeArgs { target }, true).await },
        );
    let row = wait_for_nth_command(&state.store, 1).await;
    CommandIntents::new(&state.store)
        .mark_done(
            &row.command_id,
            &serde_json::to_string(&SpawnResponse {
                session_id: SessionId("s_unannounced_replacement".into()),
            })
            .unwrap(),
            2,
        )
        .await
        .unwrap();
    assert_ne!(
        task.await.unwrap(),
        ExitCode::SUCCESS,
        "resume cannot silently report a replacement Nexus identity as success"
    );
    assert_eq!(row.kind, command_kinds::harness::REVIVE);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.request_json).unwrap(),
        serde_json::json!({"sessionId":original})
    );
    assert_only_detached_revive(&state.store).await;
}

#[tokio::test]
async fn cli_resume_rejects_missing_resume_id_before_enqueue() {
    let state = state().await;
    let registered = state
        .identity
        .register(agent("hugo", "ck_hugo", hid("claude"), "/work/claude"))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "pty")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&registered.session_id, "")
        .await
        .unwrap();
    let store = store_client(state.store.clone());
    let read = read_client(state.store.clone());

    let code = resume::resume(
        &store,
        &read,
        ResumeArgs {
            target: "hugo".into(),
        },
        false,
    )
    .await;

    assert_ne!(code, ExitCode::SUCCESS);
    assert_eq!(command_count(&state.store, None).await, 0);
    let err = read.attach_revive_plan("hugo").await.unwrap_err();
    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(err.message.contains("--resume"));
}

#[tokio::test]
async fn t158_cli_resume_preserves_headless_acp_agy_transport_and_cwd() {
    let state = state().await;
    let registered = state
        .identity
        .register(agent(
            "kane",
            "ck_kane_acp",
            hid("agy"),
            "/work/original-project",
        ))
        .await
        .unwrap();
    let sessions = Sessions::new(&state.store);
    sessions
        .set_transport(&registered.session_id, "acp")
        .await
        .unwrap();
    sessions
        .set_harness_session_id(&registered.session_id, "conv-kane-acp-158")
        .await
        .unwrap();
    sessions
        .set_presence(&registered.session_id, Presence::Offline)
        .await
        .unwrap();

    let store = store_client(state.store.clone());
    let read = read_client(state.store.clone());

    // `nexus attach` keeps upgrading ACP -> headed PTY when explicitly requested.
    let attach_plan = read.attach_revive_plan("kane").await.unwrap();
    assert!(!attach_plan.spawn.headless);
    assert_eq!(attach_plan.spawn.backend.as_deref(), Some("pty"));
    assert_eq!(
        attach_plan.spawn.harness_args,
        vec![
            "--conversation".to_string(),
            "conv-kane-acp-158".to_string()
        ]
    );

    // `nexus resume` resolves this exact canonical row while retaining its stored transport.
    let resume_plan = read.resume_revive_plan("kane").await.unwrap();
    assert_eq!(resume_plan.session_id, registered.session_id);
    assert!(resume_plan.spawn.headless);
    assert_eq!(resume_plan.spawn.backend.as_deref(), Some("acp"));
    assert_eq!(
        resume_plan.spawn.cwd.as_deref(),
        Some("/work/original-project")
    );
    assert_eq!(
        resume_plan.spawn.resume.as_deref(),
        Some("conv-kane-acp-158")
    );
    assert!(resume_plan.spawn.harness_args.is_empty());
    let task = tokio::spawn(async move {
        resume::resume(
            &store,
            &read,
            ResumeArgs {
                target: "kane".into(),
            },
            false,
        )
        .await
    });

    let row = wait_for_nth_command(&state.store, 1).await;
    CommandIntents::new(&state.store)
        .mark_done(
            &row.command_id,
            &serde_json::to_string(&SpawnResponse {
                session_id: registered.session_id.clone(),
            })
            .unwrap(),
            2,
        )
        .await
        .unwrap();

    assert_eq!(task.await.unwrap(), ExitCode::SUCCESS);
    assert_eq!(row.kind, command_kinds::harness::REVIVE);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&row.request_json).unwrap(),
        serde_json::json!({"sessionId":registered.session_id})
    );
    assert_only_detached_revive(&state.store).await;

    let rendered = resume::render_resume(&resume::ResumeResponse {
        name: "kane".into(),
        session_id: registered.session_id,
        attach_command: String::new(),
        headless: true,
        backend: Some("acp".into()),
    });
    assert!(
        rendered.contains("(headless acp)") && !rendered.contains("attach with:"),
        "headless ACP resume must print '(headless acp)' instead of attach instructions, got: {rendered}"
    );
}

#[test]
fn t158_cli_resume_help_describes_transport_preserving_revive() {
    use clap::CommandFactory;
    let mut cmd = nexus::cli::Cli::command();
    let resume_cmd = cmd
        .find_subcommand_mut("resume")
        .expect("resume subcommand registered");
    let help = resume_cmd.render_long_help().to_string();
    assert!(
        help.contains("headed or headless ACP") && !help.contains("for the headed runtime"),
        "nexus resume --help should describe headed or headless ACP transport-preserving revive, got:\n{help}"
    );
}

#[derive(Default)]
struct ResumeCallLog {
    cwds: Vec<Option<String>>,
    open_calls: usize,
    resumed_keys: Vec<String>,
    new_session_only_calls: usize,
}

struct RecordingAcpAdapter {
    inner: MockAdapter,
    log: Arc<Mutex<ResumeCallLog>>,
    native_root: Mutex<Option<String>>,
}

impl RecordingAcpAdapter {
    fn new(log: Arc<Mutex<ResumeCallLog>>) -> Self {
        Self {
            inner: MockAdapter::new(),
            log,
            native_root: Mutex::new(None),
        }
    }
}

#[async_trait]
impl Adapter for RecordingAcpAdapter {
    async fn open_session(&self) -> Result<(), NexusError> {
        self.log.lock().unwrap().open_calls += 1;
        self.inner.open_session().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.log
            .lock()
            .unwrap()
            .resumed_keys
            .push(resume_key.to_string());
        *self.native_root.lock().unwrap() = Some(resume_key.to_string());
        self.inner.resume(resume_key).await
    }

    async fn new_session_only(&self) -> Result<(), NexusError> {
        self.log.lock().unwrap().new_session_only_calls += 1;
        self.inner.new_session_only().await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.inner.inject(prompt).await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        self.inner.stream_updates().await
    }

    async fn acp_session_id(&self) -> Option<String> {
        self.native_root.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn t158_daemon_resume_preserves_headless_acp_codex_without_flipping_to_appserver() {
    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("codex-acp-project");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(ResumeCallLog::default()));
    let log_for_factory = log.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |ctx| {
            log_for_factory.lock().unwrap().cwds.push(ctx.cwd.clone());
            Arc::new(RecordingAcpAdapter::new(log_for_factory.clone()))
        }),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_codex_acp_hewey".into());
    state
        .register_and_wake(
            &session,
            "a_codex_hewey",
            Some("Hewey"),
            "Nexus",
            hid("codex"),
            None,
            "ck_codex_hewey",
            Some(cwd_str.clone()),
            "acp",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_harness_session_id(&session, "01a23458-9c85-7f30-9c14-f72bb6f22e11")
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_codex_hewey".into(),
            project: "Nexus".into(),
            harness: "codex".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some(cwd_str.clone()),
            native_resume_key: Some("01a23458-9c85-7f30-9c14-f72bb6f22e11".into()),
            client_key: Some("ck_codex_hewey".into()),
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store).stop(&session.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&session, Presence::Offline)
        .await
        .unwrap();

    let read = read_client(store.clone());
    let plan = read.resume_revive_plan("Hewey").await.unwrap();
    assert_eq!(plan.session_id, session);
    assert!(plan.spawn.headless);
    assert_eq!(plan.spawn.backend.as_deref(), Some("acp"));
    assert_eq!(plan.spawn.project.as_deref(), Some("Nexus"));
    assert_eq!(plan.spawn.cwd.as_deref(), Some(cwd_str.as_str()));
    assert_eq!(
        plan.spawn.resume.as_deref(),
        Some("01a23458-9c85-7f30-9c14-f72bb6f22e11")
    );

    let launched = state
        .launch_agent(plan.spawn, "default", None)
        .await
        .unwrap();
    assert_eq!(
        launched.session_id, session,
        "headless Codex ACP resume must revive in place instead of flipping to codex-appserver or minting a new session"
    );

    let after_row = Sessions::new(&store)
        .find_by_session_id(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_row.transport.as_deref(), Some("acp"));
    assert_eq!(after_row.cwd.as_deref(), Some(cwd_str.as_str()));
    assert_eq!(after_row.project, "Nexus");

    let capsule = IdentitySessions::new(&store)
        .find(&session.0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(capsule.mode, "headless");
    assert_eq!(capsule.backend.as_deref(), Some("acp"));
    assert_eq!(capsule.cwd.as_deref(), Some(cwd_str.as_str()));

    let recorded = log.lock().unwrap();
    assert_eq!(recorded.open_calls, 0);
    assert_eq!(recorded.new_session_only_calls, 0);
    assert_eq!(
        recorded.resumed_keys,
        vec!["01a23458-9c85-7f30-9c14-f72bb6f22e11".to_string()]
    );
    assert_eq!(recorded.cwds, vec![Some(cwd_str)]);
}

#[tokio::test]
async fn t158_daemon_resume_preserves_headless_acp_opencode_and_acp_pure_harnesses() {
    let root = tempfile::tempdir().unwrap();
    let oc_cwd = root.path().join("opencode-acp-project");
    let pi_cwd = root.path().join("pi-acp-project");
    std::fs::create_dir_all(&oc_cwd).unwrap();
    std::fs::create_dir_all(&pi_cwd).unwrap();
    let oc_cwd_str = oc_cwd.to_string_lossy().into_owned();
    let pi_cwd_str = pi_cwd.to_string_lossy().into_owned();

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(ResumeCallLog::default()));
    let mut registry = AdapterRegistry::new();
    for harness in ["opencode", "pi"] {
        let log_for_factory = log.clone();
        registry.register(
            &hid(harness),
            Arc::new(move |ctx| {
                log_for_factory.lock().unwrap().cwds.push(ctx.cwd.clone());
                Arc::new(RecordingAcpAdapter::new(log_for_factory.clone()))
            }),
        );
    }

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    for (sid, aid, name, harness, cwd_str, key) in [
        (
            "s_oc_acp_158",
            "a_oc_158",
            "oc158",
            "opencode",
            &oc_cwd_str,
            "oc-acp-conv-158",
        ),
        (
            "s_pi_acp_158",
            "a_pi_158",
            "pi158",
            "pi",
            &pi_cwd_str,
            "pi-acp-conv-158",
        ),
    ] {
        let session = SessionId(sid.into());
        state
            .register_and_wake(
                &session,
                aid,
                Some(name),
                "default",
                hid(harness),
                None,
                &format!("ck_{name}"),
                Some(cwd_str.clone()),
                "acp",
                None,
            )
            .await
            .unwrap();
        Sessions::new(&store)
            .set_harness_session_id(&session, key)
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: session.0.clone(),
                agent_id: aid.into(),
                project: "default".into(),
                harness: harness.into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some(cwd_str.clone()),
                native_resume_key: Some(key.into()),
                client_key: Some(format!("ck_{name}")),
            })
            .await
            .unwrap();
        Sessions::new(&store)
            .set_presence(&session, Presence::Offline)
            .await
            .unwrap();
    }

    let read = read_client(store.clone());

    // ACP-pure `pi` has no headed TUI binary: `attach_revive_plan` must still reject it,
    // while `resume_revive_plan` must succeed preserving headless ACP.
    let attach_err = read.attach_revive_plan("pi158").await.unwrap_err();
    assert_eq!(attach_err.code, codes::INVALID_PARAMS);

    for (name, expected_sid, expected_cwd, expected_key) in [
        ("oc158", "s_oc_acp_158", &oc_cwd_str, "oc-acp-conv-158"),
        ("pi158", "s_pi_acp_158", &pi_cwd_str, "pi-acp-conv-158"),
    ] {
        let plan = read.resume_revive_plan(name).await.unwrap();
        assert_eq!(plan.session_id.0, expected_sid);
        assert!(plan.spawn.headless);
        assert_eq!(plan.spawn.backend.as_deref(), Some("acp"));
        assert_eq!(plan.spawn.cwd.as_deref(), Some(expected_cwd.as_str()));
        assert_eq!(plan.spawn.resume.as_deref(), Some(expected_key));

        let launched = state
            .launch_agent(plan.spawn, "default", None)
            .await
            .unwrap();
        assert_eq!(launched.session_id.0, expected_sid);
    }

    let recorded = log.lock().unwrap();
    assert_eq!(recorded.open_calls, 0);
    assert_eq!(recorded.new_session_only_calls, 0);
    assert_eq!(
        recorded.resumed_keys,
        vec![
            "oc-acp-conv-158".to_string(),
            "pi-acp-conv-158".to_string()
        ]
    );
    assert_eq!(recorded.cwds, vec![Some(oc_cwd_str), Some(pi_cwd_str)]);
}

#[tokio::test]
async fn t158_daemon_headless_resume_fails_closed_when_unmatched_instead_of_fresh_session() {
    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("unmatched-acp-project");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(ResumeCallLog::default()));
    let log_for_factory = log.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("codex"),
        Arc::new(move |ctx| {
            log_for_factory.lock().unwrap().cwds.push(ctx.cwd.clone());
            Arc::new(RecordingAcpAdapter::new(log_for_factory.clone()))
        }),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_codex_existing".into());
    state
        .register_and_wake(
            &session,
            "a_codex_existing",
            Some("existing"),
            "default",
            hid("codex"),
            None,
            "ck_codex_existing",
            Some(cwd_str.clone()),
            "acp",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_harness_session_id(&session, "stored-real-key")
        .await
        .unwrap();

    let err = state
        .launch_agent(
            SpawnRequest {
                kind: hid("codex"),
                name: Some("existing".into()),
                identity_policy: None,
                cwd: Some(cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("mismatched-resume-key".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(
        err.message.contains("refusing fresh session"),
        "expected fail-closed fresh-session refusal, got: {}",
        err.message
    );

    let recorded = log.lock().unwrap();
    assert_eq!(recorded.open_calls, 0);
    assert!(recorded.resumed_keys.is_empty());
    assert_eq!(recorded.new_session_only_calls, 0);
}

#[tokio::test]
async fn t158_resume_plan_reads_split_authority_capsule_key_rejects_conflicts_and_resolves_stopped_name()
{
    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("louis-acp-project");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let latest = SessionId("s_louis_latest".into());
    state
        .register_and_wake(
            &latest,
            "a_louis_158",
            Some("Louis"),
            "Nexus",
            hid("agy"),
            None,
            "ck_louis_latest",
            Some(cwd_str.clone()),
            "acp",
            None,
        )
        .await
        .unwrap();
    // A legacy row can share the case-folded name while satisfying the exact-name index.
    // It has no agent_id, so resume must prefer the stopped durable agent over the legacy lookup.
    let older = SessionId("s_louis_older".into());
    Sessions::new(&store)
        .create(NewSession {
            session_id: older.clone(),
            name: Some("LOUIS".into()),
            agent: Some("agy".into()),
            kind: "local.agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("old-conv".into()),
            client_key: Some("ck_louis_old".into()),
            cwd: Some("/tmp/old-louis".into()),
            project: "Nexus".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_presence(&older, Presence::Offline)
        .await
        .unwrap();
    // Leave sessions.harness_session_id empty; authoritative native_resume_key lives in
    // split-authority `identity_sessions`.
    Sessions::new(&store)
        .set_harness_session_id(&latest, "")
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: latest.0.clone(),
            agent_id: "a_louis_158".into(),
            project: "Nexus".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some(cwd_str.clone()),
            native_resume_key: Some("18de9595-5406-4969-b657-45f5dac0c229".into()),
            client_key: Some("ck_louis_latest".into()),
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store).stop(&latest.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&latest, Presence::Offline)
        .await
        .unwrap();

    assert!(matches!(
        Sessions::new(&store)
            .find_unique_by_name_any_project_case_insensitive("louis")
            .await,
        Err(nexus_common::NexusError::Ambiguous(_))
    ));
    // Resolve the stopped durable agent in Nexus and read the resume key from its capsule.
    let read = read_client(store.clone());
    let plan = read.resume_revive_plan("louis").await.unwrap();
    assert_eq!(plan.session_id, latest);
    assert_eq!(plan.name, "Louis");
    assert_eq!(plan.project, "Nexus");
    assert!(plan.spawn.headless);
    assert_eq!(plan.spawn.backend.as_deref(), Some("acp"));
    assert_eq!(plan.spawn.cwd.as_deref(), Some(cwd_str.as_str()));
    assert_eq!(
        plan.spawn.resume.as_deref(),
        Some("18de9595-5406-4969-b657-45f5dac0c229")
    );

    // Conflicting legacy harness_session_id vs capsule native_resume_key must fail closed.
    Sessions::new(&store)
        .set_harness_session_id(&latest, "conflicting-legacy-key")
        .await
        .unwrap();
    let conflict = read.resume_revive_plan("Louis").await.unwrap_err();
    assert_eq!(conflict.code, codes::INVALID_PARAMS);
    assert!(conflict.message.contains("conflicting native resume keys"));
}

#[tokio::test]
async fn t158_stable_agent_id_headless_resume_enforces_exact_key_and_transport() {
    let root = tempfile::tempdir().unwrap();
    let acp_cwd = root.path().join("aid-acp-project");
    let pty_cwd = root.path().join("aid-pty-project");
    std::fs::create_dir_all(&acp_cwd).unwrap();
    std::fs::create_dir_all(&pty_cwd).unwrap();
    let acp_cwd_str = acp_cwd.to_string_lossy().into_owned();
    let pty_cwd_str = pty_cwd.to_string_lossy().into_owned();

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(ResumeCallLog::default()));
    let log_for_factory = log.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("agy"),
        Arc::new(move |ctx| {
            log_for_factory.lock().unwrap().cwds.push(ctx.cwd.clone());
            Arc::new(RecordingAcpAdapter::new(log_for_factory.clone()))
        }),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let acp_sid = SessionId("s_aid_acp_158".into());
    state
        .register_and_wake(
            &acp_sid,
            "a_aid_acp_158",
            Some("aid-acp"),
            "default",
            hid("agy"),
            None,
            "ck_aid_acp_158",
            Some(acp_cwd_str.clone()),
            "acp",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_harness_session_id(&acp_sid, "acp-key-158")
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: acp_sid.0.clone(),
            agent_id: "a_aid_acp_158".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some(acp_cwd_str.clone()),
            native_resume_key: Some("acp-key-158".into()),
            client_key: Some("ck_aid_acp_158".into()),
        })
        .await
        .unwrap();

    let pty_sid = SessionId("s_aid_pty_158".into());
    state
        .register_and_wake(
            &pty_sid,
            "a_aid_pty_158",
            Some("aid-pty"),
            "default",
            hid("agy"),
            None,
            "ck_aid_pty_158",
            Some(pty_cwd_str.clone()),
            "pty",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_harness_session_id(&pty_sid, "pty-key-158")
        .await
        .unwrap();

    assert!(Sessions::new(&store)
        .active_runtime_session_for_agent("a_aid_acp_158")
        .await
        .unwrap()
        .is_some());
    assert!(Sessions::new(&store)
        .active_runtime_session_for_agent("a_aid_pty_158")
        .await
        .unwrap()
        .is_some());

    // Mismatched native resume key by stable AgentRef::Id must fail closed.
    let wrong_key = state
        .launch_agent(
            SpawnRequest {
                kind: hid("agy"),
                name: Some("a_aid_acp_158".into()),
                identity_policy: None,
                cwd: Some(acp_cwd_str.clone()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("wrong-key-158".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(wrong_key.code, codes::INVALID_PARAMS);

    // Mismatched harness by stable AgentRef::Id must fail closed.
    let wrong_harness = state
        .launch_agent(
            SpawnRequest {
                kind: hid("codex"),
                name: Some("a_aid_acp_158".into()),
                identity_policy: None,
                cwd: Some(acp_cwd_str.clone()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("acp-key-158".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(wrong_harness.code, codes::INVALID_PARAMS);

    // Headless ACP resume against an active headed PTY runtime by AgentRef::Id must fail closed.
    let wrong_transport = state
        .launch_agent(
            SpawnRequest {
                kind: hid("agy"),
                name: Some("a_aid_pty_158".into()),
                identity_policy: None,
                cwd: Some(pty_cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("pty-key-158".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(wrong_transport.code, codes::INVALID_PARAMS);
    assert!(wrong_transport.message.contains("does not match active runtime transport"));

    {
        let recorded = log.lock().unwrap();
        assert_eq!(recorded.open_calls, 0);
        assert!(recorded.resumed_keys.is_empty());
        assert_eq!(recorded.new_session_only_calls, 0);
    }
    assert_ne!(
        state.agent.is_harness_alive(&acp_sid),
        Some(true),
        "rejected stable-ID headless resumes must not publish an ACP adapter"
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&acp_sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("acp")
    );
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&pty_sid)
            .await
            .unwrap()
            .unwrap()
            .transport
            .as_deref(),
        Some("pty")
    );

    // Exact key + matching ACP transport/harness revives in place via resume_session.
    let ok = state
        .launch_agent(
            SpawnRequest {
                kind: hid("agy"),
                name: Some("a_aid_acp_158".into()),
                identity_policy: None,
                cwd: Some(acp_cwd_str.clone()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("acp-key-158".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    assert_eq!(ok.session_id, acp_sid);
    {
        let recorded = log.lock().unwrap();
        assert_eq!(recorded.open_calls, 0);
        assert_eq!(recorded.new_session_only_calls, 0);
        assert_eq!(recorded.resumed_keys, vec!["acp-key-158".to_string()]);
    }

    // Even after the ACP adapter is live, a mismatched resume key by AgentRef::Id must fail closed
    // instead of returning AlreadyLive.
    let stale_after_live = state
        .launch_agent(
            SpawnRequest {
                kind: hid("agy"),
                name: Some("a_aid_acp_158".into()),
                identity_policy: None,
                cwd: Some(acp_cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("stale-after-live".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(stale_after_live.code, codes::INVALID_PARAMS);
    assert_eq!(
        log.lock().unwrap().resumed_keys,
        vec!["acp-key-158".to_string()]
    );
}

#[tokio::test]
async fn t158_acp_resume_checks_requested_key_under_lifecycle_lease_and_rejects_rebind() {
    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("rebind-acp-project");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();

    let daemon_store =
        DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
            .await
            .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let log = Arc::new(Mutex::new(ResumeCallLog::default()));
    let log_for_factory = log.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("agy"),
        Arc::new(move |ctx| {
            log_for_factory.lock().unwrap().cwds.push(ctx.cwd.clone());
            Arc::new(RecordingAcpAdapter::new(log_for_factory.clone()))
        }),
    );

    let state = AppState::wire_pty_with_registry(store.clone(), &Config::default(), registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let session = SessionId("s_rebind_158".into());
    state
        .register_and_wake(
            &session,
            "a_rebind_158",
            Some("rebind-agent"),
            "default",
            hid("agy"),
            None,
            "ck_rebind_158",
            Some(cwd_str.clone()),
            "acp",
            None,
        )
        .await
        .unwrap();
    Sessions::new(&store)
        .set_harness_session_id(&session, "")
        .await
        .unwrap();
    IdentitySessions::new(&store)
        .upsert(NewIdentitySession {
            runtime_id: session.0.clone(),
            agent_id: "a_rebind_158".into(),
            project: "default".into(),
            harness: "agy".into(),
            mode: "headless".into(),
            backend: Some("acp".into()),
            cwd: Some(cwd_str.clone()),
            native_resume_key: Some("conv-old-158".into()),
            client_key: Some("ck_rebind_158".into()),
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store).stop(&session.0).await.unwrap();
    Sessions::new(&store)
        .set_presence(&session, Presence::Offline)
        .await
        .unwrap();

    // Hold the runtime lifecycle lease so a resume requesting `conv-old-158` passes pre-lease
    // validation and blocks waiting for the lease.
    let held_lease = state
        .hold_revive_lease_for_test(Some("a_rebind_158"), &session)
        .await;
    let state_for_task = state.clone();
    let cwd_for_task = cwd_str.clone();
    let queued = tokio::spawn(async move {
        state_for_task
            .launch_agent(
                SpawnRequest {
                    kind: hid("agy"),
                    name: Some("rebind-agent".into()),
                    identity_policy: None,
                    cwd: Some(cwd_for_task),
                    project: Some("default".into()),
                    role: None,
                    initial_prompt: None,
                    resume: Some("conv-old-158".into()),
                    harness_args: Vec::new(),
                    headless: true,
                    backend: Some("acp".into()),
                },
                "default",
                None,
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !queued.is_finished(),
        "resume request must block on the lifecycle lease after pre-lease matching"
    );

    // Rebind the capsule's native key while holding the lease (leaving legacy key empty), then
    // release it.
    assert!(IdentitySessions::new(&store)
        .set_native_resume_key(&session.0, "conv-successor-158")
        .await
        .unwrap());
    drop(held_lease);

    let err = queued.await.unwrap().unwrap_err();
    assert_eq!(err.code, codes::INVALID_PARAMS);
    assert!(
        err.message.contains("does not match"),
        "expected under-lease key mismatch refusal, got: {}",
        err.message
    );
    assert_ne!(
        state.agent.is_harness_alive(&session),
        Some(true),
        "rejected rebind must not publish a live ACP adapter"
    );
    {
        let recorded = log.lock().unwrap();
        assert_eq!(recorded.open_calls, 0);
        assert!(recorded.resumed_keys.is_empty());
        assert_eq!(recorded.new_session_only_calls, 0);
    }

    // Positive control: requesting the current rebound successor key revives in place.
    let launched = state
        .launch_agent(
            SpawnRequest {
                kind: hid("agy"),
                name: Some("rebind-agent".into()),
                identity_policy: None,
                cwd: Some(cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("conv-successor-158".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    assert_eq!(launched.session_id, session);
    assert_eq!(state.agent.is_harness_alive(&session), Some(true));
    let recorded = log.lock().unwrap();
    assert_eq!(recorded.open_calls, 0);
    assert_eq!(recorded.new_session_only_calls, 0);
    assert_eq!(
        recorded.resumed_keys,
        vec!["conv-successor-158".to_string()]
    );
}

#[tokio::test]
async fn post_reboot_headless_acp_claude_resume_survives_session_start_hook_register() {
    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("claude-acp-project");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();
    let db_path = root.path().join("identity.db");
    let db_str = db_path.to_str().unwrap();

    let mut config = Config::default();
    config.revive_on_startup = false;

    let session = SessionId("s_claude_acp_iris".into());
    let mut hook_req = agent("Iris", "ck_claude_iris", hid("claude"), &cwd_str);
    hook_req.harness_session_id = "ck_claude_iris".into();

    // Boot #1: create headless ACP Claude runtime, persist native resume key, and run SessionStart hook.
    {
        let daemon_store = DaemonStore::open(db_str).await.unwrap();
        let store = Arc::new(daemon_store.compatibility_store());
        let state = AppState::wire(store.clone(), &config);
        state.wait_for_runtime_identity_ready().await.unwrap();

        state
            .register_and_wake(
                &session,
                "a_claude_iris",
                Some("Iris"),
                "default",
                hid("claude"),
                None,
                "ck_claude_iris",
                Some(cwd_str.clone()),
                "acp",
                None,
            )
            .await
            .unwrap();
        IdentitySessions::new(&store)
            .upsert(NewIdentitySession {
                runtime_id: session.0.clone(),
                agent_id: "a_claude_iris".into(),
                project: "default".into(),
                harness: "claude".into(),
                mode: "headless".into(),
                backend: Some("acp".into()),
                cwd: Some(cwd_str.clone()),
                native_resume_key: None,
                client_key: Some("ck_claude_iris".into()),
            })
            .await
            .unwrap();
        state
            .identity
            .set_resume_key(&session, "claude-acp-uuid-1")
            .await
            .unwrap();

        let hook_registered = state.identity.register(hook_req.clone()).await.unwrap();
        assert_eq!(hook_registered.session_id, session);
        assert_eq!(
            Sessions::new(&store)
                .find_by_session_id(&session)
                .await
                .unwrap()
                .unwrap()
                .harness_session_id
                .as_deref(),
            Some("claude-acp-uuid-1")
        );

        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        state
            .freeze_background_presence_writers_for_shutdown()
            .await;
    }

    // Boot #2 (post-reboot): reopen DaemonStore on same identity.db, re-wire AppState, and run resume hook.
    let daemon_store = DaemonStore::open(db_str).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    let state = AppState::wire(store.clone(), &config);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let post_reboot_hook = state.identity.register(hook_req).await.unwrap();
    assert_eq!(post_reboot_hook.session_id, session);

    let read = read_client(store.clone());
    let plan = read.resume_revive_plan("Iris").await.unwrap();
    assert_eq!(plan.session_id, session);
    assert!(plan.spawn.headless);
    assert_eq!(plan.spawn.backend.as_deref(), Some("acp"));
    assert_eq!(plan.spawn.resume.as_deref(), Some("claude-acp-uuid-1"));

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

/// A validated [`nexus_contracts::HarnessId`] from a literal (panics on invalid — test-only).
fn hid(s: &str) -> nexus_contracts::HarnessId {
    nexus_contracts::HarnessId::new(s).expect("valid harness id literal")
}

const FAKE_ACP_MODEL_FIXTURE_BIN: &str = env!("CARGO_BIN_EXE_nexus_model_fixture_acp");

async fn explicit_acp_revive_response(
    state: &AppState,
    session: &SessionId,
) -> nexus_contracts::Response {
    let operator = nexus_contracts::Caller {
        agent_id: None,
        session: SessionId::from("local-operator"),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: nexus_contracts::Locality::Local,
        access: None,
        principal_id: None,
    };
    nexus::daemon::routing::route_request(
        state,
        Some(operator),
        serde_json::from_value(serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "revive",
            "params": { "sessionId": session.0 }
        }))
        .unwrap(),
    )
    .await
}

fn acp_dm_batch(body: &str) -> nexus_contracts::NexusBatch {
    let id = nexus_common::new_message_id();
    let msg = nexus_contracts::BatchMessage {
        id: id.clone(),
        from: "boss".into(),
        kind: Kind::Agent,
        scope: nexus_contracts::Scope::Dm,
        thread: None,
        topic: None,
        body: body.into(),
        truncated: false,
    };
    nexus_contracts::NexusBatch {
        counts: nexus_contracts::BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![msg],
        threads: vec![],
        dm_message_ids: vec![id.clone()],
        thread_message_ids: vec![],
        message_ids: vec![id],
    }
}

fn read_acp_method_journal(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn t1031_acp_resume_replaces_alive_zombie_adapter_when_session_missing() {
    use nexus_agent::adapter::engine::{HarnessCommand, LaunchCtx};
    use nexus_common::process_ids::runtime_process_ids_for_pid;
    use nexus_harness_claude::ClaudeAdapter;

    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("zombie-claude-acp");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();
    let journal1 = root.path().join("journal1.log");
    let journal2 = root.path().join("journal2.log");

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let spawned: Arc<Mutex<Vec<Arc<ClaudeAdapter>>>> = Arc::new(Mutex::new(Vec::new()));
    let spawned_factory = spawned.clone();
    let j1 = journal1.clone();
    let j2 = journal2.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("claude"),
        Arc::new(move |ctx| {
            let mut list = spawned_factory.lock().unwrap();
            let idx = list.len();
            let mut env = vec![("FAKE_ACP_BRIDGE_STARTUP_CONFIG".into(), "1".into())];
            if idx == 0 {
                env.push((
                    "FAKE_ACP_METHOD_JOURNAL".into(),
                    j1.to_string_lossy().into_owned(),
                ));
                env.push((
                    "FAKE_ACP_RAW_NEW".into(),
                    serde_json::json!({"sessionId": "K1"}).to_string(),
                ));
                env.push(("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32002".into()));
                env.push((
                    "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
                    "Resource not found".into(),
                ));
                env.push((
                    "FAKE_ACP_PROMPT_ERROR_DATA".into(),
                    serde_json::json!({"sessionId": "K1"}).to_string(),
                ));
            } else {
                env.push((
                    "FAKE_ACP_METHOD_JOURNAL".into(),
                    j2.to_string_lossy().into_owned(),
                ));
                env.push(("FAKE_ACP_RAW_LOAD".into(), "{}".into()));
            }
            let cmd = HarnessCommand {
                program: FAKE_ACP_MODEL_FIXTURE_BIN.into(),
                args: vec![],
                cwd: ctx.cwd.clone(),
                env,
            };
            let launch_ctx = LaunchCtx {
                cwd: ctx.cwd.clone(),
                model_reporting: ctx.model_reporting.clone(),
                hook_context: ctx.hook_context.clone(),
                native_authentication: ctx.native_authentication,
                env_remove: ctx.env_remove.clone(),
                memory_limits: ctx.memory_limits.clone(),
                ..Default::default()
            };
            let adapter = Arc::new(ClaudeAdapter::with_command_and_context(cmd, launch_ctx));
            list.push(adapter.clone());
            adapter as Arc<dyn Adapter>
        }),
    );

    let mut config = Config::default();
    config.revive_on_startup = false;
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let launched = state
        .launch_agent(
            SpawnRequest {
                kind: hid("claude"),
                name: Some("zombie-claude".into()),
                identity_policy: None,
                cwd: Some(cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    let sid = launched.session_id;
    assert_eq!(state.agent.is_harness_alive(&sid), Some(true));
    let old_adapter = spawned.lock().unwrap()[0].clone();
    assert_eq!(old_adapter.acp_session_id().await.as_deref(), Some("K1"));

    let old_pid = old_adapter.runtime_process_ids().unwrap().os_pid;
    assert!(runtime_process_ids_for_pid(old_pid).is_some());

    // Simulate exact-session missing ACP error on an alive adapter process (-32002 + sessionId).
    state
        .agent
        .inject_turn(&sid, &acp_dm_batch("probe"))
        .await
        .expect_err("missing session prompt must error");
    assert!(!old_adapter.is_alive());
    assert_eq!(state.agent.is_harness_alive(&sid), Some(false));
    assert!(
        state.agent.acp_state(&sid).await.is_ok(),
        "zombie ACP binding must remain retained before explicit resume"
    );
    assert!(
        runtime_process_ids_for_pid(old_pid).is_some(),
        "zombie adapter child process must still be alive before explicit resume"
    );

    // Explicit resume must NOT return AlreadyLive: it must kill the zombie, spawn a replacement,
    // and call session/load(K1) without falling back to session/new.
    let resp = explicit_acp_revive_response(&state, &sid).await;
    assert!(
        resp.error.is_none(),
        "explicit ACP resume must recover zombie session, got: {:?}",
        resp.error
    );
    let spawned_resp: SpawnResponse = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(spawned_resp.session_id, sid);

    let list = spawned.lock().unwrap().clone();
    assert_eq!(list.len(), 2, "resume must spawn a replacement adapter");
    assert!(list[1].is_alive());
    assert_eq!(state.agent.is_harness_alive(&sid), Some(true));

    let new_pid = list[1].runtime_process_ids().unwrap().os_pid;
    assert_ne!(new_pid, old_pid);
    assert!(runtime_process_ids_for_pid(new_pid).is_some());

    let deadline = Instant::now() + Duration::from_secs(2);
    while runtime_process_ids_for_pid(old_pid).is_some() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        runtime_process_ids_for_pid(old_pid).is_none(),
        "stale zombie adapter pid {old_pid} must be terminated on resume"
    );

    let methods = read_acp_method_journal(&journal2);
    assert!(
        methods.iter().any(|m| m == "session/load"),
        "replacement must call session/load, got {methods:?}"
    );
    assert!(
        !methods.iter().any(|m| m == "session/new"),
        "explicit resume must not fall back to session/new, got {methods:?}"
    );
    assert_eq!(list[1].acp_session_id().await.as_deref(), Some("K1"));
    assert_eq!(
        Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap()
            .harness_session_id
            .as_deref(),
        Some("K1")
    );
    assert_eq!(
        IdentitySessions::new(&store)
            .find(&sid.0)
            .await
            .unwrap()
            .unwrap()
            .native_resume_key
            .as_deref(),
        Some("K1")
    );
    state
        .agent
        .inject_turn(&sid, &acp_dm_batch("post-recovery"))
        .await
        .expect("replacement ACP session must accept turns");

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[cfg(unix)]
#[tokio::test]
async fn t1031_acp_resume_recovers_dead_adapter_with_retained_ready_binding_without_admin_remove() {
    use nexus_agent::adapter::engine::{HarnessCommand, LaunchCtx};
    use nexus_common::process_ids::runtime_process_ids_for_pid;
    use nexus_harness_claude::ClaudeAdapter;

    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("dead-ready-acp");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();
    let journal2 = root.path().join("journal2.log");

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let spawned: Arc<Mutex<Vec<Arc<ClaudeAdapter>>>> = Arc::new(Mutex::new(Vec::new()));
    let spawned_factory = spawned.clone();
    let j2 = journal2.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("claude"),
        Arc::new(move |ctx| {
            let mut list = spawned_factory.lock().unwrap();
            let idx = list.len();
            let env = if idx == 0 {
                vec![(
                    "FAKE_ACP_RAW_NEW".into(),
                    serde_json::json!({"sessionId": "K2"}).to_string(),
                )]
            } else {
                vec![
                    ("FAKE_ACP_BRIDGE_STARTUP_CONFIG".into(), "1".into()),
                    (
                        "FAKE_ACP_METHOD_JOURNAL".into(),
                        j2.to_string_lossy().into_owned(),
                    ),
                    ("FAKE_ACP_RAW_LOAD".into(), "{}".into()),
                ]
            };
            let cmd = HarnessCommand {
                program: FAKE_ACP_MODEL_FIXTURE_BIN.into(),
                args: vec![],
                cwd: ctx.cwd.clone(),
                env,
            };
            let launch_ctx = LaunchCtx {
                cwd: ctx.cwd.clone(),
                model_reporting: ctx.model_reporting.clone(),
                hook_context: ctx.hook_context.clone(),
                native_authentication: ctx.native_authentication,
                env_remove: ctx.env_remove.clone(),
                memory_limits: ctx.memory_limits.clone(),
                ..Default::default()
            };
            let adapter = Arc::new(ClaudeAdapter::with_command_and_context(cmd, launch_ctx));
            list.push(adapter.clone());
            adapter as Arc<dyn Adapter>
        }),
    );

    let mut config = Config::default();
    config.revive_on_startup = false;
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let launched = state
        .launch_agent(
            SpawnRequest {
                kind: hid("claude"),
                name: Some("dead-ready-claude".into()),
                identity_policy: None,
                cwd: Some(cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    let sid = launched.session_id;
    let old_pid = spawned.lock().unwrap()[0]
        .runtime_process_ids()
        .unwrap()
        .os_pid;

    // Kill the child directly without manual `admin remove`; binding stays retained in Ready phase.
    unsafe {
        libc::kill(old_pid as i32, libc::SIGKILL);
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    while state.agent.is_harness_alive(&sid) != Some(false) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state.agent.is_harness_alive(&sid), Some(false));
    assert!(
        state.agent.acp_state(&sid).await.is_ok(),
        "dead Ready ACP binding must still be retained before explicit resume"
    );

    let resp = explicit_acp_revive_response(&state, &sid).await;
    assert!(
        resp.error.is_none(),
        "dead Ready ACP binding must recover without manual admin detach, got: {:?}",
        resp.error
    );
    let spawned_resp: SpawnResponse = serde_json::from_value(resp.result.unwrap()).unwrap();
    assert_eq!(spawned_resp.session_id, sid);

    let list = spawned.lock().unwrap().clone();
    assert_eq!(list.len(), 2);
    assert!(list[1].is_alive());
    assert_eq!(state.agent.is_harness_alive(&sid), Some(true));
    let new_pid = list[1].runtime_process_ids().unwrap().os_pid;
    assert_ne!(new_pid, old_pid);
    assert!(runtime_process_ids_for_pid(new_pid).is_some());

    let methods = read_acp_method_journal(&journal2);
    assert!(methods.iter().any(|m| m == "session/load"));
    assert!(!methods.iter().any(|m| m == "session/new"));
    assert_eq!(list[1].acp_session_id().await.as_deref(), Some("K2"));

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[tokio::test]
async fn t1031_acp_resume_preserves_healthy_busy_turn_fences_stale_engine_and_rejects_mismatched_key(
) {
    use nexus_agent::adapter::engine::{HarnessCommand, LaunchCtx};
    use nexus_common::process_ids::runtime_process_ids_for_pid;
    use nexus_harness_claude::ClaudeAdapter;

    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("busy-and-fenced-acp");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();
    let prompt_gate = root.path().join("prompt-gate");

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let spawned: Arc<Mutex<Vec<Arc<ClaudeAdapter>>>> = Arc::new(Mutex::new(Vec::new()));
    let spawned_factory = spawned.clone();
    let gate_for_factory = prompt_gate.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("claude"),
        Arc::new(move |ctx| {
            let mut list = spawned_factory.lock().unwrap();
            let idx = list.len();
            let env = if idx == 0 {
                vec![
                    (
                        "FAKE_ACP_RAW_NEW".into(),
                        serde_json::json!({"sessionId": "K3-old"}).to_string(),
                    ),
                    (
                        "FAKE_ACP_PROMPT_GATE".into(),
                        gate_for_factory.to_string_lossy().into_owned(),
                    ),
                ]
            } else {
                vec![("FAKE_ACP_RAW_LOAD".into(), "{}".into())]
            };
            let cmd = HarnessCommand {
                program: FAKE_ACP_MODEL_FIXTURE_BIN.into(),
                args: vec![],
                cwd: ctx.cwd.clone(),
                env,
            };
            let launch_ctx = LaunchCtx {
                cwd: ctx.cwd.clone(),
                model_reporting: ctx.model_reporting.clone(),
                hook_context: ctx.hook_context.clone(),
                native_authentication: ctx.native_authentication,
                env_remove: ctx.env_remove.clone(),
                memory_limits: ctx.memory_limits.clone(),
                ..Default::default()
            };
            let adapter = Arc::new(ClaudeAdapter::with_command_and_context(cmd, launch_ctx));
            list.push(adapter.clone());
            adapter as Arc<dyn Adapter>
        }),
    );

    let mut config = Config::default();
    config.revive_on_startup = false;
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    let launched = state
        .launch_agent(
            SpawnRequest {
                kind: hid("claude"),
                name: Some("busy-claude".into()),
                identity_policy: None,
                cwd: Some(cwd_str.clone()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    let sid = launched.session_id;
    let pid1 = spawned.lock().unwrap()[0]
        .runtime_process_ids()
        .unwrap()
        .os_pid;

    // Start an in-flight turn and park it at FAKE_ACP_PROMPT_GATE.
    let agent_for_turn = state.agent.clone();
    let sid_for_turn = sid.clone();
    let turn_task = tokio::spawn(async move {
        agent_for_turn
            .inject_turn(&sid_for_turn, &acp_dm_batch("busy"))
            .await
    });
    let entered = prompt_gate.with_extension("entered");
    let deadline = Instant::now() + Duration::from_secs(3);
    while !entered.exists() {
        assert!(Instant::now() < deadline, "busy prompt did not reach gate");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Resume while healthy & busy must return AlreadyLive without killing or duplicating the child.
    let busy_resume = explicit_acp_revive_response(&state, &sid).await;
    assert!(
        busy_resume.error.is_none(),
        "healthy/busy ACP resume must return AlreadyLive, got: {:?}",
        busy_resume.error
    );
    assert_eq!(spawned.lock().unwrap().len(), 1);
    assert!(runtime_process_ids_for_pid(pid1).is_some());

    // Release the turn gate and confirm the in-flight turn completes cleanly.
    std::fs::write(prompt_gate.with_extension("release"), b"go").unwrap();
    turn_task
        .await
        .unwrap()
        .expect("in-flight ACP turn must complete without disruption");

    // Invalid/mismatched requested resume key must still fail closed without replacing live child.
    let wrong_key_err = state
        .launch_agent(
            SpawnRequest {
                kind: hid("claude"),
                name: Some("busy-claude".into()),
                identity_policy: None,
                cwd: Some(cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: Some("wrong-resume-key".into()),
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap_err();
    assert!(
        wrong_key_err.message.contains("does not match"),
        "expected mismatched resume key refusal, got: {}",
        wrong_key_err.message
    );
    assert_eq!(spawned.lock().unwrap().len(), 1);
    assert_eq!(state.agent.is_harness_alive(&sid), Some(true));

    // Native key drift (durable store says K3-expected while bound adapter has K3-old) must NOT
    // return AlreadyLive; replacement must spawn K3-expected and kill old adapter.
    state
        .identity
        .set_resume_key(&sid, "K3-expected")
        .await
        .unwrap();
    let replace_resp = explicit_acp_revive_response(&state, &sid).await;
    assert!(replace_resp.error.is_none(), "{:?}", replace_resp.error);
    let list = spawned.lock().unwrap().clone();
    assert_eq!(list.len(), 2);
    assert!(!list[0].is_alive());
    assert!(list[1].is_alive());
    assert_eq!(state.agent.is_harness_alive(&sid), Some(true));
    assert_eq!(
        list[1].acp_session_id().await.as_deref(),
        Some("K3-expected")
    );

    // An unrelated stale engine returning exact-session -32002 Resource not found cannot
    // invalidate the newer bound adapter for `sid`.
    let stale_adapter = ClaudeAdapter::with_command(HarnessCommand {
        program: FAKE_ACP_MODEL_FIXTURE_BIN.into(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32002".into()),
            (
                "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
                "Resource not found".into(),
            ),
            (
                "FAKE_ACP_PROMPT_ERROR_DATA".into(),
                serde_json::json!({"sessionId": "fake-session-1"}).to_string(),
            ),
        ],
    });
    stale_adapter.open_session().await.unwrap();
    stale_adapter.inject("stale-turn".into()).await.unwrap_err();
    assert!(!stale_adapter.is_alive());
    stale_adapter.kill().await;
    assert!(
        state.agent.is_harness_alive(&sid) == Some(true) && list[1].is_alive(),
        "stale adapter failure must never invalidate newer bound session"
    );

    // Explicit resume with missing stored native resume key remains fail-closed.
    let missing_sid = SessionId("s_acp_missing_key".into());
    state
        .register_and_wake(
            &missing_sid,
            "a_acp_missing_key",
            Some("missing-key-acp"),
            "default",
            hid("claude"),
            None,
            "ck_missing_key",
            Some(root.path().to_string_lossy().into_owned()),
            "acp",
            None,
        )
        .await
        .unwrap();
    let missing_resp = explicit_acp_revive_response(&state, &missing_sid).await;
    assert!(
        missing_resp.error.is_some(),
        "explicit ACP resume without a stored native key must fail closed"
    );

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}

#[cfg(unix)]
#[tokio::test]
async fn t1031_acp_resume_preserves_live_session_after_non_session_resource_not_found() {
    use nexus_agent::adapter::engine::HarnessCommand;
    use nexus_common::process_ids::runtime_process_ids_for_pid;
    use nexus_contracts::AgentTurnExecutionPort;
    use nexus_harness_claude::ClaudeAdapter;

    let root = tempfile::tempdir().unwrap();
    let project_cwd = root.path().join("non-session-resource-not-found");
    std::fs::create_dir_all(&project_cwd).unwrap();
    let cwd_str = project_cwd.to_string_lossy().into_owned();
    let uri_prompt_once = root.path().join("uri-prompt-once");
    let generic_prompt_once = root.path().join("generic-prompt-once");

    let daemon_store = DaemonStore::open(root.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon_store.compatibility_store());

    let spawned_by_name: Arc<Mutex<std::collections::HashMap<String, Vec<Arc<ClaudeAdapter>>>>> =
        Arc::new(Mutex::new(std::collections::HashMap::new()));
    let spawned_factory = spawned_by_name.clone();
    let uri_marker = uri_prompt_once.clone();
    let generic_marker = generic_prompt_once.clone();
    let mut registry = AdapterRegistry::new();
    registry.register(
        &hid("claude"),
        Arc::new(move |ctx| {
            let name = ctx.bus_name.clone().unwrap_or_default();
            let env = if name == "uri-claude" {
                vec![
                    (
                        "FAKE_ACP_RAW_NEW".into(),
                        serde_json::json!({
                            "sessionId": "K-uri",
                            "configOptions": [{
                                "id": "effort",
                                "name": "Effort",
                                "type": "select",
                                "currentValue": "low",
                                "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]
                            }]
                        })
                        .to_string(),
                    ),
                    ("FAKE_ACP_SETTER_ERROR_CODE".into(), "-32002".into()),
                    ("FAKE_ACP_SETTER_ERROR".into(), "Resource not found".into()),
                    (
                        "FAKE_ACP_SETTER_ERROR_DATA".into(),
                        serde_json::json!({"uri": "file:///missing.txt"}).to_string(),
                    ),
                    ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32002".into()),
                    (
                        "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
                        "Resource not found".into(),
                    ),
                    (
                        "FAKE_ACP_PROMPT_ERROR_DATA".into(),
                        serde_json::json!({"uri": "file:///missing.txt"}).to_string(),
                    ),
                    (
                        "FAKE_ACP_PROMPT_ERROR_ONCE".into(),
                        uri_marker.to_string_lossy().into_owned(),
                    ),
                ]
            } else {
                vec![
                    (
                        "FAKE_ACP_RAW_NEW".into(),
                        serde_json::json!({"sessionId": "K-generic"}).to_string(),
                    ),
                    ("FAKE_ACP_PROMPT_ERROR_CODE".into(), "-32603".into()),
                    (
                        "FAKE_ACP_PROMPT_ERROR_MESSAGE".into(),
                        "Resource not found".into(),
                    ),
                    (
                        "FAKE_ACP_PROMPT_ERROR_ONCE".into(),
                        generic_marker.to_string_lossy().into_owned(),
                    ),
                ]
            };
            let cmd = HarnessCommand {
                program: FAKE_ACP_MODEL_FIXTURE_BIN.into(),
                args: vec![],
                cwd: ctx.cwd.clone(),
                env,
            };
            let adapter = Arc::new(ClaudeAdapter::with_command_and_context(cmd, ctx));
            spawned_factory
                .lock()
                .unwrap()
                .entry(name)
                .or_default()
                .push(adapter.clone());
            adapter as Arc<dyn Adapter>
        }),
    );

    let mut config = Config::default();
    config.revive_on_startup = false;
    let state = AppState::wire_pty_with_registry(store.clone(), &config, registry);
    state.wait_for_runtime_identity_ready().await.unwrap();

    // 1. Non-session -32002 ResourceNotFound with data.uri (via config setter AND via prompt)
    //    must keep the session alive, preserve it as AlreadyLive on revive, and admit the next turn.
    let uri_launch = state
        .launch_agent(
            SpawnRequest {
                kind: hid("claude"),
                name: Some("uri-claude".into()),
                identity_policy: None,
                cwd: Some(cwd_str.clone()),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    let sid_uri = uri_launch.session_id;
    let pid_uri = spawned_by_name.lock().unwrap()["uri-claude"][0]
        .runtime_process_ids()
        .unwrap()
        .os_pid;

    let setter_err = state
        .agent
        .acp_call(
            &sid_uri,
            "session/set_config_option",
            serde_json::json!({"sessionId": sid_uri.0, "configId": "effort", "value": "high"}),
        )
        .await
        .unwrap_err();
    assert_eq!(setter_err.code, -32002);
    assert_eq!(state.agent.is_harness_alive(&sid_uri), Some(true));

    state
        .agent
        .inject_turn(&sid_uri, &acp_dm_batch("uri-prompt-error"))
        .await
        .expect_err("first prompt must surface injected data.uri error");
    assert_eq!(state.agent.is_harness_alive(&sid_uri), Some(true));
    assert!(spawned_by_name.lock().unwrap()["uri-claude"][0].is_alive());

    let uri_revive = explicit_acp_revive_response(&state, &sid_uri).await;
    assert!(
        uri_revive.error.is_none(),
        "healthy session after data.uri error must return AlreadyLive, got: {:?}",
        uri_revive.error
    );
    assert_eq!(spawned_by_name.lock().unwrap()["uri-claude"].len(), 1);
    assert!(runtime_process_ids_for_pid(pid_uri).is_some());
    assert_eq!(
        spawned_by_name.lock().unwrap()["uri-claude"][0]
            .acp_session_id()
            .await
            .as_deref(),
        Some("K-uri")
    );
    state
        .agent
        .inject_turn(&sid_uri, &acp_dm_batch("post-uri-error"))
        .await
        .expect("subsequent turn must succeed on the preserved live session");

    // 2. Generic -32603 "Resource not found" without session attribution must also preserve
    //    liveness, return AlreadyLive on revive without teardown, and admit the next turn.
    let gen_launch = state
        .launch_agent(
            SpawnRequest {
                kind: hid("claude"),
                name: Some("generic-claude".into()),
                identity_policy: None,
                cwd: Some(cwd_str),
                project: Some("default".into()),
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: true,
                backend: Some("acp".into()),
            },
            "default",
            None,
        )
        .await
        .unwrap();
    let sid_gen = gen_launch.session_id;
    let pid_gen = spawned_by_name.lock().unwrap()["generic-claude"][0]
        .runtime_process_ids()
        .unwrap()
        .os_pid;

    state
        .agent
        .inject_turn(&sid_gen, &acp_dm_batch("generic-prompt-error"))
        .await
        .expect_err("first prompt must surface injected generic -32603 error");
    assert_eq!(state.agent.is_harness_alive(&sid_gen), Some(true));
    assert!(spawned_by_name.lock().unwrap()["generic-claude"][0].is_alive());

    let gen_revive = explicit_acp_revive_response(&state, &sid_gen).await;
    assert!(
        gen_revive.error.is_none(),
        "healthy session after generic Resource not found must return AlreadyLive, got: {:?}",
        gen_revive.error
    );
    assert_eq!(spawned_by_name.lock().unwrap()["generic-claude"].len(), 1);
    assert!(runtime_process_ids_for_pid(pid_gen).is_some());
    assert_eq!(
        spawned_by_name.lock().unwrap()["generic-claude"][0]
            .acp_session_id()
            .await
            .as_deref(),
        Some("K-generic")
    );
    state
        .agent
        .inject_turn(&sid_gen, &acp_dm_batch("post-generic-error"))
        .await
        .expect("subsequent turn must succeed on the preserved live session");

    state.shutdown_startup_revive_coordinator().await;
    state.teardown_owned_transports_for_shutdown().await;
    state
        .freeze_background_presence_writers_for_shutdown()
        .await;
}
