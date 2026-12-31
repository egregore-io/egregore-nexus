//! Integration controls for T-657 Part 2:
//! 1. Reachable live v1 mux-host viewer + live upstream Codex app-server -> adopts BOTH without spawning a second mux-host or codex app-server.
//! 2. Reachable live v1 mux-host viewer + missing upstream Codex app-server (Timber's scenario) -> BOTH explicit resume (`ExplicitOperatorResume`) and `startup_revive` hold with `mux_owner_missing_upstream` before attempt accounting (`attempts == 0`), never fork, never mark `online`/Ready, never auto-stop the live v1 host, and enter `Health::Capped` (`next_retry_at_ms == None`).
//! 3. Unknown / unverified live mux-host ownership (corrupt manifest / auth mismatch) -> BOTH explicit resume and `startup_revive` hold with `mux_owner_unverified` before attempt accounting (`attempts == 0`), preserve the on-disk manifest, never auto-stop or fork.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::AppState;
use nexus_common::{now, Config};
use nexus_contracts::{Caller, HarnessId, RuntimeSupervisionState, SessionId, SpawnRequest, Tier};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_harness_codex::{BridgeLaunchOptions, CodexAppServer, CodexBridge, SupervisorOpts};
use nexus_mux::transport::MuxListener;
use nexus_mux::{
    manifest_path, mux_socket_path, read_client_frame, read_manifest, write_legacy_host_frame,
    write_manifest, ClientFrame, ClientRole, HostFrame, MuxManifest, DEFAULT_COLS, DEFAULT_ROWS,
    LEGACY_PROTOCOL_VERSION,
};
use nexus_pty::systemd_scope::NO_SYSTEMD_SCOPE_ENV;
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, IdentitySessions, NewAgent, NewAgentRuntime,
    NewIdentitySession, NewSession, Sessions, StartupReviveCandidateState,
};
use nexus_store::{DaemonStore, Store};

const FAKE_BIN: &str = env!("CARGO_BIN_EXE_nexus_fake_codex_app_server");
const THREAD_ID: &str = "fake-thread";
const AGENT_ID: &str = "a_t657_v1";
const AGENT_NAME: &str = "t657-v1-agent";
const PROJECT: &str = "proj";

fn fast_config(revive_on_startup: bool) -> Config {
    let mut c = Config::default();
    c.revive_on_startup = revive_on_startup;
    c.revive_max_concurrency = 2;
    c.revive_max_attempts = 3;
    c.revive_base_backoff_ms = 100;
    c.revive_max_backoff_ms = 300;
    c.revive_attempt_timeout_ms = 5_000;
    c.revive_crash_loop_window_ms = 1_000;
    c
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

struct MockLegacyViewer {
    stop_tx: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    killed: Arc<AtomicBool>,
    daemon_connections: Arc<AtomicUsize>,
    observer_connections: Arc<AtomicUsize>,
}

impl MockLegacyViewer {
    async fn start(socket_path: &str, session_id: &str, expected_token: &str) -> Self {
        let mut listener = MuxListener::bind(socket_path).expect("bind mock v1 mux socket");
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let killed = Arc::new(AtomicBool::new(false));
        let daemon_connections = Arc::new(AtomicUsize::new(0));
        let observer_connections = Arc::new(AtomicUsize::new(0));

        let sid = session_id.to_owned();
        let tok = expected_token.to_owned();
        let killed_bg = killed.clone();
        let daemon_bg = daemon_connections.clone();
        let observer_bg = observer_connections.clone();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.changed() => {
                        if *stop_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok(stream) = accepted else {
                            break;
                        };
                        let sid = sid.clone();
                        let tok = tok.clone();
                        let killed_conn = killed_bg.clone();
                        let daemon_conn = daemon_bg.clone();
                        let observer_conn = observer_bg.clone();
                        tokio::spawn(async move {
                            let (mut r, mut w) = tokio::io::split(stream);
                            let Ok(ClientFrame::Auth { token, role, .. }) =
                                read_client_frame(&mut r).await
                            else {
                                return;
                            };
                            if token != tok {
                                let _ = write_legacy_host_frame(
                                    &mut w,
                                    &HostFrame::Error("unauthorized".into()),
                                )
                                .await;
                                return;
                            }
                            match role {
                                ClientRole::Daemon => {
                                    daemon_conn.fetch_add(1, Ordering::SeqCst);
                                }
                                ClientRole::Observer => {
                                    observer_conn.fetch_add(1, Ordering::SeqCst);
                                }
                                ClientRole::Driver => {}
                            }
                            let _ = write_legacy_host_frame(
                                &mut w,
                                &HostFrame::Hello {
                                    session_id: sid,
                                    protocol_version: LEGACY_PROTOCOL_VERSION,
                                    cols: DEFAULT_COLS,
                                    rows: DEFAULT_ROWS,
                                    child_pid: Some(std::process::id()),
                                    child_alive: true,
                                },
                            )
                            .await;
                            let _ = write_legacy_host_frame(
                                &mut w,
                                &HostFrame::Snapshot {
                                    seq: 1,
                                    viewer_input_seq: 0,
                                    viewer_key_seq: 0,
                                    cols: DEFAULT_COLS,
                                    rows: DEFAULT_ROWS,
                                    bytes: b"V1_VIEWER_LIVE\r\n".to_vec(),
                                },
                            )
                            .await;
                            while let Ok(frame) = read_client_frame(&mut r).await {
                                match frame {
                                    ClientFrame::Kill => {
                                        killed_conn.store(true, Ordering::SeqCst);
                                        let _ = write_legacy_host_frame(
                                            &mut w,
                                            &HostFrame::Exit { exit_code: Some(0) },
                                        )
                                        .await;
                                        break;
                                    }
                                    ClientFrame::Ping => {
                                        let _ = write_legacy_host_frame(&mut w, &HostFrame::Pong).await;
                                    }
                                    _ => {}
                                }
                            }
                        });
                    }
                }
            }
        });

        Self {
            stop_tx,
            task,
            killed,
            daemon_connections,
            observer_connections,
        }
    }

    async fn shutdown(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.task.await;
    }
}

fn write_legacy_manifest(
    nexus_home: &Path,
    sid: &SessionId,
    socket_path: &str,
    token: &str,
) -> MuxManifest {
    let manifest = MuxManifest {
        session_id: sid.0.clone(),
        pid: std::process::id(),
        child_pid: Some(std::process::id()),
        scope_unit: Some("nexus-mux-v1-test.scope".to_owned()),
        socket_path: socket_path.to_owned(),
        token: token.to_owned(),
        protocol_version: LEGACY_PROTOCOL_VERSION,
        cols: DEFAULT_COLS,
        rows: DEFAULT_ROWS,
        created_at_ms: 1,
        host_exe: None,
        host_version: None,
    };
    write_manifest(nexus_home, &manifest).unwrap();
    manifest
}

async fn seed_codex_runtime(
    store: &Arc<Store>,
    sid: &SessionId,
    work: &Path,
    codex_home: &Path,
    codex_sock: &Path,
    active: bool,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: AGENT_ID.into(),
            project: PROJECT.into(),
            name: Some(AGENT_NAME.into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let presence = if active { "online" } else { "offline" };
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: AGENT_ID.into(),
            harness: "codex".into(),
            transport: Some("codex-appserver".into()),
            cwd: Some(work.to_string_lossy().into_owned()),
            presence: Some(presence.into()),
            active,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: sid.clone(),
            kind: "agent".into(),
            name: Some(AGENT_NAME.into()),
            project: PROJECT.into(),
            client_key: Some(format!("ck_{}", sid.0)),
            agent: Some("codex".into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some(THREAD_ID.into()),
            cwd: Some(work.to_string_lossy().into_owned()),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(sid, AGENT_ID)
        .await
        .unwrap();
    if store.has_split_authority() {
        IdentitySessions::new(store)
            .upsert(NewIdentitySession {
                runtime_id: sid.0.clone(),
                agent_id: AGENT_ID.into(),
                project: PROJECT.into(),
                harness: "codex".into(),
                mode: "headed".into(),
                backend: Some("mux".into()),
                cwd: Some(work.to_string_lossy().into_owned()),
                native_resume_key: Some(THREAD_ID.into()),
                client_key: Some(format!("ck_{}", sid.0)),
            })
            .await
            .unwrap();
    }
    let repo = CodexRuntimeStateRepo::new(store);
    repo.upsert_launch(CodexRuntimeLaunch {
        runtime_id: sid.clone(),
        codex_thread_id: Some(THREAD_ID.into()),
        codex_home: codex_home.to_path_buf(),
        app_server_sock: codex_sock.to_path_buf(),
        app_server_pid: match CodexAppServer::recorded_process_status(codex_sock) {
            nexus_harness_codex::RecordedProcessStatus::Alive(ids) => Some(ids.os_pid),
            _ => None,
        },
        mcp_sidecar_pids_json: None,
        app_server_adopted: false,
    })
    .await
    .unwrap();
    repo.set_thread(sid, THREAD_ID, None).await.unwrap();
    if active {
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap();
    } else {
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active = 0, presence = 'offline' WHERE runtime_id = ?1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap();
    }
}

fn install_codex_fork_trap(bin: &Path, fork_log: &Path) {
    let codex_bin = bin.join("codex");
    std::fs::write(
        &codex_bin,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 1\n",
            fork_log.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&codex_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn spawn_child_case(test_name: &str, case: &str) {
    const ENV_ROOT: &str = "NEXUS_CODEX_OWNER_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_OWNER_TEST_CASE";
    if std::env::var_os(ENV_ROOT).is_some() {
        return;
    }
    let root = tempfile::Builder::new().prefix("nx-owner-").tempdir_in("/tmp").unwrap();
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut command = if cfg!(target_os = "linux") {
        // Exercise the same owner signing policy as production, even for
        // competing callers that reach the publication fence after boot.
        let mut cmd = std::process::Command::new("dbus-run-session");
        cmd.args(["--", "/bin/sh", "-euc", r#"
            mkdir -p -m 700 "$HOME" "$TMPDIR" "$XDG_RUNTIME_DIR"
            openssl rand -hex 32 | gnome-keyring-daemon --unlock --components=secrets >/dev/null
            test "$(busctl --user get-property org.freedesktop.secrets /org/freedesktop/secrets/aliases/default org.freedesktop.Secret.Collection Locked)" = "b false"
            exec "$@"
        "#, "sh"]).arg(exe);
        cmd
    } else {
        std::process::Command::new(exe)
    };
    let output = command
        .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
        .env_clear()
        .env("XDG_RUNTIME_DIR", root.path().join("run"))
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .env("HOME", root.path().join("home"))
        .env("CODEX_HOME", root.path().join("home/.codex"))
        .env("NEXUS_HOME", root.path().join("nexus-home"))
        .env("TMPDIR", root.path().join("tmp"))
        .env("NEXUS_NO_AUTOSTART", "1")
        .env("NEXUS_E2E_BIN", env!("CARGO_BIN_EXE_nexus"))
        .env(NO_SYSTEMD_SCOPE_ENV, "1")
        .env(ENV_ROOT, root.path())
        .env(ENV_CASE, case)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{test_name} ({case}) failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn codex_legacy_live_viewer_with_live_upstream_adopts_both_without_spawning_second_host() {
    const ENV_ROOT: &str = "NEXUS_CODEX_OWNER_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "codex_legacy_live_viewer_with_live_upstream_adopts_both_without_spawning_second_host",
            "adopt_both",
        );
        return;
    };

    let bin = root.join("bin");
    let tmp = root.join("tmp");
    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nexus-home");
    for d in [&bin, &tmp, &work, &home, &codex_home, &nexus_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    let rollout_dir = codex_home.join("sessions/2026/11");
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join("rollout-resume.jsonl"),
        "{\"type\":\"session_meta\",\"payload\":{\"id\":\"fake-thread\"}}\n",
    )
    .unwrap();

    let fork_log = root.join("codex-fork.log");
    install_codex_fork_trap(&bin, &fork_log);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_t657_adopt_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();

        let upstream = CodexAppServer::start(SupervisorOpts {
            codex_exe: FAKE_BIN.into(),
            session_dir: session_dir.clone(),
            codex_home: Some(codex_home.clone()),
            model: None,
            bus_mcp: None,
            mcp_hub: None,
            cwd: Some(work.clone()),
            env: Vec::new(),
        })
        .await
        .expect("start live fake upstream codex app-server");
        let codex_sock = upstream.socket().to_path_buf();

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let token = "tok-v1-adopt-both";
        let viewer = MockLegacyViewer::start(&mux_sock, &sid.0, token).await;
        let orig_manifest = write_legacy_manifest(&nexus_home, &sid, &mux_sock, token);

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_codex_runtime(&store, &sid, &work, &codex_home, &codex_sock, false).await;

        let state = AppState::wire_pty(store.clone(), &fast_config(false));
        state.wait_for_runtime_identity_ready().await.unwrap();

        let resp = state
            .launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("codex").unwrap(),
                    name: Some(AGENT_NAME.into()),
                    identity_policy: None,
                    cwd: Some(work.to_string_lossy().into_owned()),
                    project: Some(PROJECT.into()),
                    role: None,
                    initial_prompt: None,
                    resume: Some(THREAD_ID.into()),
                    harness_args: vec![],
                    headless: false,
                    backend: Some("pty".into()),
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                    return_when_starting: false,
                },
                PROJECT,
                None,
            )
            .await
            .expect("explicit resume must adopt both live upstream app-server and live v1 viewer");
        assert_eq!(resp.session_id, sid);

        assert!(
            !fork_log.exists(),
            "ReviveRoute::CodexAppServer must NOT spawn a new codex app-server when upstream is live"
        );
        assert!(
            viewer.observer_connections.load(Ordering::SeqCst) >= 1,
            "probe_canonical_owner must inspect the live v1 viewer as Observer"
        );
        assert_eq!(
            viewer.daemon_connections.load(Ordering::SeqCst),
            1,
            "live v1 viewer must be adopted once as Daemon without spawning a second mux-host"
        );
        assert!(
            !viewer.killed.load(Ordering::SeqCst),
            "adopted live v1 viewer must stay alive after resume"
        );
        assert_eq!(
            read_manifest(&nexus_home, &sid.0).unwrap(),
            Some(orig_manifest),
            "live v1 manifest must be preserved without replacing the host"
        );

        let sup = state.pty_supervisor().unwrap();
        assert!(sup.codex_transport().is_bound(&sid));
        assert_eq!(sup.pty_backend_kind(&sid), Some("mux"));

        state.teardown_owned_transports_for_shutdown().await;
        assert!(
            viewer.killed.load(Ordering::SeqCst),
            "clean daemon shutdown for codex-appserver must stop the companion viewer even when adopted"
        );
        viewer.shutdown().await;
        upstream.shutdown().await;
    });
}

#[test]
fn codex_legacy_live_viewer_with_missing_upstream_holds_explicit_and_startup_revive_without_fork_or_ready() {
    const ENV_ROOT: &str = "NEXUS_CODEX_OWNER_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_OWNER_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        for case in ["explicit", "startup_revive"] {
            spawn_child_case(
                "codex_legacy_live_viewer_with_missing_upstream_holds_explicit_and_startup_revive_without_fork_or_ready",
                case,
            );
        }
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();

    let bin = root.join("bin");
    let tmp = root.join("tmp");
    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nexus-home");
    for d in [&bin, &tmp, &work, &home, &codex_home, &nexus_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    let fork_log = root.join("codex-fork.log");
    install_codex_fork_trap(&bin, &fork_log);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_t657_missing_up_{case}_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let missing_codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);
        assert!(!missing_codex_sock.exists());

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let token = "tok-v1-missing-upstream";
        let viewer = MockLegacyViewer::start(&mux_sock, &sid.0, token).await;
        let orig_manifest = write_legacy_manifest(&nexus_home, &sid, &mux_sock, token);

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let active = case == "startup_revive";
        seed_codex_runtime(&store, &sid, &work, &codex_home, &missing_codex_sock, active).await;

        if case == "explicit" {
            let state = AppState::wire_pty(store.clone(), &fast_config(false));
            state.wait_for_runtime_identity_ready().await.unwrap();

            let err = state
                .launch_agent(
                    SpawnRequest {
                        kind: HarnessId::new("codex").unwrap(),
                        name: Some(AGENT_NAME.into()),
                        identity_policy: None,
                        cwd: Some(work.to_string_lossy().into_owned()),
                        project: Some(PROJECT.into()),
                        role: None,
                        initial_prompt: None,
                        resume: Some(THREAD_ID.into()),
                        harness_args: vec![],
                        headless: false,
                        backend: Some("pty".into()),
                        auto_reply: None,
                        launch_config: None,
                        model: None,
                        effort: None,
                        return_when_starting: false,
                    },
                    PROJECT,
                    None,
                )
                .await
                .expect_err("explicit resume must hold when v1 viewer is live and upstream codex.sock is missing");
            assert!(
                err.message.contains("absent or unreachable") && err.message.contains("codex.sock"),
                "unexpected hold error message: {}",
                err.message
            );
            assert!(
                DaemonState::new(&store)
                    .startup_revive_state()
                    .await
                    .unwrap()
                    .is_none_or(|p| p.candidates.iter().all(|c| c.attempts == 0)),
                "explicit resume hold must not charge supervision attempts"
            );
            state.teardown_owned_transports_for_shutdown().await;
        } else {
            DaemonState::new(&store)
                .set_boot_epoch("boot_t657_missing_up", now())
                .await
                .unwrap();
            let state = AppState::wire_pty(store.clone(), &fast_config(true));
            state.wait_for_runtime_identity_ready().await.unwrap();

            wait_for(Duration::from_secs(5), || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.failed == 1)
            })
            .await;

            let plan = DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .expect("startup_revive_state present");
            let cand = plan
                .candidates
                .iter()
                .find(|c| c.runtime_id == sid.0)
                .expect("candidate present");
            assert_eq!(cand.state, StartupReviveCandidateState::Failed);
            assert_eq!(
                cand.reason_code.as_deref(),
                Some("mux_owner_missing_upstream")
            );
            assert_eq!(
                cand.attempts, 0,
                "mux_owner_missing_upstream hold must occur BEFORE attempt accounting"
            );
            let sup_report = &cand.supervision.as_ref().expect("supervision report").report;
            assert_eq!(sup_report.state, RuntimeSupervisionState::Capped);
            assert_eq!(
                sup_report.next_retry_at_ms, None,
                "supervision must enter Capped with no next_retry_at_ms to stop respawn loop"
            );

            let rt_row = AgentRuntimes::new(&store)
                .find_by_runtime_id(&sid.0)
                .await
                .unwrap()
                .unwrap();
            assert!(!rt_row.active);
            assert_ne!(rt_row.presence.as_deref(), Some("online"));

            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }

        let sess_row = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(sess_row.presence.as_deref(), Some("online"));
        assert!(!fork_log.exists(), "must NEVER fork codex app-server");
        assert!(
            viewer.observer_connections.load(Ordering::SeqCst) >= 1,
            "probe_canonical_owner must probe the live v1 viewer as Observer"
        );
        assert_eq!(
            viewer.daemon_connections.load(Ordering::SeqCst),
            0,
            "must NEVER adopt or fork against missing upstream"
        );
        assert!(
            !viewer.killed.load(Ordering::SeqCst),
            "must NEVER auto-stop the live v1 viewer"
        );
        assert_eq!(
            read_manifest(&nexus_home, &sid.0).unwrap(),
            Some(orig_manifest),
            "live v1 manifest must stay intact"
        );
        viewer.shutdown().await;
    });
}

#[test]
fn codex_unverified_live_mux_owner_holds_explicit_and_startup_revive_and_preserves_manifest() {
    const ENV_ROOT: &str = "NEXUS_CODEX_OWNER_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_OWNER_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        for case in [
            "explicit_corrupt_manifest",
            "explicit_auth_mismatch",
            "startup_revive_corrupt_manifest",
            "startup_revive_auth_mismatch",
        ] {
            spawn_child_case(
                "codex_unverified_live_mux_owner_holds_explicit_and_startup_revive_and_preserves_manifest",
                case,
            );
        }
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();
    let is_startup = case.starts_with("startup_revive_");
    let is_corrupt = case.ends_with("corrupt_manifest");

    let bin = root.join("bin");
    let tmp = root.join("tmp");
    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nexus-home");
    for d in [&bin, &tmp, &work, &home, &codex_home, &nexus_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    let fork_log = root.join("codex-fork.log");
    install_codex_fork_trap(&bin, &fork_log);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_t657_unverified_{case}_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let viewer = MockLegacyViewer::start(&mux_sock, &sid.0, "actual-owner-token").await;

        let mpath = manifest_path(&nexus_home, &sid.0);
        let expected_manifest_bytes = if is_corrupt {
            std::fs::create_dir_all(mpath.parent().unwrap()).unwrap();
            let raw = b"{corrupt-manifest-bytes".to_vec();
            std::fs::write(&mpath, &raw).unwrap();
            raw
        } else {
            write_legacy_manifest(&nexus_home, &sid, &mux_sock, "wrong-token");
            std::fs::read(&mpath).unwrap()
        };

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_codex_runtime(&store, &sid, &work, &codex_home, &codex_sock, is_startup).await;

        if !is_startup {
            let state = AppState::wire_pty(store.clone(), &fast_config(false));
            state.wait_for_runtime_identity_ready().await.unwrap();

            let err = state
                .launch_agent(
                    SpawnRequest {
                        kind: HarnessId::new("codex").unwrap(),
                        name: Some(AGENT_NAME.into()),
                        identity_policy: None,
                        cwd: Some(work.to_string_lossy().into_owned()),
                        project: Some(PROJECT.into()),
                        role: None,
                        initial_prompt: None,
                        resume: Some(THREAD_ID.into()),
                        harness_args: vec![],
                        headless: false,
                        backend: Some("pty".into()),
                        auto_reply: None,
                        launch_config: None,
                        model: None,
                        effort: None,
                        return_when_starting: false,
                    },
                    PROJECT,
                    None,
                )
                .await
                .expect_err("explicit resume must hold on unverified live mux owner");
            assert!(
                err.message.contains("unverified live owner"),
                "unexpected error message: {}",
                err.message
            );
            assert!(
                DaemonState::new(&store)
                    .startup_revive_state()
                    .await
                    .unwrap()
                    .is_none_or(|p| p.candidates.iter().all(|c| c.attempts == 0)),
                "explicit resume hold must not charge supervision attempts"
            );
            state.teardown_owned_transports_for_shutdown().await;
        } else {
            DaemonState::new(&store)
                .set_boot_epoch("boot_t657_unverified", now())
                .await
                .unwrap();
            let state = AppState::wire_pty(store.clone(), &fast_config(true));
            state.wait_for_runtime_identity_ready().await.unwrap();

            wait_for(Duration::from_secs(5), || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.failed == 1)
            })
            .await;

            let plan = DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .expect("startup_revive_state present");
            let cand = plan
                .candidates
                .iter()
                .find(|c| c.runtime_id == sid.0)
                .expect("candidate present");
            assert_eq!(cand.state, StartupReviveCandidateState::Failed);
            assert_eq!(cand.reason_code.as_deref(), Some("mux_owner_unverified"));
            assert_eq!(
                cand.attempts, 0,
                "mux_owner_unverified hold must occur BEFORE attempt accounting"
            );
            let sup_report = &cand.supervision.as_ref().expect("supervision report").report;
            assert_eq!(sup_report.state, RuntimeSupervisionState::Capped);
            assert_eq!(sup_report.next_retry_at_ms, None);

            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
        }

        assert_eq!(
            std::fs::read(&mpath).unwrap(),
            expected_manifest_bytes,
            "on-disk manifest MUST be preserved when live socket owner is unverified"
        );
        assert!(!fork_log.exists(), "must NEVER fork codex app-server");
        assert_eq!(viewer.daemon_connections.load(Ordering::SeqCst), 0);
        assert!(
            !viewer.killed.load(Ordering::SeqCst),
            "must NEVER auto-stop an unverified live mux owner"
        );
        let sess_row = Sessions::new(&store)
            .find_by_session_id(&sid)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(sess_row.presence.as_deref(), Some("online"));

        viewer.shutdown().await;
    });
}

fn admin_caller(project: &str) -> Caller {
    Caller {
        session: SessionId("s_admin_t657".into()),
        agent_id: None,
        name: "operator".into(),
        tier: Tier::Admin,
        project: project.into(),
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

#[test]
fn codex_adopt_only_refuses_to_fork_when_upstream_disappears_after_probe() {
    const ENV_ROOT: &str = "NEXUS_CODEX_OWNER_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "codex_adopt_only_refuses_to_fork_when_upstream_disappears_after_probe",
            "adopt_only_upstream_lost",
        );
        return;
    };

    let bin = root.join("bin");
    let tmp = root.join("tmp");
    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nexus-home");
    for d in [&bin, &tmp, &work, &home, &codex_home, &nexus_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    let rollout_dir = codex_home.join("sessions/2026/11");
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join("rollout-resume.jsonl"),
        "{\"type\":\"session_meta\",\"payload\":{\"id\":\"fake-thread\"}}\n",
    )
    .unwrap();

    let fork_log = root.join("codex-fork.log");
    install_codex_fork_trap(&bin, &fork_log);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_t657_adopt_only_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();

        let upstream = CodexAppServer::start(SupervisorOpts {
            codex_exe: FAKE_BIN.into(),
            session_dir: session_dir.clone(),
            codex_home: Some(codex_home.clone()),
            model: None,
            bus_mcp: None,
            mcp_hub: None,
            cwd: Some(work.clone()),
            env: Vec::new(),
        })
        .await
        .expect("start live fake upstream codex app-server");
        let codex_sock = upstream.socket().to_path_buf();
        assert_eq!(
            CodexAppServer::probe_existing_socket(&codex_sock)
                .await
                .unwrap(),
            true
        );

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let token = "tok-v1-adopt-only";
        let viewer = MockLegacyViewer::start(&mux_sock, &sid.0, token).await;
        let orig_manifest = write_legacy_manifest(&nexus_home, &sid, &mux_sock, token);

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_codex_runtime(&store, &sid, &work, &codex_home, &codex_sock, false).await;

        let state = AppState::wire_pty(store.clone(), &fast_config(false));
        state.wait_for_runtime_identity_ready().await.unwrap();

        // Simulate TOCTOU loss: probe succeeded, then upstream shut down before adopt-only open.
        upstream.shutdown().await;
        assert_eq!(
            CodexAppServer::probe_existing_socket(&codex_sock)
                .await
                .unwrap(),
            false
        );

        let opts = SupervisorOpts {
            codex_exe: bin.join("codex").to_string_lossy().into_owned(),
            session_dir: session_dir.clone(),
            codex_home: Some(codex_home.clone()),
            model: None,
            bus_mcp: None,
            mcp_hub: None,
            cwd: Some(work.clone()),
            env: Vec::new(),
        };
        assert!(
            CodexAppServer::adopt_existing_only(&opts)
                .await
                .unwrap()
                .is_none(),
            "adopt_existing_only must return Ok(None) without spawning replacement codex"
        );

        let bridge = CodexBridge::new();
        let mut bo = BridgeLaunchOptions::default();
        bo.known_thread_id = Some(THREAD_ID.into());
        assert!(
            bridge
                .adopt_unpublished_revive_with_timeout_base(
                    opts,
                    Arc::new(state.ws.clone()),
                    bo,
                    Duration::from_secs(2),
                )
                .await
                .unwrap()
                .is_none(),
            "adopt_unpublished_revive_with_timeout_base must return Ok(None) without spawning"
        );

        let sup = state.pty_supervisor().unwrap();
        let err = sup
            .adopt_unpublished_codex_appserver_for_test(
                &sid,
                AGENT_ID,
                Some(AGENT_NAME),
                PROJECT,
                &format!("ck_{}", sid.0),
                &work.to_string_lossy(),
                Arc::new(state.ws.clone()),
                &nexus_home.to_string_lossy(),
                THREAD_ID.into(),
                vec![codex_home.clone()],
                Duration::from_secs(2),
            )
            .await
            .expect_err("adopt-only PtySupervisor path must refuse with HostAlreadyRunning");
        assert!(
            matches!(err, nexus_pty::PtyError::HostAlreadyRunning(_)),
            "expected PtyError::HostAlreadyRunning, got {err:?}"
        );

        assert!(
            !fork_log.exists(),
            "adopt-only path must NEVER fork/start a replacement codex app-server"
        );
        assert!(
            !viewer.killed.load(Ordering::SeqCst),
            "existing mock v1 viewer must NOT be killed"
        );
        assert_eq!(
            viewer.daemon_connections.load(Ordering::SeqCst),
            0,
            "existing mock v1 viewer must not be connected as Daemon when upstream is gone"
        );
        assert_eq!(
            read_manifest(&nexus_home, &sid.0).unwrap(),
            Some(orig_manifest),
            "existing v1 manifest must stay untouched"
        );

        state.teardown_owned_transports_for_shutdown().await;
        viewer.shutdown().await;
    });
}

#[test]
fn boot_codex_adoption_fences_stop_competing_binding_and_shutdown_races() {
    const ENV_ROOT: &str = "NEXUS_CODEX_OWNER_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_OWNER_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        for case in [
            "operator_stop",
            "competing_binding",
            "daemon_shutdown",
            "pre_open_spawn_serialization",
            "final_lease_cancel",
        ] {
            spawn_child_case(
                "boot_codex_adoption_fences_stop_competing_binding_and_shutdown_races",
                case,
            );
        }
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();

    let bin = root.join("bin");
    let tmp = root.join("tmp");
    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nexus-home");
    for d in [&bin, &tmp, &work, &home, &codex_home, &nexus_home] {
        std::fs::create_dir_all(d).unwrap();
    }
    let rollout_dir = codex_home.join("sessions/2026/11");
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join("rollout-resume.jsonl"),
        "{\"type\":\"session_meta\",\"payload\":{\"id\":\"fake-thread\"}}\n",
    )
    .unwrap();

    let fork_log = root.join("codex-fork.log");
    install_codex_fork_trap(&bin, &fork_log);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        // Keep the Unix socket path well under Linux's 108-byte sun_path limit; each case runs in
        // its own isolated tempdir + child PID.
        let sid = SessionId(format!("s_t657_r2_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();

        let upstream = CodexAppServer::start(SupervisorOpts {
            codex_exe: FAKE_BIN.into(),
            session_dir: session_dir.clone(),
            codex_home: Some(codex_home.clone()),
            model: None,
            bus_mcp: None,
            mcp_hub: None,
            cwd: Some(work.clone()),
            env: Vec::new(),
        })
        .await
        .expect("start live fake upstream codex app-server");
        let codex_sock = upstream.socket().to_path_buf();

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let token = "tok-v1-boot-race";
        let viewer = MockLegacyViewer::start(&mux_sock, &sid.0, token).await;
        let orig_manifest = write_legacy_manifest(&nexus_home, &sid, &mux_sock, token);

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        // Seed inactive while AppState wires so initial boot adoption completes before the paused race.
        seed_codex_runtime(&store, &sid, &work, &codex_home, &codex_sock, false).await;

        let state = AppState::wire_pty(store.clone(), &fast_config(false));
        state.hold_automatic_supervision_for_test().await.unwrap();

        state.ensure_signed_session_mint(
            &sid.0, AGENT_ID, "codex", &format!("ck_{}", sid.0),
            Some(nexus_store::repos::MintReason::Launch),
        ).await.unwrap();

        // Mark runtime active as it would be at boot after an unclean restart.
        store
            .identity_conn()
            .execute(
                "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
                libsql::params![sid.0.as_str()],
            )
            .await
            .unwrap();

        let sup = state.pty_supervisor().unwrap();
        if case == "pre_open_spawn_serialization" {
            let (fg_entered_tx, fg_entered_rx) = tokio::sync::oneshot::channel();
            let (fg_release_tx, fg_release_rx) = tokio::sync::oneshot::channel();
            let state_fg = state.clone();
            let sid_fg = sid.clone();
            let fg_task = tokio::spawn(async move {
                state_fg
                    .hold_revive_spawn_and_arm_cancel_for_test(
                        Some(AGENT_ID),
                        &sid_fg,
                        fg_entered_tx,
                        fg_release_rx,
                    )
                    .await
            });
            fg_entered_rx
                .await
                .expect("foreground spawn holder acquired spawn permit and armed cancel");

            let (entered_tx, mut entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let state_bg = state.clone();
            let adopt_task = tokio::spawn(async move {
                state_bg
                    .adopt_active_codex_appserver_runtimes_paused_for_test(entered_tx, release_rx)
                    .await;
            });

            // Boot adoption MUST block on acquire_spawn before opening or calling arm_attempt_cancel.
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(
                entered_rx.try_recv().is_err(),
                "boot adoption must wait on acquire_spawn while foreground resume holds spawn permit"
            );
            assert_eq!(
                viewer.daemon_connections.load(Ordering::SeqCst),
                0,
                "boot adoption must not open viewer while foreground holds spawn permit"
            );

            let _ = fg_release_tx.send(());
            let fg_cancelled = fg_task.await.unwrap();
            assert!(
                !fg_cancelled,
                "boot adoption must NEVER cancel foreground resume's armed attempt token"
            );

            // Once foreground releases spawn, boot adoption may proceed cleanly when released.
            entered_rx
                .await
                .expect("boot adoption unblocked after foreground released spawn");
            let _ = release_tx.send(());
            adopt_task.await.unwrap();
            assert!(sup.codex_transport().is_bound(&sid));
            assert_eq!(viewer.daemon_connections.load(Ordering::SeqCst), 1);
        } else {
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let state_bg = state.clone();
            let adopt_task = tokio::spawn(async move {
                state_bg
                    .adopt_active_codex_appserver_runtimes_paused_for_test(entered_tx, release_rx)
                    .await;
            });

            entered_rx
                .await
                .expect("boot adoption paused before publication fence");

            assert!(
                !sup.codex_transport().is_bound(&sid),
                "runtime must not be bound before publication fence"
            );

            match case.as_str() {
                "operator_stop" => {
                    state
                        .remove_agent(&admin_caller(PROJECT), None, AGENT_NAME, false)
                        .await
                        .unwrap();
                    let _ = release_tx.send(());
                    adopt_task.await.unwrap();

                    assert!(
                        !sup.codex_transport().is_bound(&sid),
                        "operator stop during boot adoption must reject publication"
                    );
                    let sess_row = Sessions::new(&store)
                        .find_by_session_id(&sid)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_ne!(sess_row.presence.as_deref(), Some("online"));
                }
                "competing_binding" => {
                    // Competing ensure must serialize behind boot adoption's spawn permit rather than racing.
                    let state_comp = state.clone();
                    let mut comp_task = tokio::spawn(async move {
                        state_comp
                            .ensure_codex_appserver_live(AGENT_NAME, PROJECT)
                            .await
                    });
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    assert!(
                        !comp_task.is_finished(),
                        "competing ensure must serialize behind boot adoption's spawn permit"
                    );

                    let _ = release_tx.send(());
                    adopt_task.await.unwrap();
                    (&mut comp_task)
                        .await
                        .unwrap()
                        .expect("competing ensure must see AlreadyLive after serialized boot adoption");

                    assert!(sup.codex_transport().is_bound(&sid));
                    assert_eq!(sup.pty_backend_kind(&sid), Some("mux"));
                    assert_eq!(
                        viewer.daemon_connections.load(Ordering::SeqCst),
                        1,
                        "serialized boot adoption + competing ensure must bind viewer exactly once"
                    );
                }
                "final_lease_cancel" => {
                    // Hold the lifecycle lease so boot adoption passes its pre-lock check and blocks
                    // on acquire_revive_gate, then cancel its attempt token WITHOUT bumping revocation_epoch.
                    let (lease_acq_tx, lease_acq_rx) = tokio::sync::oneshot::channel();
                    let (lease_rel_tx, lease_rel_rx) = tokio::sync::oneshot::channel();
                    let state_lease = state.clone();
                    let sid_lease = sid.clone();
                    let lease_task = tokio::spawn(async move {
                        state_lease
                            .arm_attempt_cancel_holding_lease_for_test(
                                Some(AGENT_ID),
                                &sid_lease,
                                lease_acq_tx,
                                lease_rel_rx,
                            )
                            .await;
                    });
                    lease_acq_rx
                        .await
                        .expect("test task acquired lifecycle lease");

                    // Release boot adoption while we hold the final lifecycle lease: it passes the
                    // pre-lock cancel check and waits on acquire_revive_gate.
                    let _ = release_tx.send(());
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    assert!(
                        !sup.codex_transport().is_bound(&sid),
                        "boot adoption must wait on final lifecycle lease"
                    );

                    // Cancel boot adoption's attempt token (no epoch bump!) and drop the lease.
                    let _ = lease_rel_tx.send(());
                    lease_task.await.unwrap();
                    adopt_task.await.unwrap();

                    assert!(
                        !sup.codex_transport().is_bound(&sid),
                        "attempt cancel delivered during final lease wait must abort publication"
                    );
                    let sess_row = Sessions::new(&store)
                        .find_by_session_id(&sid)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_ne!(sess_row.presence.as_deref(), Some("online"));
                }
                "daemon_shutdown" => {
                    state.shutdown_startup_revive_coordinator().await;
                    let _ = release_tx.send(());
                    adopt_task.await.unwrap();

                    assert!(
                        !sup.codex_transport().is_bound(&sid),
                        "daemon shutdown during boot adoption must abort publication"
                    );
                    let sess_row = Sessions::new(&store)
                        .find_by_session_id(&sid)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_ne!(sess_row.presence.as_deref(), Some("online"));
                }
                other => panic!("unexpected case: {other}"),
            }
        }

        assert!(
            !viewer.killed.load(Ordering::SeqCst),
            "losing/aborted boot adoption must detach and NEVER kill the live v1 viewer ({case})"
        );
        assert!(
            codex_sock.exists(),
            "losing/aborted boot adoption must NEVER unlink upstream codex.sock ({case})"
        );
        assert_eq!(
            CodexAppServer::probe_existing_socket(&codex_sock)
                .await
                .unwrap(),
            true,
            "upstream codex app-server must stay alive ({case})"
        );
        assert!(!fork_log.exists(), "must NEVER fork codex app-server ({case})");
        assert_eq!(
            read_manifest(&nexus_home, &sid.0).unwrap(),
            Some(orig_manifest),
            "live v1 manifest must remain intact ({case})"
        );
        assert!(
            DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .is_none_or(|p| p.candidates.iter().all(|c| c.attempts == 0)),
            "boot adoption must not charge startup-revive attempts ({case})"
        );

        state.teardown_owned_transports_for_shutdown().await;
        viewer.shutdown().await;
        upstream.shutdown().await;
    });
}

#[cfg(target_os = "linux")]
#[test]
fn surviving_server_keeps_its_ticket_when_the_viewer_is_replaced() {
    let Some(root) = std::env::var_os("NEXUS_CODEX_OWNER_TEST_ROOT").map(PathBuf::from) else {
        for case in ["server", "wrapper", "revoked", "stale", "dead_route"] {
            spawn_child_case("surviving_server_keeps_its_ticket_when_the_viewer_is_replaced", case);
        }
        return;
    };
    let sid = SessionId("s_survivor".into());
    let work = root.join("work");
    let home = root.join("home/.codex");
    let dir = root.join("nexus-home/codex-sessions").join(&sid.0);
    for path in [&work, &home.join("sessions"), &dir, &root.join("tmp")] {
        std::fs::create_dir_all(path).unwrap();
    }
    std::fs::write(home.join("sessions/rollout-resume.jsonl"),
        "{\"type\":\"session_meta\",\"payload\":{\"id\":\"fake-thread\"}}\n").unwrap();
    let viewer = root.join("bin/codex");
    std::fs::write(&viewer, "#!/bin/sh\n[ \"$1\" != app-server ] || exit 1\nexec sleep 60\n").unwrap();
    std::fs::set_permissions(viewer, std::fs::Permissions::from_mode(0o755)).unwrap();
    let case = std::env::var("NEXUS_CODEX_OWNER_TEST_CASE").unwrap();
    let executable = if case == "wrapper" {
        let wrapper = root.join("bin/spawn-server");
        std::fs::write(&wrapper, format!(r#"#!/bin/sh
"{FAKE_BIN}" "$@" &
echo "$!" > server.pid
while [ ! -f release-wrapper ]; do sleep 0.02; done
"#)).unwrap();
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        wrapper.to_str().unwrap().to_owned()
    } else {
        FAKE_BIN.into()
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let server = CodexAppServer::start(SupervisorOpts {
            codex_exe: executable,
            session_dir: dir,
            codex_home: Some(home.clone()),
            model: None,
            bus_mcp: None,
            mcp_hub: None,
            cwd: Some(work.clone()),
            env: Vec::new(),
        }).await.unwrap();
        let pid = server.process_ledger().unwrap().os_pid;
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap()).await.unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_codex_runtime(&store, &sid, &work, &home, server.socket(), false).await;
        let sessions = Sessions::new(&store);
        let key = format!("ck_{}", sid.0);
        let state = AppState::wire_pty(store.clone(), &fast_config(false));
        state.wait_for_runtime_identity_ready().await.unwrap();
        state.ensure_signed_session_mint(&sid.0, AGENT_ID, "codex", &key,
            Some(nexus_store::repos::MintReason::Launch)).await.unwrap();
        nexus_store::client_key::forget(&nexus_store::client_key::hash(&key));
        if case == "wrapper" {
            let native: u32 = std::fs::read_to_string(work.join("server.pid"))
                .unwrap().trim().parse().unwrap();
            assert_eq!(pid, native, "the runtime must pin the listening child");
            let pin = CodexAppServer::surviving_generation(server.socket(), Some(pid))
                .await.unwrap().unwrap();
            assert_eq!(pin.0, native);
            std::fs::write(work.join("release-wrapper"), "").unwrap();
            wait_for(Duration::from_secs(5), || async {
                nexus_common::process_ids::process_identity_for_pid(server.process_ledger().unwrap().os_pgid)
                    .is_some_and(|wrapper| !wrapper.is_live)
            }).await;
            assert!(server.try_is_alive());
            assert_eq!(CodexAppServer::surviving_generation(server.socket(), Some(pid))
                .await.unwrap(), Some(pin));
        }
        if case == "revoked" {
            sessions.clear_client_key(&sid).await.unwrap();
        } else if case == "stale" {
            let path = server.socket().with_file_name("app-server.pid");
            let mut record: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            record["start_time_ticks"] = serde_json::json!(1);
            std::fs::write(path, record.to_string()).unwrap();
        }
        let route = root.join("nexus-home/runtime/codex-proxy-routes")
            .join(format!("{}.json", nexus_common::sha256_hex(sid.0.as_bytes())));
        if case == "dead_route" {
            std::fs::create_dir_all(route.parent().unwrap()).unwrap();
            std::fs::write(&route, "{}").unwrap();
        }
        let result = state.ensure_codex_appserver_live(AGENT_NAME, PROJECT).await;
        if case != "server" && case != "wrapper" {
            assert!(result.is_err(), "unexpected adoption for {case}");
            if case == "dead_route" {
                assert!(route.is_file() && server.try_is_alive());
                assert!(state.ensure_codex_appserver_live(AGENT_NAME, PROJECT).await.is_err());
                assert!(sessions.find_by_client_key_any_project(&key).await.unwrap().is_some());
            }
            assert!(!state.pty_supervisor().unwrap().codex_transport().is_bound(&sid));
            let row = sessions.find_by_session_id(&sid).await.unwrap().unwrap();
            assert_eq!(row.client_key.is_none(), case == "revoked");
            assert!(nexus_store::repos::SessionMints::new(&store)
                .list_ticket_rotations(&sid.0).await.unwrap().is_empty());
            state.teardown_owned_transports_for_shutdown().await;
            server.shutdown().await;
            return;
        }
        let registered = sessions.find_by_client_key_any_project(&key).await.unwrap();
        assert!(registered.is_some_and(|r| r.session_id == sid), "lost server registration: {result:?}");
        assert_eq!(result.unwrap(), sid);
        let sup = state.pty_supervisor().unwrap();
        assert_eq!(sup.codex_bridge_for_test().process_ledger(&sid).unwrap().os_pid, pid);
        assert!(matches!(
            nexus::daemon::session_mint::verify_caller_ticket(&store, &sid.0, &key).await.unwrap(),
            nexus::daemon::session_mint::MintTicketStatus::Valid { .. }
        ));
        assert!(nexus_store::repos::SessionMints::new(&store)
            .list_ticket_rotations(&sid.0).await.unwrap().is_empty());
        sup.kill_all();
        state.teardown_owned_transports_for_shutdown().await;
    });
}
