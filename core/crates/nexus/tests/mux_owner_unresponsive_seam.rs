//! Integration tests for T-1155: 2s mux owner probe timeout on a hung-but-alive same-session
//! `mux-host` (seam only — core never auto-kills, never forks a duplicate, and never deletes
//! manifests/sockets; it preserves full witness metadata and distinguishes unresponsive live
//! owners from unverified/foreign owners).

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::AppState;
use nexus_common::{now, Config};
use nexus_contracts::{HarnessId, SessionId, SpawnRequest};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_harness_codex::CodexAppServer;
use nexus_mux::transport::MuxListener;
use nexus_mux::{
    manifest_path, mux_socket_path, write_manifest, MuxManifest, DEFAULT_COLS, DEFAULT_ROWS,
    PROTOCOL_VERSION,
};
use nexus_pty::systemd_scope::NO_SYSTEMD_SCOPE_ENV;
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, IdentitySessions, NewAgent, NewAgentRuntime,
    NewIdentitySession, NewSession, Sessions, StartupReviveCandidateState,
};
use nexus_store::{DaemonStore, Store};

const THREAD_ID: &str = "t1155-thread";
const AGENT_ID: &str = "a_t1155_hung";
const AGENT_NAME: &str = "t1155-hung-agent";
const PROJECT: &str = "proj";
const SCOPE_UNIT: &str = "nexus-mux-s_t1155-repro.scope";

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
        app_server_pid: None,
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
    const ENV_ROOT: &str = "NEXUS_T1155_ROOT";
    const ENV_CASE: &str = "NEXUS_T1155_CASE";
    if std::env::var_os(ENV_ROOT).is_some() {
        return;
    }
    let root = tempfile::Builder::new().prefix("nx-t1155-").tempdir().unwrap();
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
        .env_clear()
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .env("HOME", root.path().join("home"))
        .env("CODEX_HOME", root.path().join("home/.codex"))
        .env("NEXUS_HOME", root.path().join("nexus-home"))
        .env("TMPDIR", root.path().join("tmp"))
        .env("NEXUS_NO_AUTOSTART", "1")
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
fn hung_same_owner_mux_surfaces_unresponsive_state_and_witness_metadata() {
    const ENV_ROOT: &str = "NEXUS_T1155_ROOT";
    const ENV_CASE: &str = "NEXUS_T1155_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        for case in [
            "explicit_hung_owner",
            "startup_revive_hung_owner",
            "explicit_foreign_stalled_owner",
        ] {
            spawn_child_case(
                "t1155_hung_same_owner_mux_surfaces_unresponsive_state_and_witness_metadata",
                case,
            );
        }
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();
    let is_startup = case.starts_with("startup_revive_");
    let is_foreign = case == "explicit_foreign_stalled_owner";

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
        let sid = SessionId(format!("s_t1155_{case}_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let mut stalled_listener = MuxListener::bind(&mux_sock).expect("bind stalled mux socket");
        let acceptor = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok(stream) = stalled_listener.accept().await {
                held.push(stream);
            }
        });

        let host_pid = if is_foreign {
            unsafe { libc::getppid() as u32 }
        } else {
            std::process::id()
        };
        let manifest = MuxManifest {
            session_id: sid.0.clone(),
            pid: host_pid,
            child_pid: Some(7777),
            scope_unit: Some(SCOPE_UNIT.to_owned()),
            socket_path: mux_sock.clone(),
            token: "tok-t1155-hung-daemon".to_owned(),
            protocol_version: PROTOCOL_VERSION,
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            created_at_ms: 1,
            host_exe: None,
            host_version: None,
        };
        let mpath = write_manifest(&nexus_home, &manifest).unwrap();
        let expected_manifest_bytes = std::fs::read(&mpath).unwrap();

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
                .expect_err("explicit resume must fail closed on hung-but-alive mux owner");
            assert_eq!(err.code, -32004, "unexpected error code: {err:?}");
            assert!(
                !err.message.contains("pid=<unknown>"),
                "must preserve manifest pid instead of pid=<unknown>, got: {}",
                err.message
            );
            assert!(
                err.message.contains(&format!("pid={host_pid}")),
                "expected exact manifest pid={host_pid}, got: {}",
                err.message
            );
            assert!(
                err.message.contains(&format!("scope_unit={SCOPE_UNIT}")),
                "expected exact scope_unit={SCOPE_UNIT}, got: {}",
                err.message
            );
            if is_foreign {
                assert!(
                    err.message.contains("unverified live owner"),
                    "foreign stalled listener must fail closed as unverified live owner, got: {}",
                    err.message
                );
                assert!(
                    err.message.contains("foreign listener"),
                    "expected foreign listener detail, got: {}",
                    err.message
                );
            } else {
                assert!(
                    err.message.contains("unresponsive live owner"),
                    "expected unresponsive live owner classification, got: {}",
                    err.message
                );
                assert!(
                    err.message.contains("child_pid=7777"),
                    "expected child_pid=7777, got: {}",
                    err.message
                );
                assert!(
                    err.message.contains(&format!("peer_pid={host_pid}")),
                    "expected peer_pid={host_pid}, got: {}",
                    err.message
                );
            }
            state.teardown_owned_transports_for_shutdown().await;
        } else {
            DaemonState::new(&store)
                .set_boot_epoch("boot_t1155_hung", now())
                .await
                .unwrap();
            let state = AppState::wire_pty(store.clone(), &fast_config(true));
            state.wait_for_runtime_identity_ready().await.unwrap();

            wait_for(Duration::from_secs(8), || async {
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
                Some("mux_owner_unresponsive"),
                "startup_revive must distinguish hung-but-alive owner from generic unverified"
            );
            assert_eq!(
                cand.attempts, 0,
                "mux_owner_unresponsive hold must occur BEFORE attempt accounting"
            );
            state.teardown_owned_transports_for_shutdown().await;
        }

        assert!(
            !fork_log.exists(),
            "hung mux owner hold must never fork a duplicate codex app-server"
        );
        assert_eq!(
            std::fs::read(manifest_path(&nexus_home, &sid.0)).unwrap(),
            expected_manifest_bytes,
            "hung mux owner hold must preserve the on-disk manifest untouched"
        );
        acceptor.abort();
    });
}
