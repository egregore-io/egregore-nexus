//! Integration tests for detached transient systemd-user-scope `codex app-server`
//! survival across daemon shutdown, dual boot adoption, live-crash supervision recovery,
//! and post-restart stale `v2` `mux-host` viewer recycling.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::AppState;
use nexus_common::{now, Config};
use nexus_contracts::{HarnessId, RuntimeSupervisionState, SessionId, SpawnRequest};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_harness_codex::{CodexAppServer, RecordedProcessStatus, SocketProbeState};
use nexus_mux::{mux_socket_path, read_manifest, write_manifest, MuxManifest, SpawnMuxRequest};
use nexus_pty::systemd_scope::NO_SYSTEMD_SCOPE_ENV;
use nexus_pty::MuxHarness;
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, IdentitySessions, NewAgent, NewAgentRuntime,
    NewIdentitySession, NewSession, Sessions, StartupReviveCandidateState,
};
use nexus_store::{DaemonStore, Store};

const NEXUS_BIN: &str = env!("CARGO_BIN_EXE_nexus");
const FAKE_CODEX_BIN: &str = env!("CARGO_BIN_EXE_nexus_fake_codex_app_server");
const THREAD_ID: &str = "fake-thread";
const AGENT_ID: &str = "a_codex_scope";
const AGENT_NAME: &str = "codex-scope-agent";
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

async fn wait_for<F, Fut>(timeout: Duration, desc: &str, mut pred: F)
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
    panic!("condition not met within {timeout:?}: {desc}");
}

fn pid_is_alive(pid: u32) -> bool {
    nexus_common::process_ids::runtime_process_ids_for_pid(pid).is_some()
}

fn kill_pid_best_effort(pid: u32) {
    if pid == 0 || pid == std::process::id() {
        return;
    }
    if let Ok(p) = libc::pid_t::try_from(pid) {
        // SAFETY: Test cleanup only targets child/subtest PIDs spawned in this isolated harness.
        unsafe {
            libc::kill(p, libc::SIGKILL);
        }
    }
}

fn install_fake_systemd_run(bin: &Path, fake_cgroup_dir: &Path) {
    let path = bin.join("systemd-run");
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nunit=\"\"\nwhile [ \"$#\" -gt 0 ]; do\n  case \"$1\" in\n    --unit=*) unit=\"${{1#--unit=}}\" ;;\n    --) shift; break ;;\n  esac\n  shift\ndone\nif [ -n \"$unit\" ]; then\n  printf '%s\\n' \"$unit\" > '{}'\"/$$\"\nfi\nexec \"$@\"\n",
            fake_cgroup_dir.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn install_fake_systemctl(bin: &Path) {
    let path = bin.join("systemctl");
    std::fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn install_fake_cgroup_reader(root: &Path) {
    let fake_cgroup_dir = root.join("fake-cgroup");
    nexus_harness_codex::app_server::supervisor::set_test_cgroup_reader(Some(Arc::new(
        move |pid| {
            let unit = std::fs::read_to_string(fake_cgroup_dir.join(pid.to_string())).ok()?;
            let unit = unit.trim();
            if unit.is_empty() {
                return None;
            }
            Some(format!(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/{unit}\n"
            ))
        },
    )));
}

fn install_fake_codex_wrapper(bin: &Path) {
    let path = bin.join("codex");
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"app-server\" ]; then\n  exec '{FAKE_CODEX_BIN}' \"$@\"\nfi\ntrap 'exit 0' HUP TERM INT\nsleep 60 &\nwait\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn write_resume_rollout(codex_home: &Path, thread_id: &str) {
    let rollout_dir = codex_home.join("sessions/2026/11");
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join("rollout-resume.jsonl"),
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{thread_id}\"}}}}\n"),
    )
    .unwrap();
}

fn spawn_child_case(test_name: &str, case: &str, scoped: bool) {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_SCOPE_TEST_CASE";
    if std::env::var_os(ENV_ROOT).is_some() {
        return;
    }
    let root = tempfile::Builder::new()
        .prefix("nx-cds-")
        .tempdir_in("/tmp")
        .unwrap();
    let bin = root.path().join("bin");
    let tmp = root.path().join("tmp");
    let work = root.path().join("work");
    let home = root.path().join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.path().join("nh");
    let fake_cgroup = root.path().join("fake-cgroup");
    for d in [
        &bin,
        &tmp,
        &work,
        &home,
        &codex_home,
        &nexus_home,
        &fake_cgroup,
    ] {
        std::fs::create_dir_all(d).unwrap();
    }
    install_fake_systemctl(&bin);
    if scoped {
        install_fake_systemd_run(&bin, &fake_cgroup);
    }
    install_fake_codex_wrapper(&bin);
    write_resume_rollout(&codex_home, THREAD_ID);

    let resume_responses = serde_json::json!({
        THREAD_ID: { "thread": { "id": THREAD_ID, "status": { "type": "idle" }, "turns": [] } },
        "019d0000-0000-7000-8000-00000000624a": { "thread": { "id": "019d0000-0000-7000-8000-00000000624a", "status": { "type": "idle" }, "turns": [] } },
        "019d0000-0000-7000-8000-00000000624b": { "thread": { "id": "019d0000-0000-7000-8000-00000000624b", "status": { "type": "idle" }, "turns": [] } },
        "019d0000-0000-7000-8000-00000000624c": { "thread": { "id": "019d0000-0000-7000-8000-00000000624c", "status": { "type": "idle" }, "turns": [] } },
        "019d0000-0000-7000-8000-00000000624d": { "thread": { "id": "019d0000-0000-7000-8000-00000000624d", "status": { "type": "idle" }, "turns": [] } },
    })
    .to_string();

    let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
    cmd.args(["--exact", test_name, "--nocapture", "--test-threads=1"])
        .env_clear()
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .env("HOME", &home)
        .env("CODEX_HOME", &codex_home)
        .env("NEXUS_HOME", &nexus_home)
        .env("TMPDIR", &tmp)
        .env("NEXUS_NO_AUTOSTART", "1")
        .env("NEXUS_E2E_BIN", NEXUS_BIN)
        .env("FAKE_CODEX_RESUME_RESPONSES", resume_responses)
        .env(ENV_ROOT, root.path())
        .env(ENV_CASE, case);
    if scoped {
        cmd.env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nexus-test-dbus");
    } else {
        cmd.env(NO_SYSTEMD_SCOPE_ENV, "1");
    }

    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{test_name} ({case}) failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn seed_codex_runtime(
    store: &Arc<Store>,
    sid: &SessionId,
    work: &Path,
    codex_home: &Path,
    codex_sock: &Path,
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
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: AGENT_ID.into(),
            harness: "codex".into(),
            transport: Some("codex-appserver".into()),
            cwd: Some(work.to_string_lossy().into_owned()),
            presence: Some("online".into()),
            active: true,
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
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
            libsql::params![sid.0.as_str()],
        )
        .await
        .unwrap();
}

#[test]
fn scoped_codex_survives_shutdown_for_dual_adoption_while_non_scoped_kills_both() {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_SCOPE_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "scoped_codex_survives_shutdown_for_dual_adoption_while_non_scoped_kills_both",
            "scoped",
            true,
        );
        spawn_child_case(
            "scoped_codex_survives_shutdown_for_dual_adoption_while_non_scoped_kills_both",
            "non_scoped",
            false,
        );
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();
    let scoped = case == "scoped";
    if scoped {
        install_fake_cgroup_reader(&root);
    }

    let work = root.join("work");
    let nexus_home = root.join("nh");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());

        DaemonState::new(&store)
            .set_boot_epoch("boot_1", now())
            .await
            .unwrap();
        let state1 = AppState::wire_pty(store.clone(), &fast_config(true));
        state1.wait_for_runtime_identity_ready().await.unwrap();

        let resp = state1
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
                },
                PROJECT,
                None,
            )
            .await
            .expect("launch codex agent");
        let sid = resp.session_id;

        let sup1 = state1.pty_supervisor().unwrap();
        assert!(sup1.codex_transport().is_bound(&sid));
        let shared_dir = CodexAppServer::shared_dir_for_state_dir(&nexus_home);
        let codex_sock = CodexAppServer::shared_socket_path_for_state_dir(&nexus_home);
        let pid_path = shared_dir.join("app-server.pid");
        let pid_json: serde_json::Value =
            serde_json::from_str(std::fs::read_to_string(&pid_path).unwrap().trim()).unwrap();
        let app_server_pid = pid_json["pid"].as_u64().unwrap() as u32;
        if scoped {
            assert!(
                pid_json["scope_unit"].as_str().is_some_and(
                    |u| u.starts_with(nexus_harness_codex::SHARED_APP_SERVER_SCOPE_PREFIX)
                ),
                "scoped shared launch must persist nexus-codex-app-server-* scope_unit: {pid_json}"
            );
        } else {
            assert!(
                pid_json.get("scope_unit").is_none(),
                "non-scoped launch must not persist scope_unit: {pid_json}"
            );
        }

        let manifest1 = read_manifest(&nexus_home, &sid.0)
            .unwrap()
            .expect("mux manifest must exist");
        let mux_host_pid = manifest1.pid;
        assert_ne!(mux_host_pid, std::process::id());
        assert!(pid_is_alive(app_server_pid));
        assert!(pid_is_alive(mux_host_pid));

        state1.shutdown_startup_revive_coordinator().await;
        state1.teardown_owned_transports_for_shutdown().await;
        drop(state1);

        if !scoped {
            wait_for(
                Duration::from_secs(3),
                "non-scoped app-server & viewer exit",
                || async { !pid_is_alive(app_server_pid) && !pid_is_alive(mux_host_pid) },
            )
            .await;
            assert!(!codex_sock.exists());
            assert!(!pid_path.exists());
            assert!(read_manifest(&nexus_home, &sid.0).unwrap().is_none());
            return;
        }

        // Scoped: BOTH codex app-server and mux-host viewer survive daemon #1 shutdown!
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            pid_is_alive(app_server_pid),
            "scoped codex app-server {app_server_pid} must survive daemon shutdown"
        );
        assert!(
            pid_is_alive(mux_host_pid),
            "companion mux-host viewer {mux_host_pid} must survive daemon shutdown"
        );
        assert!(codex_sock.exists());
        assert!(pid_path.exists());

        // Daemon #2 boots and adopts BOTH without respawning or charging attempts!
        DaemonState::new(&store)
            .set_boot_epoch("boot_2", now())
            .await
            .unwrap();
        let state2 = AppState::wire_pty(store.clone(), &fast_config(true));
        state2.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(
            Duration::from_secs(5),
            "dual adoption settles as Adopted",
            || async {
                state2
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.adopted == 1 && s.respawned == 0 && s.failed == 0)
            },
        )
        .await;

        let sup2 = state2.pty_supervisor().unwrap();
        assert!(sup2.codex_transport().is_bound(&sid));
        assert_eq!(sup2.codex_transport().owned_process_alive(&sid), Some(true));
        assert_eq!(sup2.codex_transport().is_harness_alive(&sid), Some(true));
        let manifest2 = read_manifest(&nexus_home, &sid.0)
            .unwrap()
            .expect("mux manifest must persist across adoption");
        assert_eq!(manifest2.pid, mux_host_pid);
        assert!(pid_is_alive(app_server_pid));

        let plan = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap();
        let cand = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == sid.0)
            .unwrap();
        assert_eq!(cand.state, StartupReviveCandidateState::Adopted);
        assert_eq!(cand.attempts, 0);
        assert_eq!(
            cand.supervision.as_ref().unwrap().report.state,
            RuntimeSupervisionState::Watching
        );

        // Per-agent kill_and_wait terminates ONLY that agent's viewer and binding, NEVER the
        // daemon-managed shared codex app-server; kill_all cleans up the shared server at test end.
        state2.shutdown_startup_revive_coordinator().await;
        assert!(sup2.kill_and_wait(&sid).await);
        wait_for(
            Duration::from_secs(3),
            "per-agent kill_and_wait stops viewer while sparing shared app-server",
            || async { !pid_is_alive(mux_host_pid) },
        )
        .await;
        assert!(
            pid_is_alive(app_server_pid),
            "per-agent kill_and_wait must NOT kill the shared codex app-server"
        );
        sup2.kill_all();
        wait_for(
            Duration::from_secs(3),
            "shared app-server exits after kill_all",
            || async { !pid_is_alive(app_server_pid) },
        )
        .await;
        state2.teardown_owned_transports_for_shutdown().await;
    });
}

#[test]
fn adopted_codex_appserver_crash_is_detected_and_autorecovered_by_supervision() {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "adopted_codex_appserver_crash_is_detected_and_autorecovered_by_supervision",
            "adopted_crash",
            true,
        );
        return;
    };

    install_fake_cgroup_reader(&root);
    let work = root.join("work");
    let nexus_home = root.join("nh");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());

        DaemonState::new(&store)
            .set_boot_epoch("boot_crash_1", now())
            .await
            .unwrap();
        let state1 = AppState::wire_pty(store.clone(), &fast_config(true));
        state1.wait_for_runtime_identity_ready().await.unwrap();

        let resp = state1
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
                },
                PROJECT,
                None,
            )
            .await
            .expect("launch codex");
        let sid = resp.session_id;
        let pid_path = CodexAppServer::shared_dir_for_state_dir(&nexus_home).join("app-server.pid");
        let old_pid: u32 = serde_json::from_str::<serde_json::Value>(
            std::fs::read_to_string(&pid_path).unwrap().trim(),
        )
        .unwrap()["pid"]
            .as_u64()
            .unwrap() as u32;

        state1.shutdown_startup_revive_coordinator().await;
        state1.teardown_owned_transports_for_shutdown().await;
        drop(state1);

        // Daemon #2 adopts the live scoped app-server + viewer.
        DaemonState::new(&store)
            .set_boot_epoch("boot_crash_2", now())
            .await
            .unwrap();
        let state2 = AppState::wire_pty(store.clone(), &fast_config(true));
        state2.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(
            Duration::from_secs(5),
            "daemon #2 adopts scoped codex",
            || async {
                state2
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.adopted == 1 && s.respawned == 0)
            },
        )
        .await;

        let sup2 = state2.pty_supervisor().unwrap();
        assert_eq!(sup2.codex_transport().owned_process_alive(&sid), Some(true));

        // Simulate unexpected crash of the adopted codex app-server!
        kill_pid_best_effort(old_pid);

        // Supervision must detect the dead adopted owner and auto-recover a new app-server.
        wait_for(
            Duration::from_secs(8),
            "supervision respawns crashed adopted codex",
            || async {
                if !sup2.codex_transport().is_bound(&sid) {
                    return false;
                }
                let Ok(raw) = std::fs::read_to_string(&pid_path) else {
                    return false;
                };
                let Ok(v) = serde_json::from_str::<serde_json::Value>(raw.trim()) else {
                    return false;
                };
                let new_pid = v["pid"].as_u64().unwrap_or(0) as u32;
                new_pid != 0
                    && new_pid != old_pid
                    && pid_is_alive(new_pid)
                    && state2
                        .startup_revive_status()
                        .await
                        .is_some_and(|s| s.respawned == 1 && s.failed == 0)
            },
        )
        .await;

        state2.shutdown_startup_revive_coordinator().await;
        assert!(sup2.kill_and_wait(&sid).await);
        sup2.kill_all();
        state2.teardown_owned_transports_for_shutdown().await;
    });
}

#[test]
fn stale_current_mux_viewer_with_dead_upstream_recovers_while_live_recorded_pid_holds_fail_closed()
{
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_SCOPE_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "stale_v2_mux_viewer_with_dead_upstream_recovers_while_live_recorded_pid_holds_fail_closed",
            "dead_upstream",
            true,
        );
        spawn_child_case(
            "stale_v2_mux_viewer_with_dead_upstream_recovers_while_live_recorded_pid_holds_fail_closed",
            "live_recorded_pid",
            true,
        );
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();
    let live_recorded_pid = case == "live_recorded_pid";

    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_v2_stale_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);

        // Spawn a real v2 mux-host viewer subprocess and detach so it stays alive across boot.
        let mut req = SpawnMuxRequest::new(NEXUS_BIN, &sid.0, &nexus_home, "sleep");
        req.args = vec!["60".to_string()];
        req.cwd = Some(work.clone());
        let mux = MuxHarness::spawn(req)
            .await
            .expect("spawn real v2 mux-host");
        let old_viewer_pid = mux.host_pid();
        assert_ne!(old_viewer_pid, std::process::id());
        mux.detach();
        drop(mux);
        assert!(pid_is_alive(old_viewer_pid));

        let mut live_decoy: Option<tokio::process::Child> = None;
        if live_recorded_pid {
            // Simulate a live app-server process whose socket is momentarily unreachable:
            // app-server.pid points to a live unrelated process group.
            let decoy = tokio::process::Command::new("sleep")
                .arg("60")
                .process_group(0)
                .spawn()
                .unwrap();
            let decoy_pid = decoy.id().unwrap();
            let decoy_ident =
                nexus_common::process_ids::process_identity_for_pid(decoy_pid).unwrap();
            std::fs::write(
                session_dir.join("app-server.pid"),
                format!(
                    "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
                    decoy_ident.ids.os_pid,
                    decoy_ident.ids.os_pgid,
                    decoy_ident.start_time_ticks.unwrap_or(0)
                ),
            )
            .unwrap();
            live_decoy = Some(decoy);
        } else {
            // Witnessed-death positive: app-server.pid points to a genuinely exited process
            // (pid, pgid, start_time_ticks) while codex.sock is absent.
            let mut dead_proc = tokio::process::Command::new("sleep")
                .arg("60")
                .process_group(0)
                .spawn()
                .unwrap();
            let dead_pid = dead_proc.id().unwrap();
            let dead_ident = nexus_common::process_ids::process_identity_for_pid(dead_pid).unwrap();
            let _ = dead_proc.kill().await;
            let _ = dead_proc.wait().await;
            std::fs::write(
                session_dir.join("app-server.pid"),
                format!(
                    "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
                    dead_ident.ids.os_pid,
                    dead_ident.ids.os_pgid,
                    dead_ident.start_time_ticks.unwrap_or(0)
                ),
            )
            .unwrap();
            assert!(matches!(
                CodexAppServer::recorded_process_status(&codex_sock),
                RecordedProcessStatus::ProvenDead(_)
            ));
        }

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_codex_runtime(&store, &sid, &work, &codex_home, &codex_sock).await;
        DaemonState::new(&store)
            .set_boot_epoch("boot_stale_v2", now())
            .await
            .unwrap();

        let state = AppState::wire_pty(store.clone(), &fast_config(true));
        state.wait_for_runtime_identity_ready().await.unwrap();

        if live_recorded_pid {
            wait_for(
                Duration::from_secs(5),
                "live recorded PID holds fail-closed",
                || async {
                    state
                        .startup_revive_status()
                        .await
                        .is_some_and(|s| s.failed == 1)
                },
            )
            .await;

            let plan = DaemonState::new(&store)
                .startup_revive_state()
                .await
                .unwrap()
                .unwrap();
            let cand = plan
                .candidates
                .iter()
                .find(|c| c.runtime_id == sid.0)
                .unwrap();
            assert_eq!(
                cand.reason_code.as_deref(),
                Some("mux_owner_missing_upstream")
            );
            assert_eq!(cand.attempts, 0);
            assert_eq!(
                cand.supervision.as_ref().unwrap().report.state,
                RuntimeSupervisionState::Capped
            );
            assert!(
                pid_is_alive(old_viewer_pid),
                "stale v2 viewer must NOT be killed when app-server.pid is still alive"
            );

            state.shutdown_startup_revive_coordinator().await;
            state.teardown_owned_transports_for_shutdown().await;
            if let Some(mut d) = live_decoy {
                let _ = d.kill().await;
                let _ = d.wait().await;
            }
            kill_pid_best_effort(old_viewer_pid);
            return;
        }

        // Dead upstream + verified v2 viewer: supervision recycles stale v2 viewer and revives!
        wait_for(
            Duration::from_secs(8),
            "stale v2 viewer recycled and codex revived",
            || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.respawned == 1 && s.failed == 0)
            },
        )
        .await;

        wait_for(
            Duration::from_secs(3),
            "old stale v2 viewer exited",
            || async { !pid_is_alive(old_viewer_pid) },
        )
        .await;

        let sup = state.pty_supervisor().unwrap();
        assert!(sup.codex_transport().is_bound(&sid));
        assert_eq!(sup.codex_transport().owned_process_alive(&sid), Some(true));
        let new_manifest = read_manifest(&nexus_home, &sid.0)
            .unwrap()
            .expect("replacement v2 mux-host manifest must exist");
        assert_ne!(new_manifest.pid, old_viewer_pid);
        assert!(pid_is_alive(new_manifest.pid));

        state.shutdown_startup_revive_coordinator().await;
        assert!(sup.kill_and_wait(&sid).await);
        wait_for(
            Duration::from_secs(3),
            "cleanup reaps replacement viewer",
            || async { !pid_is_alive(new_manifest.pid) },
        )
        .await;
        state.teardown_owned_transports_for_shutdown().await;
    });
}

#[test]
fn stale_current_mux_viewer_holds_fail_closed_on_missing_malformed_unreadable_and_stalled_upstream()
{
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_SCOPE_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        for case in [
            "missing_pid",
            "malformed_pid",
            "unreadable_pid",
            "stalled_probe",
        ] {
            spawn_child_case(
                "stale_v2_mux_viewer_holds_fail_closed_on_missing_malformed_unreadable_and_stalled_upstream",
                case,
                false,
            );
        }
        return;
    };
    let case = std::env::var(ENV_CASE).unwrap();
    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_v2_neg_{}_{}", case, std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);
        let pid_path = session_dir.join("app-server.pid");

        let mut req = SpawnMuxRequest::new(NEXUS_BIN, &sid.0, &nexus_home, "sleep");
        req.args = vec!["60".to_string()];
        req.cwd = Some(work.clone());
        let mux = MuxHarness::spawn(req).await.expect("spawn v2 mux-host");
        let old_viewer_pid = mux.host_pid();
        mux.detach();
        drop(mux);
        assert!(pid_is_alive(old_viewer_pid));

        let mut stalled_accept_task: Option<tokio::task::JoinHandle<()>> = None;
        match case.as_str() {
            "missing_pid" => {}
            "malformed_pid" => {
                std::fs::write(&pid_path, "{broken-json\n").unwrap();
            }
            "unreadable_pid" => {
                std::fs::write(&pid_path, "{\"pid\":1,\"pgid\":1}\n").unwrap();
                std::fs::set_permissions(&pid_path, std::fs::Permissions::from_mode(0o000))
                    .unwrap();
            }
            "stalled_probe" => {
                let mut dead_proc = tokio::process::Command::new("true").spawn().unwrap();
                let dead_pid = dead_proc.id().unwrap();
                let _ = dead_proc.wait().await;
                std::fs::write(
                    &pid_path,
                    format!("{{\"pid\":{dead_pid},\"pgid\":{dead_pid}}}\n"),
                )
                .unwrap();
                let listener = tokio::net::UnixListener::bind(&codex_sock).unwrap();
                stalled_accept_task = Some(tokio::spawn(async move {
                    let mut held = Vec::new();
                    while let Ok((stream, _)) = listener.accept().await {
                        held.push(stream);
                    }
                }));
            }
            other => panic!("unknown case {other}"),
        }

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_codex_runtime(&store, &sid, &work, &codex_home, &codex_sock).await;
        DaemonState::new(&store)
            .set_boot_epoch("boot_neg", now())
            .await
            .unwrap();

        let state = AppState::wire_pty(store.clone(), &fast_config(true));
        state.wait_for_runtime_identity_ready().await.unwrap();

        // Boot adoption and startup_revive each run a bounded 3s upstream probe after
        // wait_for_runtime_identity_ready returns, so stalled_probe needs > 6s headroom.
        wait_for(
            Duration::from_secs(10),
            "unknown/stalled upstream holds fail-closed",
            || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.failed == 1)
            },
        )
        .await;

        let plan = DaemonState::new(&store)
            .startup_revive_state()
            .await
            .unwrap()
            .unwrap();
        let cand = plan
            .candidates
            .iter()
            .find(|c| c.runtime_id == sid.0)
            .unwrap();
        assert_eq!(
            cand.reason_code.as_deref(),
            Some("mux_owner_missing_upstream")
        );
        assert_eq!(cand.attempts, 0);
        assert_eq!(
            cand.supervision.as_ref().unwrap().report.state,
            RuntimeSupervisionState::Capped
        );
        assert!(
            pid_is_alive(old_viewer_pid),
            "v2 viewer must stay alive when upstream state is unknown/stalled ({case})"
        );

        state.shutdown_startup_revive_coordinator().await;
        state.teardown_owned_transports_for_shutdown().await;
        if let Some(t) = stalled_accept_task {
            t.abort();
        }
        if case == "unreadable_pid" {
            let _ = std::fs::set_permissions(&pid_path, std::fs::Permissions::from_mode(0o600));
        }
        kill_pid_best_effort(old_viewer_pid);
    });
}

#[test]
fn stop_verified_stale_current_mux_owner_aborts_fail_closed_when_upstream_recovers_between_plan_and_kill(
) {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "stop_verified_stale_v2_mux_owner_aborts_fail_closed_when_upstream_recovers_between_plan_and_kill",
            "upstream_recovery",
            false,
        );
        return;
    };

    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_v2_recover_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);

        let mut req = SpawnMuxRequest::new(NEXUS_BIN, &sid.0, &nexus_home, "sleep");
        req.args = vec!["60".to_string()];
        req.cwd = Some(work.clone());
        let mux = MuxHarness::spawn(req).await.expect("spawn v2 mux-host");
        let viewer_pid = mux.host_pid();
        mux.detach();
        drop(mux);
        let manifest = read_manifest(&nexus_home, &sid.0).unwrap().unwrap();

        let mut dead_proc = tokio::process::Command::new("sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .unwrap();
        let dead_pid = dead_proc.id().unwrap();
        let dead_ident = nexus_common::process_ids::process_identity_for_pid(dead_pid).unwrap();
        let _ = dead_proc.kill().await;
        let _ = dead_proc.wait().await;
        std::fs::write(
            session_dir.join("app-server.pid"),
            format!(
                "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
                dead_ident.ids.os_pid,
                dead_ident.ids.os_pgid,
                dead_ident.start_time_ticks.unwrap_or(0)
            ),
        )
        .unwrap();
        let witness = match CodexAppServer::recorded_process_status(&codex_sock) {
            RecordedProcessStatus::ProvenDead(w) => w,
            other => panic!("expected ProvenDead witness, got {other:?}"),
        };

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let state = AppState::wire_pty(store, &fast_config(false));
        let sup = state.pty_supervisor().unwrap();

        // Simulate upstream recovery BEFORE destructive boundary: live codex app-server binds codex.sock.
        let recovered = CodexAppServer::start(nexus_harness_codex::SupervisorOpts {
            mcp_hub: None,
            codex_exe: FAKE_CODEX_BIN.to_string(),
            session_dir: session_dir.clone(),
            codex_home: Some(codex_home),
            model: None,
            bus_mcp: None,
            cwd: Some(work),
            env: vec![(NO_SYSTEMD_SCOPE_ENV.to_string(), "1".to_string())],
        })
        .await
        .expect("start recovered upstream");
        assert_eq!(
            CodexAppServer::probe_socket_state(&codex_sock).await,
            SocketProbeState::Live
        );

        let res = sup
            .stop_verified_stale_mux_owner_with_budget(
                &sid,
                &manifest,
                &codex_sock,
                &witness,
                Duration::from_secs(2),
            )
            .await;
        assert!(
            res.is_err(),
            "stale viewer teardown MUST abort when upstream recovers before viewer kill"
        );
        assert!(
            pid_is_alive(viewer_pid),
            "v2 viewer must stay alive when upstream recovers"
        );

        recovered.shutdown().await;

        // Also verify witness change (rewritten app-server.pid to live decoy) aborts fail-closed.
        let mut decoy = tokio::process::Command::new("sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .unwrap();
        let decoy_ident =
            nexus_common::process_ids::process_identity_for_pid(decoy.id().unwrap()).unwrap();
        std::fs::write(
            session_dir.join("app-server.pid"),
            format!(
                "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
                decoy_ident.ids.os_pid,
                decoy_ident.ids.os_pgid,
                decoy_ident.start_time_ticks.unwrap_or(0)
            ),
        )
        .unwrap();
        let res2 = sup
            .stop_verified_stale_mux_owner_with_budget(
                &sid,
                &manifest,
                &codex_sock,
                &witness,
                Duration::from_secs(2),
            )
            .await;
        assert!(
            res2.is_err(),
            "stale viewer teardown MUST abort when app-server.pid changes to live process"
        );
        assert!(pid_is_alive(viewer_pid));

        let _ = decoy.kill().await;
        let _ = decoy.wait().await;
        kill_pid_best_effort(viewer_pid);
        state.teardown_owned_transports_for_shutdown().await;
    });
}

#[test]
fn stop_verified_stale_current_mux_owner_bounds_stalled_viewer_handshake_and_keeps_executor_progressing(
) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "stop_verified_stale_v2_mux_owner_bounds_stalled_viewer_handshake_and_keeps_executor_progressing",
            "stalled_viewer",
            false,
        );
        return;
    };

    let nexus_home = root.join("nh");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_v2_stall_{}", std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);

        let mut dead_proc = tokio::process::Command::new("true").spawn().unwrap();
        let dead_pid = dead_proc.id().unwrap();
        let _ = dead_proc.wait().await;
        std::fs::write(
            session_dir.join("app-server.pid"),
            format!("{{\"pid\":{dead_pid},\"pgid\":{dead_pid}}}\n"),
        )
        .unwrap();
        let witness = match CodexAppServer::recorded_process_status(&codex_sock) {
            RecordedProcessStatus::ProvenDead(w) => w,
            other => panic!("expected ProvenDead witness, got {other:?}"),
        };

        // Spawn a mock viewer process that ignores SIGTERM and a Unix listener that accepts
        // connections without sending MuxHello, simulating a hung viewer handshake.
        let mut hung_viewer = tokio::process::Command::new("sh")
            .args(["-c", "trap '' TERM; while :; do sleep 1; done"])
            .process_group(0)
            .spawn()
            .unwrap();
        let hung_pid = hung_viewer.id().unwrap();
        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let listener = tokio::net::UnixListener::bind(&mux_sock).unwrap();
        let _accept_guard = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let manifest = MuxManifest {
            session_id: sid.0.clone(),
            pid: hung_pid,
            child_pid: None,
            scope_unit: None,
            socket_path: mux_sock.clone(),
            token: "tok-stalled".to_string(),
            protocol_version: nexus_mux::PROTOCOL_VERSION,
            cols: 80,
            rows: 24,
            created_at_ms: now() as u64,
            host_exe: None,
            host_version: None,
        };
        write_manifest(&nexus_home, &manifest).unwrap();

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let state = AppState::wire_pty(store, &fast_config(false));
        let sup = state.pty_supervisor().unwrap();

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_bg = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                ticks_bg.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        let started = std::time::Instant::now();
        let res = sup
            .stop_verified_stale_mux_owner_with_budget(
                &sid,
                &manifest,
                &codex_sock,
                &witness,
                Duration::from_millis(600),
            )
            .await;
        let elapsed = started.elapsed();
        ticker.abort();

        assert!(
            res.is_err(),
            "stalled viewer teardown must fail closed when total budget expires"
        );
        assert!(
            elapsed < Duration::from_millis(1500),
            "stalled viewer teardown exceeded bounded budget: {elapsed:?}"
        );
        assert!(
            ticks.load(Ordering::Relaxed) >= 5,
            "sibling Tokio task must progress during stalled viewer teardown"
        );

        let _ = hung_viewer.kill().await;
        let _ = hung_viewer.wait().await;
        let _ = std::fs::remove_file(&mux_sock);
        state.teardown_owned_transports_for_shutdown().await;
    });
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn boot_ledger_zombie_root_with_live_child_cannot_authorize_group_signals() {
    use std::os::unix::process::CommandExt as _;

    let dir = tempfile::Builder::new()
        .prefix("nx-zreap-")
        .tempdir_in("/tmp")
        .unwrap();
    let child_pid_file = dir.path().join("child.pid");

    let mut unrelated = tokio::process::Command::new("sleep")
        .arg("60")
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let unrelated_pid = unrelated.id().unwrap();

    // Spawn a parent that creates a SIGTERM-ignoring child in the same PGID and immediately exits
    // to zombie 'Z' (we hold `root_child` unwaited until after the first boot sweep).
    let mut root_cmd = std::process::Command::new("sh");
    root_cmd
        .args([
            "-c",
            "sh -c 'trap \"\" TERM; echo $$ > \"$1\"; exec sleep 5' _ \"$1\" </dev/null >/dev/null 2>&1 & while [ ! -s \"$1\" ]; do sleep 0.01; done; exit 0",
            "_",
            child_pid_file.to_str().unwrap(),
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .process_group(0);
    let mut root_child = root_cmd.spawn().unwrap();
    let root_pid = root_child.id();

    let wait_deadline = std::time::Instant::now() + Duration::from_secs(3);
    let grandchild_pid: u32 = loop {
        if let Ok(raw) = std::fs::read_to_string(&child_pid_file) {
            if let Ok(pid) = raw.trim().parse::<u32>() {
                if nexus_common::process_ids::process_identity_for_pid(root_pid)
                    .is_some_and(|ident| !ident.is_live)
                {
                    break pid;
                }
            }
        }
        assert!(
            std::time::Instant::now() < wait_deadline,
            "zombie root + live child did not settle in time"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    let root_ids = nexus_common::process_ids::runtime_process_ids_for_pid(root_pid)
        .expect("zombie root must remain visible for process-group cleanup");
    let grandchild_ident =
        nexus_common::process_ids::process_identity_for_pid(grandchild_pid).unwrap();
    assert!(grandchild_ident.is_live);
    assert_eq!(grandchild_ident.ids.os_pgid, root_ids.os_pgid);
    assert_ne!(unrelated_pid, root_ids.os_pgid);

    let store = Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_zreap".to_string(),
            project: "default".to_string(),
            name: Some("zreap".to_string()),
            default_harness: Some("claude".to_string()),
            role: None,
            tier: Some("agent".to_string()),
            owner: None,
        })
        .await
        .unwrap();
    let runtimes = AgentRuntimes::new(&store);
    runtimes
        .create(NewAgentRuntime {
            runtime_id: "s_zreap".to_string(),
            agent_id: "a_zreap".to_string(),
            harness: "claude".to_string(),
            cwd: None,
            transport: Some("acp".to_string()),
            presence: Some("online".to_string()),
            active: true,
        })
        .await
        .unwrap();
    runtimes.set_process_ids("s_zreap", root_ids).await.unwrap();

    let report = nexus::daemon::process_ledger::reap_runtime_process_ledger(&store)
        .await
        .unwrap();
    assert_eq!(report.candidates, 1);
    assert_eq!(report.groups_signalled, 0);
    assert_eq!(report.failures, 0);
    assert_eq!(
        report.cleared, 0,
        "must not clear ledger prematurely while zombie root remains"
    );
    assert!(
        nexus_common::process_ids::process_identity_for_pid(grandchild_pid)
            .is_some_and(|i| i.is_live),
        "a zombie is not evidence of ownership over other group members"
    );
    assert!(
        unrelated.try_wait().unwrap().is_none(),
        "unrelated process group must never be signaled"
    );

    let _ = root_child.wait();
    let cleanup = nexus::daemon::process_ledger::reap_runtime_process_ledger(&store)
        .await
        .unwrap();
    assert_eq!(cleanup.cleared, 1);
    let _ = unrelated.kill().await;
}

fn run_mock_mux_viewer_from_env() {
    use std::io::Write as _;

    let sock = std::env::var("NEXUS_MOCK_VIEWER_SOCK").unwrap();
    let sid = std::env::var("NEXUS_MOCK_VIEWER_SID").unwrap();
    let token = std::env::var("NEXUS_MOCK_VIEWER_TOKEN").unwrap();
    let mode = std::env::var("NEXUS_MOCK_VIEWER_MODE").unwrap();
    let daemon_connected =
        PathBuf::from(std::env::var("NEXUS_MOCK_VIEWER_DAEMON_CONNECTED").unwrap());
    let release_handshake =
        PathBuf::from(std::env::var("NEXUS_MOCK_VIEWER_RELEASE_HANDSHAKE").unwrap());
    let kill_log = PathBuf::from(std::env::var("NEXUS_MOCK_VIEWER_KILL_LOG").unwrap());
    let ready = PathBuf::from(std::env::var("NEXUS_MOCK_VIEWER_READY").unwrap());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async move {
        let _ = std::fs::remove_file(&sock);
        let listener = tokio::net::UnixListener::bind(&sock).unwrap();
        std::fs::write(&ready, "1").unwrap();

        while let Ok((stream, _)) = listener.accept().await {
            let sid = sid.clone();
            let token = token.clone();
            let mode = mode.clone();
            let sock = sock.clone();
            let daemon_connected = daemon_connected.clone();
            let release_handshake = release_handshake.clone();
            let kill_log = kill_log.clone();

            tokio::spawn(async move {
                let (mut reader, mut writer) = tokio::io::split(stream);
                let Ok(nexus_mux::ClientFrame::Auth {
                    token: got_token,
                    role,
                    ..
                }) = nexus_mux::read_client_frame(&mut reader).await
                else {
                    return;
                };
                if got_token != token {
                    let _ = nexus_mux::write_host_frame(
                        &mut writer,
                        &nexus_mux::HostFrame::Error("unauthorized".to_string()),
                    )
                    .await;
                    return;
                }

                if role == nexus_mux::ClientRole::Daemon && mode == "held_handshake" {
                    let _ = std::fs::write(&daemon_connected, "1");
                    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                    while !release_handshake.exists() && tokio::time::Instant::now() < wait_deadline
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }

                let hello = nexus_mux::HostFrame::Hello {
                    session_id: sid,
                    protocol_version: nexus_mux::PROTOCOL_VERSION,
                    cols: 80,
                    rows: 24,
                    child_pid: Some(std::process::id()),
                    child_alive: true,
                };
                if nexus_mux::write_host_frame(&mut writer, &hello)
                    .await
                    .is_err()
                {
                    return;
                }
                let snapshot = nexus_mux::HostFrame::Snapshot {
                    seq: 0,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols: 80,
                    rows: 24,
                    bytes: Vec::new(),
                };
                if nexus_mux::write_host_frame(&mut writer, &snapshot)
                    .await
                    .is_err()
                {
                    return;
                }

                while let Ok(frame) = nexus_mux::read_client_frame(&mut reader).await {
                    if matches!(frame, nexus_mux::ClientFrame::Kill) {
                        if let Ok(mut f) = std::fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&kill_log)
                        {
                            let _ = writeln!(f, "kill");
                        }
                        if mode == "exit_on_kill" {
                            let _ = nexus_mux::write_host_frame(
                                &mut writer,
                                &nexus_mux::HostFrame::Exit { exit_code: Some(0) },
                            )
                            .await;
                            let _ = std::fs::remove_file(&sock);
                            std::process::exit(0);
                        }
                    }
                }
            });
        }
    });
}

#[test]
fn stop_verified_stale_current_mux_owner_vetoes_kill_when_upstream_recovers_during_handshake_or_fallback(
) {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    const ENV_CASE: &str = "NEXUS_CODEX_SCOPE_TEST_CASE";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        for case in [
            "held_handshake",
            "fallback_after_kill_ignored",
            "unchanged_death_positive",
        ] {
            spawn_child_case(
                "stop_verified_stale_v2_mux_owner_vetoes_kill_when_upstream_recovers_during_handshake_or_fallback",
                case,
                false,
            );
        }
        return;
    };

    let case = std::env::var(ENV_CASE).unwrap();
    if case == "mock_viewer" {
        run_mock_mux_viewer_from_env();
        return;
    }

    let work = root.join("work");
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid = SessionId(format!("s_v2_reval_{}_{}", case, std::process::id()));
        let session_dir = nexus_home.join("codex-sessions").join(&sid.0);
        std::fs::create_dir_all(&session_dir).unwrap();
        let codex_sock = CodexAppServer::socket_path_for_session_dir(&session_dir);

        let mut dead_proc = tokio::process::Command::new("sleep")
            .arg("60")
            .process_group(0)
            .spawn()
            .unwrap();
        let dead_pid = dead_proc.id().unwrap();
        let dead_ident = nexus_common::process_ids::process_identity_for_pid(dead_pid).unwrap();
        let _ = dead_proc.kill().await;
        let _ = dead_proc.wait().await;
        std::fs::write(
            session_dir.join("app-server.pid"),
            format!(
                "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
                dead_ident.ids.os_pid,
                dead_ident.ids.os_pgid,
                dead_ident.start_time_ticks.unwrap_or(0)
            ),
        )
        .unwrap();
        let witness = match CodexAppServer::recorded_process_status(&codex_sock) {
            RecordedProcessStatus::ProvenDead(w) => w,
            other => panic!("expected ProvenDead witness, got {other:?}"),
        };

        let mux_sock = mux_socket_path(&nexus_home, &sid.0);
        let token = format!("tok-mock-{}", case);
        let daemon_connected = root.join("daemon_connected");
        let release_handshake = root.join("release_handshake");
        let kill_log = root.join("kill_log");
        let ready = root.join("viewer_ready");
        let viewer_mode = match case.as_str() {
            "held_handshake" => "held_handshake",
            "fallback_after_kill_ignored" => "ignore_kill",
            "unchanged_death_positive" => "exit_on_kill",
            other => panic!("unknown case {other}"),
        };

        let mut viewer_proc = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "stop_verified_stale_v2_mux_owner_vetoes_kill_when_upstream_recovers_during_handshake_or_fallback",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(ENV_ROOT, &root)
            .env(ENV_CASE, "mock_viewer")
            .env("NEXUS_MOCK_VIEWER_SOCK", &mux_sock)
            .env("NEXUS_MOCK_VIEWER_SID", &sid.0)
            .env("NEXUS_MOCK_VIEWER_TOKEN", &token)
            .env("NEXUS_MOCK_VIEWER_MODE", viewer_mode)
            .env("NEXUS_MOCK_VIEWER_DAEMON_CONNECTED", &daemon_connected)
            .env("NEXUS_MOCK_VIEWER_RELEASE_HANDSHAKE", &release_handshake)
            .env("NEXUS_MOCK_VIEWER_KILL_LOG", &kill_log)
            .env("NEXUS_MOCK_VIEWER_READY", &ready)
            .process_group(0)
            .spawn()
            .unwrap();
        let viewer_pid = viewer_proc.id().unwrap();
        wait_for(Duration::from_secs(3), "mock v2 viewer ready", || async {
            ready.exists()
        })
        .await;

        let manifest = MuxManifest {
            session_id: sid.0.clone(),
            pid: viewer_pid,
            child_pid: Some(viewer_pid),
            scope_unit: None,
            socket_path: mux_sock.clone(),
            token,
            protocol_version: nexus_mux::PROTOCOL_VERSION,
            cols: 80,
            rows: 24,
            created_at_ms: now() as u64,
            host_exe: None,
            host_version: None,
        };
        write_manifest(&nexus_home, &manifest).unwrap();

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let state = AppState::wire_pty(store, &fast_config(false));
        let sup = state.pty_supervisor().unwrap();

        match case.as_str() {
            "held_handshake" => {
                let (res, recovered) = tokio::join!(
                    sup.stop_verified_stale_mux_owner_with_budget(
                        &sid,
                        &manifest,
                        &codex_sock,
                        &witness,
                        Duration::from_secs(5),
                    ),
                    async {
                        wait_for(
                            Duration::from_secs(3),
                            "mock viewer receives Daemon connect",
                            || async { daemon_connected.exists() },
                        )
                        .await;
                        let srv = CodexAppServer::start(nexus_harness_codex::SupervisorOpts {
                            mcp_hub: None,
                            codex_exe: FAKE_CODEX_BIN.to_string(),
                            session_dir: session_dir.clone(),
                            codex_home: Some(codex_home.clone()),
                            model: None,
                            bus_mcp: None,
                            cwd: Some(work.clone()),
                            env: vec![(NO_SYSTEMD_SCOPE_ENV.to_string(), "1".to_string())],
                        })
                        .await
                        .expect("start recovered upstream during held handshake");
                        assert_eq!(
                            CodexAppServer::probe_socket_state(&codex_sock).await,
                            SocketProbeState::Live
                        );
                        std::fs::write(&release_handshake, "1").unwrap();
                        srv
                    }
                );
                assert!(
                    res.is_err(),
                    "held-handshake upstream recovery MUST veto kill and return Err, got {res:?}"
                );
                assert!(
                    !kill_log.exists(),
                    "zero ClientFrame::Kill may be sent after held-handshake upstream recovery"
                );
                assert!(
                    viewer_proc.try_wait().unwrap().is_none()
                        && nexus_common::process_ids::process_identity_for_pid(viewer_pid)
                            .is_some_and(|i| i.is_live),
                    "v2 viewer must stay alive when handshake revalidation vetoes kill"
                );
                recovered.shutdown().await;
                let _ = viewer_proc.kill().await;
                let _ = viewer_proc.wait().await;
            }
            "fallback_after_kill_ignored" => {
                let mut recovered_proc = tokio::process::Command::new("sleep")
                    .arg("60")
                    .process_group(0)
                    .spawn()
                    .unwrap();
                let recovered_ident = nexus_common::process_ids::process_identity_for_pid(
                    recovered_proc.id().unwrap(),
                )
                .unwrap();

                let (res, ()) = tokio::join!(
                    sup.stop_verified_stale_mux_owner_with_budget(
                        &sid,
                        &manifest,
                        &codex_sock,
                        &witness,
                        Duration::from_secs(4),
                    ),
                    async {
                        wait_for(
                            Duration::from_secs(3),
                            "mock viewer receives ignored ClientFrame::Kill",
                            || async { kill_log.exists() },
                        )
                        .await;
                        std::fs::write(
                            session_dir.join("app-server.pid"),
                            format!(
                                "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
                                recovered_ident.ids.os_pid,
                                recovered_ident.ids.os_pgid,
                                recovered_ident.start_time_ticks.unwrap_or(0)
                            ),
                        )
                        .unwrap();
                    }
                );
                assert!(
                    res.is_err(),
                    "fallback revalidation MUST veto SIGTERM/SIGKILL when upstream recovers after ignored Kill, got {res:?}"
                );
                assert!(
                    std::fs::read_to_string(&kill_log)
                        .unwrap_or_default()
                        .contains("kill"),
                    "expected ClientFrame::Kill to be delivered and ignored before fallback veto"
                );
                assert!(
                    viewer_proc.try_wait().unwrap().is_none()
                        && nexus_common::process_ids::process_identity_for_pid(viewer_pid)
                            .is_some_and(|i| i.is_live),
                    "v2 viewer must stay alive when fallback revalidation vetoes SIGTERM/SIGKILL"
                );
                let _ = recovered_proc.kill().await;
                let _ = recovered_proc.wait().await;
                let _ = viewer_proc.kill().await;
                let _ = viewer_proc.wait().await;
            }
            "unchanged_death_positive" => {
                let res = sup
                    .stop_verified_stale_mux_owner_with_budget(
                        &sid,
                        &manifest,
                        &codex_sock,
                        &witness,
                        Duration::from_secs(4),
                    )
                    .await;
                assert!(
                    res.is_ok(),
                    "unchanged dead upstream must cleanly stop mock v2 viewer, got {res:?}"
                );
                assert!(
                    std::fs::read_to_string(&kill_log)
                        .unwrap_or_default()
                        .contains("kill"),
                    "unchanged dead upstream must send ClientFrame::Kill"
                );
                assert!(
                    viewer_proc.wait().await.unwrap().success(),
                    "mock v2 viewer must exit cleanly on ClientFrame::Kill"
                );
            }
            other => panic!("unknown case {other}"),
        }

        let _ = std::fs::remove_file(&mux_sock);
        state.teardown_owned_transports_for_shutdown().await;
    });
}

fn write_named_resume_rollout(codex_home: &Path, thread_id: &str) {
    let rollout_dir = codex_home.join("sessions").join("2026").join("12");
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join(format!("rollout-{thread_id}.jsonl")),
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{thread_id}\"}}}}\n"),
    )
    .unwrap();
}

async fn seed_named_codex_runtime(
    store: &Arc<Store>,
    agent_id: &str,
    agent_name: &str,
    sid: &SessionId,
    thread_id: &str,
    work: &Path,
    codex_home: &Path,
    codex_sock: &Path,
    recorded_app_server_pid: Option<u32>,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: PROJECT.into(),
            name: Some(agent_name.into()),
            default_harness: Some("codex".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: sid.0.clone(),
            agent_id: agent_id.into(),
            harness: "codex".into(),
            transport: Some("codex-appserver".into()),
            cwd: Some(work.to_string_lossy().into_owned()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: sid.clone(),
            kind: "agent".into(),
            name: Some(agent_name.into()),
            project: PROJECT.into(),
            client_key: Some(format!("ck_{}", sid.0)),
            agent: Some("codex".into()),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some(thread_id.into()),
            cwd: Some(work.to_string_lossy().into_owned()),
            transport: Some("codex-appserver".into()),
        })
        .await
        .unwrap();
    Sessions::new(store)
        .set_agent_id(sid, agent_id)
        .await
        .unwrap();
    if store.has_split_authority() {
        IdentitySessions::new(store)
            .upsert(NewIdentitySession {
                runtime_id: sid.0.clone(),
                agent_id: agent_id.into(),
                project: PROJECT.into(),
                harness: "codex".into(),
                mode: "headed".into(),
                backend: Some("mux".into()),
                cwd: Some(work.to_string_lossy().into_owned()),
                native_resume_key: Some(thread_id.into()),
                client_key: Some(format!("ck_{}", sid.0)),
            })
            .await
            .unwrap();
    }
    let repo = CodexRuntimeStateRepo::new(store);
    repo.upsert_launch(CodexRuntimeLaunch {
        runtime_id: sid.clone(),
        codex_thread_id: Some(thread_id.into()),
        codex_home: codex_home.to_path_buf(),
        app_server_sock: codex_sock.to_path_buf(),
        app_server_pid: recorded_app_server_pid,
        mcp_sidecar_pids_json: None,
        app_server_adopted: false,
    })
    .await
    .unwrap();
    repo.set_thread(sid, thread_id, None).await.unwrap();
    store
        .identity_conn()
        .execute(
            "UPDATE agent_runtimes SET active = 1, stopped_at = NULL, presence = 'online' WHERE runtime_id = ?1",
            libsql::params![sid.0.as_str()],
        )
        .await
        .unwrap();
}

#[test]
fn shared_codex_appserver_serves_two_agents_survives_restart_and_spares_sibling_on_single_kill() {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "shared_codex_appserver_serves_two_agents_survives_restart_and_spares_sibling_on_single_kill",
            "two_agents_shared",
            true,
        );
        return;
    };

    install_fake_cgroup_reader(&root);
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");
    let work_a = root.join("work_alpha");
    let work_b = root.join("work_beta");
    std::fs::create_dir_all(&work_a).unwrap();
    std::fs::create_dir_all(&work_b).unwrap();
    let tid_a = "019d0000-0000-7000-8000-00000000624a";
    let tid_b = "019d0000-0000-7000-8000-00000000624b";
    write_named_resume_rollout(&codex_home, tid_a);
    write_named_resume_rollout(&codex_home, tid_b);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());

        DaemonState::new(&store)
            .set_boot_epoch("t624_boot_1", now())
            .await
            .unwrap();
        let state1 = AppState::wire_pty(store.clone(), &fast_config(true));
        state1.wait_for_runtime_identity_ready().await.unwrap();

        let resp_a = state1
            .launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("codex").unwrap(),
                    name: Some("codex-alpha".into()),
                    identity_policy: None,
                    cwd: Some(work_a.to_string_lossy().into_owned()),
                    project: Some(PROJECT.into()),
                    role: None,
                    initial_prompt: None,
                    resume: Some(tid_a.into()),
                    harness_args: vec![],
                    headless: false,
                    backend: Some("pty".into()),
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                },
                PROJECT,
                None,
            )
            .await
            .expect("launch alpha");
        let resp_b = state1
            .launch_agent(
                SpawnRequest {
                    kind: HarnessId::new("codex").unwrap(),
                    name: Some("codex-beta".into()),
                    identity_policy: None,
                    cwd: Some(work_b.to_string_lossy().into_owned()),
                    project: Some(PROJECT.into()),
                    role: None,
                    initial_prompt: None,
                    resume: Some(tid_b.into()),
                    harness_args: vec![],
                    headless: false,
                    backend: Some("pty".into()),
                    auto_reply: None,
                    launch_config: None,
                    model: None,
                    effort: None,
                },
                PROJECT,
                None,
            )
            .await
            .expect("launch beta");
        let sid_a = resp_a.session_id;
        let sid_b = resp_b.session_id;

        let shared_dir = CodexAppServer::shared_dir_for_state_dir(&nexus_home);
        let pid_path = shared_dir.join("app-server.pid");
        let pid_json: serde_json::Value =
            serde_json::from_str(std::fs::read_to_string(&pid_path).unwrap().trim()).unwrap();
        let shared_pid = pid_json["pid"].as_u64().unwrap() as u32;
        assert!(pid_json["scope_unit"]
            .as_str()
            .is_some_and(|u| u.starts_with(nexus_harness_codex::SHARED_APP_SERVER_SCOPE_PREFIX)));

        let repo = CodexRuntimeStateRepo::new(&store);
        let st_a = repo.find_by_runtime_id(&sid_a).await.unwrap().unwrap();
        let st_b = repo.find_by_runtime_id(&sid_b).await.unwrap().unwrap();
        assert_eq!(st_a.app_server_sock, st_b.app_server_sock);
        assert_eq!(st_a.app_server_pid, Some(i64::from(shared_pid)));
        assert_eq!(st_b.app_server_pid, Some(i64::from(shared_pid)));

        let viewer_a_pid = read_manifest(&nexus_home, &sid_a.0).unwrap().unwrap().pid;
        let viewer_b_pid = read_manifest(&nexus_home, &sid_b.0).unwrap().unwrap().pid;
        assert_ne!(viewer_a_pid, viewer_b_pid);
        assert!(pid_is_alive(shared_pid));
        assert!(pid_is_alive(viewer_a_pid));
        assert!(pid_is_alive(viewer_b_pid));

        // Per-agent process ledger stamps each agent's viewer PID, NOT the shared server PID!
        let rt_a = AgentRuntimes::new(&store)
            .find_by_runtime_id(&sid_a.0)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            rt_a.runtime_process_ids().map(|p| p.os_pid),
            Some(shared_pid),
            "per-agent agent_runtimes ledger must not stamp shared app-server PID"
        );

        // Graceful daemon #1 shutdown detaches BOTH viewers and the single shared server.
        state1.shutdown_startup_revive_coordinator().await;
        state1.teardown_owned_transports_for_shutdown().await;
        drop(state1);

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(pid_is_alive(shared_pid));
        assert!(pid_is_alive(viewer_a_pid));
        assert!(pid_is_alive(viewer_b_pid));

        // Daemon #2 boots and dual-adopts BOTH agents onto the SAME surviving shared server!
        DaemonState::new(&store)
            .set_boot_epoch("t624_boot_2", now())
            .await
            .unwrap();
        let state2 = AppState::wire_pty(store.clone(), &fast_config(true));
        state2.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(
            Duration::from_secs(6),
            "daemon #2 adopts both shared codex agents",
            || async {
                state2
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.adopted == 2 && s.respawned == 0 && s.failed == 0)
            },
        )
        .await;

        let sup2 = state2.pty_supervisor().unwrap();
        assert!(sup2.codex_transport().is_bound(&sid_a));
        assert!(sup2.codex_transport().is_bound(&sid_b));
        assert_eq!(
            read_manifest(&nexus_home, &sid_a.0).unwrap().unwrap().pid,
            viewer_a_pid
        );
        assert_eq!(
            read_manifest(&nexus_home, &sid_b.0).unwrap().unwrap().pid,
            viewer_b_pid
        );
        assert!(pid_is_alive(shared_pid));

        // Killing ONLY alpha stops alpha's viewer while leaving shared server + beta untouched!
        assert!(sup2.kill_and_wait(&sid_a).await);
        wait_for(Duration::from_secs(3), "alpha viewer exits", || async {
            !pid_is_alive(viewer_a_pid)
        })
        .await;
        assert!(
            pid_is_alive(shared_pid),
            "shared server must survive killing alpha"
        );
        assert!(
            pid_is_alive(viewer_b_pid),
            "beta viewer must survive killing alpha"
        );
        assert_eq!(
            sup2.codex_transport().owned_process_alive(&sid_b),
            Some(true)
        );

        state2.shutdown_startup_revive_coordinator().await;
        sup2.kill_all();
        wait_for(
            Duration::from_secs(3),
            "shared server and beta viewer exit",
            || async { !pid_is_alive(shared_pid) && !pid_is_alive(viewer_b_pid) },
        )
        .await;
        state2.teardown_owned_transports_for_shutdown().await;
    });
}

#[test]
fn shared_codex_dead_server_with_two_stale_current_viewers_recovers_both_onto_one_replacement_server(
) {
    const ENV_ROOT: &str = "NEXUS_CODEX_SCOPE_TEST_ROOT";
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "shared_codex_dead_server_with_two_stale_v2_viewers_recovers_both_onto_one_replacement_server",
            "two_stale_v2_shared",
            true,
        );
        return;
    };

    install_fake_cgroup_reader(&root);
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");
    let work_a = root.join("work_alpha");
    let work_b = root.join("work_beta");
    let shared_dir = CodexAppServer::shared_dir_for_state_dir(&nexus_home);
    for d in [&work_a, &work_b, &shared_dir] {
        std::fs::create_dir_all(d).unwrap();
    }
    let tid_a = "019d0000-0000-7000-8000-00000000624c";
    let tid_b = "019d0000-0000-7000-8000-00000000624d";
    write_named_resume_rollout(&codex_home, tid_a);
    write_named_resume_rollout(&codex_home, tid_b);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let sid_a = SessionId(format!("s_shared_stale_a_{}", std::process::id()));
        let sid_b = SessionId(format!("s_shared_stale_b_{}", std::process::id()));
        let shared_sock = CodexAppServer::shared_socket_path_for_state_dir(&nexus_home);

        // Spawn two real v2 mux-host viewers (simulating TUIs that survived a dead shared server).
        let mut req_a = SpawnMuxRequest::new(NEXUS_BIN, &sid_a.0, &nexus_home, "sleep");
        req_a.args = vec!["60".into()];
        req_a.cwd = Some(work_a.clone());
        let mux_a = MuxHarness::spawn(req_a)
            .await
            .expect("spawn stale v2 mux a");
        let old_viewer_a = mux_a.host_pid();
        mux_a.detach();
        drop(mux_a);

        let mut req_b = SpawnMuxRequest::new(NEXUS_BIN, &sid_b.0, &nexus_home, "sleep");
        req_b.args = vec!["60".into()];
        req_b.cwd = Some(work_b.clone());
        let mux_b = MuxHarness::spawn(req_b)
            .await
            .expect("spawn stale v2 mux b");
        let old_viewer_b = mux_b.host_pid();
        mux_b.detach();
        drop(mux_b);

        // Record a positively dead previous shared app-server PID in app-server.pid and SQLite.
        let mut dead_child = tokio::process::Command::new("/bin/true").spawn().unwrap();
        let dead_pid = dead_child.id().unwrap();
        let _ = dead_child.wait().await;
        std::fs::write(
            shared_dir.join("app-server.pid"),
            format!("{{\"pid\":{dead_pid},\"pgid\":{dead_pid},\"start_time_ticks\":1}}\n"),
        )
        .unwrap();

        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        seed_named_codex_runtime(
            &store,
            "a_stale_alpha",
            "stale-alpha",
            &sid_a,
            tid_a,
            &work_a,
            &codex_home,
            &shared_sock,
            Some(dead_pid),
        )
        .await;
        seed_named_codex_runtime(
            &store,
            "a_stale_beta",
            "stale-beta",
            &sid_b,
            tid_b,
            &work_b,
            &codex_home,
            &shared_sock,
            Some(dead_pid),
        )
        .await;

        DaemonState::new(&store)
            .set_boot_epoch("t624_stale_boot", now())
            .await
            .unwrap();
        let state = AppState::wire_pty(store.clone(), &fast_config(true));
        state.wait_for_runtime_identity_ready().await.unwrap();

        // Both agents must auto-recover with zero operator steps onto ONE new shared server!
        wait_for(
            Duration::from_secs(10),
            "both stale v2 codex agents recover",
            || async {
                state
                    .startup_revive_status()
                    .await
                    .is_some_and(|s| s.respawned == 2 && s.failed == 0 && s.pending == 0)
            },
        )
        .await;

        let sup = state.pty_supervisor().unwrap();
        assert!(sup.codex_transport().is_bound(&sid_a));
        assert!(sup.codex_transport().is_bound(&sid_b));

        // Both old stale viewers MUST be gone, replaced by fresh viewers!
        wait_for(
            Duration::from_secs(3),
            "old stale viewers exited",
            || async { !pid_is_alive(old_viewer_a) && !pid_is_alive(old_viewer_b) },
        )
        .await;
        let new_viewer_a = read_manifest(&nexus_home, &sid_a.0).unwrap().unwrap().pid;
        let new_viewer_b = read_manifest(&nexus_home, &sid_b.0).unwrap().unwrap().pid;
        assert_ne!(new_viewer_a, old_viewer_a);
        assert_ne!(new_viewer_b, old_viewer_b);
        assert!(pid_is_alive(new_viewer_a));
        assert!(pid_is_alive(new_viewer_b));

        // BOTH recovered agents must point to the EXACT SAME single newly spawned shared server!
        let repo = CodexRuntimeStateRepo::new(&store);
        let st_a = repo.find_by_runtime_id(&sid_a).await.unwrap().unwrap();
        let st_b = repo.find_by_runtime_id(&sid_b).await.unwrap().unwrap();
        let new_shared_pid = st_a.app_server_pid.expect("recovered shared pid") as u32;
        assert_ne!(new_shared_pid, dead_pid);
        assert_eq!(st_a.app_server_pid, st_b.app_server_pid);
        assert_eq!(st_a.app_server_sock, Some(shared_sock));
        assert_eq!(st_b.app_server_sock, st_a.app_server_sock);
        assert!(pid_is_alive(new_shared_pid));

        state.shutdown_startup_revive_coordinator().await;
        sup.kill_all();
        wait_for(
            Duration::from_secs(3),
            "cleanup replacement server and viewers",
            || async {
                !pid_is_alive(new_shared_pid)
                    && !pid_is_alive(new_viewer_a)
                    && !pid_is_alive(new_viewer_b)
            },
        )
        .await;
        state.teardown_owned_transports_for_shutdown().await;
    });
}
