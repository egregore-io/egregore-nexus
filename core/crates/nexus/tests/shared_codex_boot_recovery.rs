//! T-880 integration tests:
//! 1. After a simulated reboot (cold start), Nexus starts ONE shared `codex app-server` first
//!    (outside per-agent `revive_attempt_timeout`), then resumes Codex agents onto that exact
//!    shared server without scripts or operator intervention.
//! 2. After a daemon restart where both the shared server and a `mux-host` viewer survived, a
//!    Codex candidate previously capped in `Failed(Backoff)` or `Pending(attempts >= max_attempts)`
//!    adopts the live surviving server+viewer immediately without waiting on backoff or hitting
//!    `max_attempts_exceeded`.
//! 3. Guardrail: `revive_on_startup = false` and operator-stopped Codex runtimes never pre-start
//!    an idle shared `codex app-server`.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::AppState;
use nexus_common::{now, Config};
use nexus_contracts::{
    HarnessId, RuntimeSupervisionReason, RuntimeSupervisionState, SessionId, SpawnRequest,
};
use nexus_harness_codex::storage::{CodexRuntimeLaunch, CodexRuntimeStateRepo};
use nexus_harness_codex::CodexAppServer;
use nexus_mux::read_manifest;
use nexus_store::repos::{
    AgentRuntimes, Agents, DaemonState, IdentitySessions, NewAgent, NewAgentRuntime,
    NewIdentitySession, NewSession, Sessions, StartupReviveCandidate, StartupReviveCandidateState,
    StartupReviveNoticeStatus, StartupReviveState,
};
use nexus_store::{DaemonStore, Store};

const NEXUS_BIN: &str = env!("CARGO_BIN_EXE_nexus");
const FAKE_CODEX_BIN: &str = env!("CARGO_BIN_EXE_nexus_fake_codex_app_server");
const PROJECT: &str = "proj";
const ENV_ROOT: &str = "NEXUS_T880_TEST_ROOT";
const ENV_CASE: &str = "NEXUS_T880_TEST_CASE";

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

fn install_fake_codex_wrapper(bin: &Path, event_log: &Path, app_server_delay_s: Option<&str>) {
    let path = bin.join("codex");
    let delay_snippet = match app_server_delay_s {
        Some(secs) => format!("  sleep {secs}\n"),
        None => String::new(),
    };
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"app-server\" ]; then\n  printf 'APP_SERVER_START %s\\n' \"$$\" >> '{log}'\n{delay}  exec '{fake}' \"$@\"\nfi\nprintf 'VIEWER_START %s\\n' \"$$\" >> '{log}'\ntrap 'exit 0' HUP TERM INT\nsleep 60 &\nwait\n",
            log = event_log.display(),
            delay = delay_snippet,
            fake = FAKE_CODEX_BIN,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn write_named_resume_rollout(codex_home: &Path, thread_id: &str) {
    let rollout_dir = codex_home.join("sessions/2026/12");
    std::fs::create_dir_all(&rollout_dir).unwrap();
    std::fs::write(
        rollout_dir.join(format!("rollout-{thread_id}.jsonl")),
        format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{thread_id}\"}}}}\n"),
    )
    .unwrap();
}

fn read_event_log(event_log: &Path) -> Vec<String> {
    std::fs::read_to_string(event_log)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn spawn_child_case(test_name: &str, case: &str, app_server_delay_s: Option<&str>) {
    if std::env::var_os(ENV_ROOT).is_some() {
        return;
    }
    let root = tempfile::Builder::new()
        .prefix("nx-t880-")
        .tempdir_in("/tmp")
        .unwrap();
    let bin = root.path().join("bin");
    let tmp = root.path().join("tmp");
    let home = root.path().join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.path().join("nh");
    let fake_cgroup = root.path().join("fake-cgroup");
    let event_log = root.path().join("codex-events.log");
    for d in [&bin, &tmp, &home, &codex_home, &nexus_home, &fake_cgroup] {
        std::fs::create_dir_all(d).unwrap();
    }
    install_fake_systemctl(&bin);
    install_fake_systemd_run(&bin, &fake_cgroup);
    install_fake_codex_wrapper(&bin, &event_log, app_server_delay_s);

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
        .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nexus-test-dbus")
        .env(ENV_ROOT, root.path())
        .env(ENV_CASE, case);

    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{test_name} ({case}) failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[allow(clippy::too_many_arguments)]
async fn seed_named_codex_runtime(
    store: &Arc<Store>,
    agent_id: &str,
    name: &str,
    sid: &SessionId,
    thread_id: &str,
    work: &Path,
    codex_home: &Path,
    codex_sock: &Path,
    recorded_pid: Option<u32>,
) {
    Agents::new(store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: PROJECT.into(),
            name: Some(name.into()),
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
            name: Some(name.into()),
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
        app_server_pid: recorded_pid,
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
fn reboot_starts_shared_codex_server_first_before_resuming_two_agents() {
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "t880_reboot_starts_shared_codex_server_first_before_resuming_two_agents",
            "reboot_shared_first",
            Some("1.8"),
        );
        return;
    };

    install_fake_cgroup_reader(&root);
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");
    let event_log = root.join("codex-events.log");
    let work_a = root.join("work_alpha");
    let work_b = root.join("work_beta");
    std::fs::create_dir_all(&work_a).unwrap();
    std::fs::create_dir_all(&work_b).unwrap();

    let tid_a = "019d0000-0000-7000-8000-00000000880a";
    let tid_b = "019d0000-0000-7000-8000-00000000880b";
    write_named_resume_rollout(&codex_home, tid_a);
    write_named_resume_rollout(&codex_home, tid_b);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let shared_sock = CodexAppServer::shared_socket_path_for_state_dir(&nexus_home);

        let sid_a = SessionId(format!("s_t880_reboot_a_{}", std::process::id()));
        let sid_b = SessionId(format!("s_t880_reboot_b_{}", std::process::id()));
        seed_named_codex_runtime(
            &store,
            "a_t880_alpha",
            "codex-alpha",
            &sid_a,
            tid_a,
            &work_a,
            &codex_home,
            &shared_sock,
            None,
        )
        .await;
        seed_named_codex_runtime(
            &store,
            "a_t880_beta",
            "codex-beta",
            &sid_b,
            tid_b,
            &work_b,
            &codex_home,
            &shared_sock,
            None,
        )
        .await;

        // Post-reboot: NO shared app-server and NO mux-host viewers are running yet.
        // Shared server boot takes 1.8s, strictly longer than each agent's 1.2s attempt_timeout_ms
        // with max_attempts = 1. If Nexus starts the shared server FIRST before releasing Codex
        // agent workers, BOTH agents resume cleanly on attempt 1 onto the SAME shared server PID.
        // Without boot pre-start, workers race inside their 1.2s per-agent timeout, drop/kill the
        // half-started server, and fail with attempt_timeout.
        let mut cfg = fast_config(true);
        cfg.revive_attempt_timeout_ms = 1_200;
        cfg.revive_max_attempts = 1;
        cfg.revive_max_concurrency = 2;

        DaemonState::new(&store)
            .set_boot_epoch("t880_reboot_1", now())
            .await
            .unwrap();
        let state = AppState::wire_pty(store.clone(), &cfg);
        state.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(
            Duration::from_secs(10),
            "both rebooted Codex agents settle",
            || async {
                state.startup_revive_status().await.is_some_and(|s| {
                    s.pending == 0 && s.in_progress == 0 && (s.respawned + s.failed) == 2
                })
            },
        )
        .await;

        let status = state.startup_revive_status().await.unwrap();
        let sup = state.pty_supervisor().unwrap();
        let bound_a = sup.codex_transport().is_bound(&sid_a);
        let bound_b = sup.codex_transport().is_bound(&sid_b);
        let events = read_event_log(&event_log);

        if (status.respawned, status.failed) != (2, 0) {
            state.shutdown_startup_revive_coordinator().await;
            sup.kill_all();
            state.teardown_owned_transports_for_shutdown().await;
            panic!(
                "both Codex agents must resume onto pre-started shared server without timing out: status={status:?}, bound=({bound_a},{bound_b}), events={events:?}"
            );
        }

        assert!(bound_a);
        assert!(bound_b);

        // Verify ONE shared server started FIRST before EITHER viewer spawned.
        let app_starts: Vec<usize> = events
            .iter()
            .enumerate()
            .filter_map(|(i, line)| line.starts_with("APP_SERVER_START ").then_some(i))
            .collect();
        let viewer_starts: Vec<usize> = events
            .iter()
            .enumerate()
            .filter_map(|(i, line)| line.starts_with("VIEWER_START ").then_some(i))
            .collect();
        assert_eq!(
            app_starts.len(),
            1,
            "expected exactly ONE shared codex app-server spawn, got events: {events:?}"
        );
        assert_eq!(
            viewer_starts.len(),
            2,
            "expected two viewer spawns, got events: {events:?}"
        );
        assert!(
            app_starts[0] < viewer_starts[0] && app_starts[0] < viewer_starts[1],
            "shared codex app-server must start before any Codex viewer resumes: {events:?}"
        );

        let shared_dir = CodexAppServer::shared_dir_for_state_dir(&nexus_home);
        let pid_json: serde_json::Value = serde_json::from_str(
            std::fs::read_to_string(shared_dir.join("app-server.pid"))
                .unwrap()
                .trim(),
        )
        .unwrap();
        let shared_pid = pid_json["pid"].as_u64().unwrap() as u32;
        assert!(pid_json["scope_unit"]
            .as_str()
            .is_some_and(|u| u.starts_with(nexus_harness_codex::SHARED_APP_SERVER_SCOPE_PREFIX)));

        let repo = CodexRuntimeStateRepo::new(&store);
        let st_a = repo.find_by_runtime_id(&sid_a).await.unwrap().unwrap();
        let st_b = repo.find_by_runtime_id(&sid_b).await.unwrap().unwrap();
        assert_eq!(st_a.app_server_pid, Some(i64::from(shared_pid)));
        assert_eq!(st_b.app_server_pid, Some(i64::from(shared_pid)));
        assert_eq!(st_a.app_server_sock, Some(shared_sock.clone()));
        assert_eq!(st_b.app_server_sock, Some(shared_sock));

        state.shutdown_startup_revive_coordinator().await;
        sup.kill_all();
        wait_for(Duration::from_secs(3), "shared server exits", || async {
            !pid_is_alive(shared_pid)
        })
        .await;
        state.teardown_owned_transports_for_shutdown().await;
    });
}

async fn run_capped_surviving_codex_adoption_case(root: &Path, seed_backoff: bool) {
    install_fake_cgroup_reader(root);
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");
    let event_log = root.join("codex-events.log");
    let work = root.join("work_capped");
    std::fs::create_dir_all(&work).unwrap();

    let tid = if seed_backoff {
        "019d0000-0000-7000-8000-00000000880c"
    } else {
        "019d0000-0000-7000-8000-00000000880d"
    };
    write_named_resume_rollout(&codex_home, tid);

    let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(daemon.compatibility_store());

    // Daemon #1 launches a real scoped Codex agent on the shared server, then detaches gracefully.
    DaemonState::new(&store)
        .set_boot_epoch("t880_cap_boot_1", now())
        .await
        .unwrap();
    let state1 = AppState::wire_pty(store.clone(), &fast_config(true));
    state1.wait_for_runtime_identity_ready().await.unwrap();

    let resp = state1
        .launch_agent(
            SpawnRequest {
                kind: HarnessId::new("codex").unwrap(),
                name: Some("codex-capped".into()),
                identity_policy: None,
                cwd: Some(work.to_string_lossy().into_owned()),
                project: Some(PROJECT.into()),
                role: None,
                initial_prompt: None,
                resume: Some(tid.into()),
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
        .expect("launch codex-capped");
    let sid = resp.session_id;
    let row = Sessions::new(&store)
        .find_by_session_id(&sid)
        .await
        .unwrap()
        .unwrap();
    let aid = row.agent_id.clone().unwrap();

    let shared_dir = CodexAppServer::shared_dir_for_state_dir(&nexus_home);
    let pid_json: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(shared_dir.join("app-server.pid"))
            .unwrap()
            .trim(),
    )
    .unwrap();
    let shared_pid = pid_json["pid"].as_u64().unwrap() as u32;
    let viewer_pid = read_manifest(&nexus_home, &sid.0).unwrap().unwrap().pid;

    state1.shutdown_startup_revive_coordinator().await;
    state1.teardown_owned_transports_for_shutdown().await;
    drop(state1);

    assert!(pid_is_alive(shared_pid));
    assert!(pid_is_alive(viewer_pid));

    // Simulate a previously capped candidate whose durable active bit was retired (`active = 0`)
    // while BOTH its shared codex app-server AND its mux-host viewer are still alive!
    AgentRuntimes::new(&store).stop(&sid.0).await.unwrap();
    let ts = now();
    let mut cand = StartupReviveCandidate {
        runtime_id: sid.0.clone(),
        agent_id: aid.clone(),
        session_id: sid.0.clone(),
        harness: "codex".into(),
        transport: "codex-appserver".into(),
        state: if seed_backoff {
            StartupReviveCandidateState::Failed
        } else {
            StartupReviveCandidateState::Pending
        },
        attempts: 3,
        notice_status: StartupReviveNoticeStatus::None,
        reason_code: if seed_backoff {
            Some("max_attempts_exceeded".into())
        } else {
            None
        },
        supervision: None,
    };
    if seed_backoff {
        cand.supervision_transition(
            RuntimeSupervisionState::Backoff,
            Some(RuntimeSupervisionReason::RetryLimit),
            3,
            ts,
            Some(ts + 300_000),
        )
        .unwrap();
    }
    DaemonState::new(&store)
        .mutate_startup_revive_tx("seed_capped_codex", ts, |plan, _| {
            *plan = Some(StartupReviveState {
                boot_epoch: "t880_cap_boot_1".into(),
                candidates: vec![cand],
            });
        })
        .await
        .unwrap();

    // Daemon #2 boots with max_attempts = 3. It MUST dual-adopt the surviving shared server +
    // viewer immediately instead of sleeping 5 minutes in backoff or failing with
    // max_attempts_exceeded!
    DaemonState::new(&store)
        .set_boot_epoch("t880_cap_boot_2", now())
        .await
        .unwrap();
    let mut cfg2 = fast_config(true);
    cfg2.revive_max_attempts = 3;
    cfg2.revive_crash_loop_window_ms = 3_000;
    let state2 = AppState::wire_pty(store.clone(), &cfg2);
    state2.wait_for_runtime_identity_ready().await.unwrap();

    let adopted_ok = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Some(plan)) = DaemonState::new(&store).startup_revive_state().await {
                if let Some(c) = plan.candidates.iter().find(|c| c.runtime_id == sid.0) {
                    if c.state == StartupReviveCandidateState::Adopted {
                        return true;
                    }
                    if !seed_backoff && c.state == StartupReviveCandidateState::Failed {
                        return false;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or(false);

    let final_cand = DaemonState::new(&store)
        .startup_revive_state()
        .await
        .unwrap()
        .unwrap()
        .candidates
        .into_iter()
        .find(|c| c.runtime_id == sid.0)
        .unwrap();

    // Cleanup before asserting so a RED failure never leaks child processes.
    let sup2 = state2.pty_supervisor().unwrap();
    let bound_after = sup2.codex_transport().is_bound(&sid);
    let viewer_after = read_manifest(&nexus_home, &sid.0).unwrap().unwrap().pid;
    let events = read_event_log(&event_log);
    state2.shutdown_startup_revive_coordinator().await;
    sup2.kill_all();
    kill_pid_best_effort(viewer_pid);
    kill_pid_best_effort(shared_pid);
    state2.teardown_owned_transports_for_shutdown().await;

    assert!(
        adopted_ok,
        "capped surviving Codex candidate (seed_backoff={seed_backoff}) must adopt immediately, got candidate={final_cand:?}"
    );
    assert!(bound_after, "adopted Codex transport must be bound");
    assert_eq!(
        viewer_after, viewer_pid,
        "surviving mux-host viewer must be adopted in-place"
    );
    assert_eq!(
        final_cand.attempts, 3,
        "adoption must preserve prior failure counter until stability certification"
    );
    let app_starts = events
        .iter()
        .filter(|l| l.starts_with("APP_SERVER_START "))
        .count();
    assert_eq!(
        app_starts, 1,
        "adoption must not spawn a replacement codex app-server: {events:?}"
    );
}

#[test]
fn capped_backoff_codex_agent_adopts_live_surviving_shared_server_and_viewer() {
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "t880_capped_backoff_codex_agent_adopts_live_surviving_shared_server_and_viewer",
            "capped_backoff",
            None,
        );
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(run_capped_surviving_codex_adoption_case(&root, true));
}

#[test]
fn pending_capped_codex_agent_adopts_live_surviving_shared_server_and_viewer() {
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "t880_pending_capped_codex_agent_adopts_live_surviving_shared_server_and_viewer",
            "pending_capped",
            None,
        );
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(run_capped_surviving_codex_adoption_case(&root, false));
}

#[test]
fn revive_disabled_and_operator_stopped_never_prestart_shared_codex_server() {
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "t880_revive_disabled_and_operator_stopped_never_prestart_shared_codex_server",
            "guardrails",
            None,
        );
        return;
    };

    install_fake_cgroup_reader(&root);
    let home = root.join("home");
    let codex_home = home.join(".codex");
    let nexus_home = root.join("nh");
    let event_log = root.join("codex-events.log");
    let work = root.join("work_guard");
    std::fs::create_dir_all(&work).unwrap();
    let tid = "019d0000-0000-7000-8000-00000000880e";
    write_named_resume_rollout(&codex_home, tid);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let shared_sock = CodexAppServer::shared_socket_path_for_state_dir(&nexus_home);
        let sid = SessionId(format!("s_t880_guard_{}", std::process::id()));
        seed_named_codex_runtime(
            &store,
            "a_t880_guard",
            "codex-guard",
            &sid,
            tid,
            &work,
            &codex_home,
            &shared_sock,
            None,
        )
        .await;

        // 1. revive_on_startup = false must NOT spawn a shared Codex server.
        DaemonState::new(&store)
            .set_boot_epoch("t880_guard_1", now())
            .await
            .unwrap();
        let state1 = AppState::wire_pty(store.clone(), &fast_config(false));
        state1.wait_for_runtime_identity_ready().await.unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            read_event_log(&event_log).is_empty(),
            "revive_on_startup=false must never pre-start shared codex app-server"
        );
        state1.shutdown_startup_revive_coordinator().await;
        state1.teardown_owned_transports_for_shutdown().await;
        drop(state1);

        // 2. operator_stopped with revive_on_startup = true must NOT spawn a shared Codex server.
        DaemonState::new(&store)
            .record_startup_revive_operator_stop(&sid.0, Some("a_t880_guard"), now())
            .await
            .unwrap();
        DaemonState::new(&store)
            .set_boot_epoch("t880_guard_2", now())
            .await
            .unwrap();
        let state2 = AppState::wire_pty(store.clone(), &fast_config(true));
        state2.wait_for_runtime_identity_ready().await.unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            read_event_log(&event_log).is_empty(),
            "operator-stopped Codex agent must never pre-start shared codex app-server"
        );
        state2.shutdown_startup_revive_coordinator().await;
        state2.teardown_owned_transports_for_shutdown().await;
    });
}

#[test]
fn reboot_with_legacy_codex_home_prestarts_shared_server_on_machine_home_and_resumes_both() {
    let Some(root) = std::env::var_os(ENV_ROOT).map(PathBuf::from) else {
        spawn_child_case(
            "t880_reboot_with_legacy_codex_home_prestarts_shared_server_on_machine_home_and_resumes_both",
            "reboot_legacy_home",
            Some("1.8"),
        );
        return;
    };

    install_fake_cgroup_reader(&root);
    let home = root.join("home");
    let machine_codex_home = home.join(".codex");
    let nexus_home = root.join("nh");
    let work_legacy = root.join("work_legacy");
    let work_machine = root.join("work_machine");
    std::fs::create_dir_all(&work_legacy).unwrap();
    std::fs::create_dir_all(&work_machine).unwrap();

    let sid_legacy = SessionId(format!("s_t880_legacy_{}", std::process::id()));
    let sid_machine = SessionId(format!("s_t880_machine_{}", std::process::id()));
    let legacy_codex_home = nexus_home
        .join("codex-sessions")
        .join(&sid_legacy.0)
        .join("codex-home");
    std::fs::create_dir_all(&legacy_codex_home).unwrap();

    let tid_legacy = "019d0000-0000-7000-8000-00000000880e";
    let tid_machine = "019d0000-0000-7000-8000-00000000880f";
    // Legacy candidate's rollout lives ONLY in its legacy Nexus-managed codex-home,
    // while machine candidate's rollout lives in machine ~/.codex.
    write_named_resume_rollout(&legacy_codex_home, tid_legacy);
    write_named_resume_rollout(&machine_codex_home, tid_machine);

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let daemon = DaemonStore::open(root.join("nexus.db").to_str().unwrap())
            .await
            .unwrap();
        let store = Arc::new(daemon.compatibility_store());
        let shared_sock = CodexAppServer::shared_socket_path_for_state_dir(&nexus_home);

        // Seed legacy candidate FIRST so it is encountered first during boot target collection.
        seed_named_codex_runtime(
            &store,
            "a_t880_legacy",
            "codex-legacy",
            &sid_legacy,
            tid_legacy,
            &work_legacy,
            &legacy_codex_home,
            &shared_sock,
            None,
        )
        .await;
        seed_named_codex_runtime(
            &store,
            "a_t880_machine",
            "codex-machine",
            &sid_machine,
            tid_machine,
            &work_machine,
            &machine_codex_home,
            &shared_sock,
            None,
        )
        .await;

        let mut cfg = fast_config(true);
        cfg.revive_attempt_timeout_ms = 1_200;
        cfg.revive_max_attempts = 1;
        cfg.revive_max_concurrency = 2;

        DaemonState::new(&store)
            .set_boot_epoch("t880_reboot_legacy_1", now())
            .await
            .unwrap();
        let state = AppState::wire_pty(store.clone(), &cfg);
        state.wait_for_runtime_identity_ready().await.unwrap();

        wait_for(
            Duration::from_secs(10),
            "both legacy-home and machine-home Codex agents settle",
            || async {
                state.startup_revive_status().await.is_some_and(|s| {
                    s.pending == 0 && s.in_progress == 0 && (s.respawned + s.failed) == 2
                })
            },
        )
        .await;

        let status = state.startup_revive_status().await.unwrap();
        assert_eq!(
            (status.respawned, status.failed),
            (2, 0),
            "both legacy-home and machine-home Codex agents must resume cleanly onto the shared server on machine CODEX_HOME; status={status:?}"
        );
        let sup = state.pty_supervisor().unwrap();
        assert!(sup.codex_transport().is_bound(&sid_legacy));
        assert!(sup.codex_transport().is_bound(&sid_machine));

        let repo = CodexRuntimeStateRepo::new(&store);
        let st_legacy = repo.find_by_runtime_id(&sid_legacy).await.unwrap().unwrap();
        let st_machine = repo.find_by_runtime_id(&sid_machine).await.unwrap().unwrap();
        assert_eq!(st_legacy.app_server_pid, st_machine.app_server_pid);
        assert_eq!(
            st_legacy.codex_home.as_deref(),
            Some(machine_codex_home.as_path()),
            "legacy candidate must migrate and bind onto machine CODEX_HOME"
        );
        assert_eq!(
            st_machine.codex_home.as_deref(),
            Some(machine_codex_home.as_path()),
            "machine candidate must stay on machine CODEX_HOME"
        );

        state.shutdown_startup_revive_coordinator().await;
        sup.kill_all();
        state.teardown_owned_transports_for_shutdown().await;
    });
}
