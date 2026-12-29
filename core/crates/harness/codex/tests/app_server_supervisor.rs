//! Integration test for the Codex app-server supervisor.
//!
//! Uses the hermetic `fake_codex_app_server` binary (built from
//! `src/bin/fake_codex_app_server.rs`) in place of a real `codex` binary.
//! No network, no model, no real credentials needed.
//!
//! Run: `cargo test -p nexus-harness-codex --test app_server_supervisor`

use nexus_harness_codex::{
    CodexAppServer, RecordedProcessStatus, SocketProbeState, SupervisorOpts,
};

/// Path to the hermetic fake app-server binary, injected by Cargo because
/// `fake_codex_app_server` is a `[[bin]]` of `nexus-harness-codex`.
const FAKE_BIN: &str = env!("CARGO_BIN_EXE_fake_codex_app_server");

#[cfg(target_os = "linux")]
fn process_group_of(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let close = stat.rfind(')')?;
    let fields = stat[close + 1..].split_whitespace().collect::<Vec<_>>();
    fields.get(2)?.parse::<u32>().ok()
}

#[cfg(target_os = "linux")]
fn process_group_members(pgrp: u32) -> Vec<u32> {
    let mut members = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return members;
    };
    for entry in entries.flatten() {
        let Some(pid) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if process_group_of(pid) == Some(pgrp) {
            members.push(pid);
        }
    }
    members.sort_unstable();
    members
}

#[cfg(target_os = "linux")]
fn cleanup_process_group_for_failed_drop(pid: u32, pgid: u32) {
    const SIGTERM: i32 = 15;
    const SIGKILL: i32 = 9;

    extern "C" {
        fn kill(pid: i32, sig: i32) -> i32;
        fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
    }

    // SAFETY: The test-created process group is isolated by the supervisor's process_group(0).
    unsafe {
        let _ = kill(-(pgid as i32), SIGTERM);
    }
    std::thread::sleep(std::time::Duration::from_millis(100));
    if !process_group_members(pgid).is_empty() {
        // SAFETY: same isolated test process group as above.
        unsafe {
            let _ = kill(-(pgid as i32), SIGKILL);
        }
    }
    let mut status = 0;
    // SAFETY: `pid` is the direct child spawned by this test process. If it has already exited
    // or was reaped by the production drop path, waitpid will simply fail and the cleanup remains
    // best-effort.
    unsafe {
        let _ = waitpid(pid as i32, &mut status, 0);
    }
}

/// Build a unique temp directory path for this test run.
fn tempdir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nexus-supervisor-test-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ));
    std::fs::create_dir_all(&dir).expect("create test tempdir");
    dir
}

/// Clean up a temp directory created by `tempdir()`.
fn cleanup(dir: &std::path::Path) {
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn dropping_supervisor_reaps_owned_app_server_process_group() {
    let dir = tempdir("drop-reaps-process-group");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![],
    })
    .await
    .expect("fake app-server should start");

    let ledger = srv
        .process_ledger()
        .expect("spawned app-server should expose process ids");
    assert_eq!(
        ledger.os_pid, ledger.os_pgid,
        "process_group(0) should make the app-server the process-group leader"
    );
    assert!(
        process_group_members(ledger.os_pgid).contains(&ledger.os_pid),
        "process group {} should contain spawned fake app-server {} before drop",
        ledger.os_pgid,
        ledger.os_pid
    );

    drop(srv);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let members = process_group_members(ledger.os_pgid);
        if members.is_empty() {
            break;
        }
        if std::time::Instant::now() >= deadline {
            cleanup_process_group_for_failed_drop(ledger.os_pid, ledger.os_pgid);
            panic!(
                "dropping CodexAppServer leaked fake app-server process group {} with members {members:?}",
                ledger.os_pgid
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    cleanup(&dir);
}

// ---------------------------------------------------------------------------
// Test: start + readiness poll + assertions + shutdown
// ---------------------------------------------------------------------------

#[tokio::test]
async fn start_waits_until_initialize_round_trips() {
    let dir = tempdir("supervisor");
    let machine_home = tempdir("supervisor-machine-home");

    let opts = SupervisorOpts {
        // The fake binary accepts the same native app-server listen shape as real Codex.
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(machine_home.clone()),
        model: Some("gpt-5".to_string()),
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![],
    };

    let srv = CodexAppServer::start(opts)
        .await
        .expect("supervisor should start and complete initialize round-trip");

    // Unix exposes a socket file; Windows exposes a loopback WebSocket descriptor.
    #[cfg(unix)]
    assert!(
        srv.socket().exists(),
        "socket {:?} should exist after start()",
        srv.socket()
    );
    #[cfg(windows)]
    {
        let endpoint = srv.socket().to_string_lossy();
        assert!(
            endpoint.starts_with("ws://127.0.0.1:"),
            "Windows app-server endpoint must be loopback-only: {endpoint}"
        );
        let client = nexus_harness_codex::CodexAppServerClient::connect(
            srv.socket(),
            "windows-readiness-probe",
        )
        .await
        .expect("Windows loopback endpoint should accept a fresh initialized client");
        drop(client);
    }

    // The session directory is runtime-only. Authentication and provider configuration remain in
    // the explicitly selected machine-owned Codex home.
    assert!(
        !dir.join("codex-home").exists(),
        "launch must not create a session-local Codex home"
    );

    let pid_path = dir.join("app-server.pid");
    let pid_line = std::fs::read_to_string(&pid_path).expect("read app-server.pid");
    let pid_json: serde_json::Value =
        serde_json::from_str(pid_line.trim()).expect("pid sidecar must be JSON");
    let process_ledger = srv.process_ledger().expect("spawned process ledger");
    assert_eq!(pid_json["pid"], process_ledger.os_pid);
    assert_eq!(pid_json["pgid"], process_ledger.os_pgid);

    // Clean shutdown.
    srv.shutdown().await;
    assert!(
        !pid_path.exists(),
        "app-server.pid should be removed during shutdown"
    );

    cleanup(&dir);
    cleanup(&machine_home);
}

#[cfg(unix)]
#[tokio::test]
async fn start_adopts_existing_app_server_socket_without_owning_process() {
    let dir = tempdir("adopt-existing");

    let opts = SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: Some("gpt-5".to_string()),
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![],
    };

    let owner = CodexAppServer::start(opts.clone())
        .await
        .expect("owner start");
    let adopted = CodexAppServer::start(opts).await.expect("adopt existing");

    adopted.shutdown().await;
    let client = nexus_harness_codex::CodexAppServerClient::connect(owner.socket(), "probe")
        .await
        .expect("adopted handle shutdown must not kill existing app-server");
    drop(client);

    owner.shutdown().await;
    cleanup(&dir);
}

#[tokio::test]
async fn start_runs_app_server_in_requested_cwd() {
    let dir = tempdir("cwd-session");
    let launch_cwd = tempdir("launch-cwd");
    let probe = dir.join("cwd-probe.txt");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: Some(launch_cwd.clone()),
        env: vec![(
            "FAKE_CODEX_CWD_PROBE".to_string(),
            probe.to_string_lossy().into_owned(),
        )],
    })
    .await
    .expect("start with cwd");

    let observed = std::fs::read_to_string(&probe).expect("read cwd probe");
    assert_eq!(std::path::Path::new(observed.trim()), launch_cwd.as_path());

    srv.shutdown().await;
    cleanup(&dir);
    cleanup(&launch_cwd);
}

#[tokio::test]
async fn start_with_existing_codex_home_does_not_rewrite_user_config() {
    let dir = tempdir("external-home-session");
    let external_home = tempdir("external-codex-home");

    let srv = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(external_home.clone()),
        model: Some("gpt-5".to_string()),
        bus_mcp: Some(nexus_harness_codex::BusMcp {
            command: "nexus".to_string(),
            args: vec!["mcp".to_string()],
        }),
        mcp_hub: None,
        cwd: None,
        env: vec![],
    })
    .await
    .expect("start with external codex home");

    assert!(
        !external_home.join("config.toml").exists(),
        "external CODEX_HOME config.toml must not be created or rewritten"
    );
    assert!(
        dir.join("app-server.stderr.log").exists(),
        "app-server stderr log should live under the Nexus session dir"
    );

    srv.shutdown().await;
    cleanup(&dir);
    cleanup(&external_home);
}

#[test]
fn scoped_command_args_and_recorded_process_liveness_checks() {
    let codex_args = vec![
        "app-server".to_string(),
        "--listen".to_string(),
        "unix:///tmp/codex.sock".to_string(),
    ];
    let (prog, args) = nexus_harness_codex::app_server::supervisor::build_scoped_command_args(
        "nexus-codex-s_demo-123-1.scope",
        "/usr/bin/codex",
        &codex_args,
    );
    assert_eq!(prog, "systemd-run");
    assert_eq!(
        args,
        vec![
            "--user",
            "--scope",
            "--quiet",
            "--collect",
            "--unit=nexus-codex-s_demo-123-1.scope",
            "--property=Before=nexus-daemon.service",
            "--",
            "/usr/bin/codex",
            "app-server",
            "--listen",
            "unix:///tmp/codex.sock",
        ]
    );

    let dir = tempdir("recorded-alive");
    let sock = CodexAppServer::socket_path_for_session_dir(&dir);
    assert!(!CodexAppServer::is_recorded_process_alive(&sock));

    let pid_path = dir.join("app-server.pid");
    std::fs::write(&pid_path, "not-json").unwrap();
    assert!(!CodexAppServer::is_recorded_process_alive(&sock));

    // Legacy `{pid, pgid}` format without `scope_unit` remains backward-compatible.
    #[cfg(target_os = "linux")]
    {
        let pid = std::process::id();
        let ids = nexus_common::process_ids::runtime_process_ids_for_pid(pid).unwrap();
        std::fs::write(
            &pid_path,
            format!("{{\"pid\":{},\"pgid\":{}}}\n", ids.os_pid, ids.os_pgid),
        )
        .unwrap();
        assert!(CodexAppServer::is_recorded_process_alive(&sock));

        // Mismatched pgid (simulating PID reuse) must return false.
        std::fs::write(
            &pid_path,
            format!(
                "{{\"pid\":{},\"pgid\":{},\"scope_unit\":\"nexus-codex-s_demo-1-1.scope\"}}\n",
                ids.os_pid,
                ids.os_pgid.saturating_add(1),
            ),
        )
        .unwrap();
        assert!(!CodexAppServer::is_recorded_process_alive(&sock));
    }

    cleanup(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn scoped_detach_survives_drop_while_adopted_shutdown_is_nondestructive_and_terminate_owner_kills()
{
    use std::os::unix::fs::PermissionsExt as _;

    const CHILD_ENV: &str = "NEXUS_SUPERVISOR_SCOPED_DETACH_CHILD";
    const FAKE_CGROUP_ENV: &str = "NEXUS_SUPERVISOR_FAKE_CGROUP_DIR";
    if std::env::var_os(CHILD_ENV).is_none() {
        let dir = tempdir("scoped-detach-runner");
        let bin_dir = dir.join("bin");
        let fake_cgroup_dir = dir.join("fake-cgroup");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::create_dir_all(&fake_cgroup_dir).unwrap();
        let systemd_run = bin_dir.join("systemd-run");
        std::fs::write(
            &systemd_run,
            format!(
                "#!/bin/sh\nunit=\"\"\nwhile [ \"$#\" -gt 0 ]; do\n  case \"$1\" in\n    --unit=*) unit=\"${{1#--unit=}}\" ;;\n    --) shift; break ;;\n  esac\n  shift\ndone\nif [ -n \"$unit\" ]; then\n  printf '%s\\n' \"$unit\" > '{}'\"/$$\"\nfi\nexec \"$@\"\n",
                fake_cgroup_dir.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemd_run, std::fs::Permissions::from_mode(0o755)).unwrap();
        let systemctl = bin_dir.join("systemctl");
        std::fs::write(&systemctl, "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_val = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "scoped_detach_survives_drop_while_adopted_shutdown_is_nondestructive_and_terminate_owner_kills",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, dir.to_string_lossy().as_ref())
            .env(FAKE_CGROUP_ENV, fake_cgroup_dir.to_string_lossy().as_ref())
            .env("PATH", path_val)
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nexus-test-dbus")
            .env_remove("NEXUS_NO_SYSTEMD_SCOPE")
            .output()
            .expect("spawn child test");
        cleanup(&dir);
        assert!(
            output.status.success(),
            "child test failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ENV).unwrap());
    let fake_cgroup_dir = std::path::PathBuf::from(std::env::var_os(FAKE_CGROUP_ENV).unwrap());
    nexus_harness_codex::app_server::supervisor::set_test_cgroup_reader(Some(std::sync::Arc::new(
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
    let session_dir = root.join("s_scoped_1");
    std::fs::create_dir_all(&session_dir).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let opts = SupervisorOpts {
            mcp_hub: None,
            codex_exe: FAKE_BIN.to_string(),
            session_dir: session_dir.clone(),
            codex_home: Some(root.join("codex-home")),
            model: None,
            bus_mcp: None,
            cwd: None,
            env: vec![
                ("NEXUS_SESSION_ID".to_string(), "s_scoped_1".to_string()),
                ("NEXUS_NAME".to_string(), "codex-test".to_string()),
            ],
        };

        let mut srv = CodexAppServer::start(opts.clone())
            .await
            .expect("start scoped app-server");
        let unit = srv
            .scope_unit()
            .expect("scoped start must record scope_unit")
            .to_string();
        assert!(
            unit.starts_with("nexus-codex-s_scoped_1-") && unit.ends_with(".scope"),
            "unexpected scope unit: {unit}"
        );
        assert!(srv.is_detached_survivable());

        let ledger = srv.process_ledger().expect("process ledger");
        let pid_path = session_dir.join("app-server.pid");
        let pid_json: serde_json::Value =
            serde_json::from_str(std::fs::read_to_string(&pid_path).unwrap().trim()).unwrap();
        assert_eq!(pid_json["pid"], ledger.os_pid);
        assert_eq!(pid_json["pgid"], ledger.os_pgid);
        assert_eq!(pid_json["scope_unit"], unit);
        assert!(CodexAppServer::is_recorded_process_alive(srv.socket()));

        // Detach and drop: process, socket, and pid sidecar must survive intact.
        assert!(srv.detach());
        let sock = srv.socket().to_path_buf();
        drop(srv);
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        assert!(sock.exists(), "detach drop must preserve codex.sock");
        assert!(
            pid_path.exists(),
            "detach drop must preserve app-server.pid"
        );
        assert!(CodexAppServer::is_recorded_process_alive(&sock));

        // Adopt existing: shutdown() must remain non-destructive.
        let adopted = CodexAppServer::adopt_existing_only(&opts)
            .await
            .expect("adopt_existing_only")
            .expect("live scoped app-server must be adoptable");
        assert!(adopted.adopted_existing());
        assert_eq!(adopted.process_ledger(), Some(ledger));
        assert_eq!(adopted.scope_unit(), Some(unit.as_str()));
        adopted.shutdown().await;
        assert!(CodexAppServer::is_recorded_process_alive(&sock));
        assert!(
            CodexAppServer::probe_existing_socket(&sock).await.unwrap(),
            "adopted shutdown() must not kill the app-server"
        );

        // Explicit terminate_owner() on an adopted sole-owner handle kills it and cleans files.
        let mut sole_owner = CodexAppServer::adopt_existing_only(&opts)
            .await
            .expect("re-adopt")
            .expect("still live");
        sole_owner.terminate_owner().await;

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while CodexAppServer::is_recorded_process_alive(&sock)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            !CodexAppServer::is_recorded_process_alive(&sock),
            "terminate_owner() must terminate the adopted sole-owner process"
        );
        assert!(!sock.exists(), "terminate_owner() must unlink codex.sock");
        assert!(
            !pid_path.exists(),
            "terminate_owner() must unlink app-server.pid"
        );
    });
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn non_scoped_app_server_refuses_detach_and_kills_on_drop() {
    let dir = tempdir("non-scoped-detach");
    let srv = CodexAppServer::start(SupervisorOpts {
        mcp_hub: None,
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        cwd: None,
        env: vec![("NEXUS_NO_SYSTEMD_SCOPE".to_string(), "true".to_string())],
    })
    .await
    .expect("start non-scoped app-server");
    assert!(srv.scope_unit().is_none());
    assert!(!srv.is_detached_survivable());

    let mut srv = srv;
    assert!(!srv.detach(), "non-scoped handle must refuse detach()");
    let sock = srv.socket().to_path_buf();
    let ledger = srv.process_ledger().expect("ledger");
    drop(srv);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while nexus_common::process_ids::runtime_process_ids_for_pid(ledger.os_pid).is_some()
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        nexus_common::process_ids::runtime_process_ids_for_pid(ledger.os_pid).is_none(),
        "non-scoped drop must still kill owned app-server"
    );
    assert!(!sock.exists());
    cleanup(&dir);
}

#[cfg(unix)]
#[test]
fn recorded_process_status_distinguishes_alive_dead_and_unknown() {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = tempdir("recorded-status");
    let sock = CodexAppServer::socket_path_for_session_dir(&dir);
    let pid_path = dir.join("app-server.pid");

    assert!(matches!(
        CodexAppServer::recorded_process_status(&sock),
        RecordedProcessStatus::Unknown(_)
    ));

    std::fs::write(&pid_path, "not-json\n").unwrap();
    assert!(matches!(
        CodexAppServer::recorded_process_status(&sock),
        RecordedProcessStatus::Unknown(_)
    ));

    // Symlink sidecar must be rejected as Unknown.
    let _ = std::fs::remove_file(&pid_path);
    let target = dir.join("real.pid");
    std::fs::write(&target, "{\"pid\":1,\"pgid\":1}\n").unwrap();
    std::os::unix::fs::symlink(&target, &pid_path).unwrap();
    assert!(matches!(
        CodexAppServer::recorded_process_status(&sock),
        RecordedProcessStatus::Unknown(_)
    ));
    let _ = std::fs::remove_file(&pid_path);

    // Unreadable sidecar must be Unknown (not ProvenDead).
    std::fs::write(&pid_path, "{\"pid\":1,\"pgid\":1}\n").unwrap();
    std::fs::set_permissions(&pid_path, std::fs::Permissions::from_mode(0o000)).unwrap();
    let unreadable_status = CodexAppServer::recorded_process_status(&sock);
    std::fs::set_permissions(&pid_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(
        matches!(unreadable_status, RecordedProcessStatus::Unknown(_)),
        "expected Unknown for unreadable sidecar, got {unreadable_status:?}"
    );

    // Live current process with matching start_time_ticks -> Alive.
    let ident = nexus_common::process_ids::process_identity_for_pid(std::process::id()).unwrap();
    std::fs::write(
        &pid_path,
        format!(
            "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
            ident.ids.os_pid,
            ident.ids.os_pgid,
            ident.start_time_ticks.unwrap_or(0)
        ),
    )
    .unwrap();
    assert_eq!(
        CodexAppServer::recorded_process_status(&sock),
        RecordedProcessStatus::Alive(ident.ids)
    );

    // Start-time mismatch (simulating PID+PGID reuse) -> ProvenDead.
    std::fs::write(
        &pid_path,
        format!(
            "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{}}}\n",
            ident.ids.os_pid,
            ident.ids.os_pgid,
            ident.start_time_ticks.unwrap_or(0).saturating_add(99)
        ),
    )
    .unwrap();
    assert!(matches!(
        CodexAppServer::recorded_process_status(&sock),
        RecordedProcessStatus::ProvenDead(_)
    ));

    // Genuinely exited child -> ProvenDead with exact witness.
    let mut exited = std::process::Command::new("true").spawn().unwrap();
    let exited_pid = exited.id();
    let _ = exited.wait().unwrap();
    std::fs::write(
        &pid_path,
        format!("{{\"pid\":{exited_pid},\"pgid\":{exited_pid},\"start_time_ticks\":42}}\n"),
    )
    .unwrap();
    match CodexAppServer::recorded_process_status(&sock) {
        RecordedProcessStatus::ProvenDead(w) => {
            assert_eq!(w.pid, exited_pid);
            assert_eq!(w.pgid, exited_pid);
            assert_eq!(w.start_time_ticks, Some(42));
        }
        other => panic!("expected ProvenDead, got {other:?}"),
    }

    cleanup(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn probe_socket_state_treats_stalled_listener_as_uncertain() {
    let dir = tempdir("probe-state");
    let sock = CodexAppServer::socket_path_for_session_dir(&dir);

    assert_eq!(
        CodexAppServer::probe_socket_state(&sock).await,
        SocketProbeState::AbsentOrRefused
    );

    // Stalled listener accepts UDS stream and never replies to upgrade/initialize.
    let listener = tokio::net::UnixListener::bind(&sock).unwrap();
    let accept_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    let state = CodexAppServer::probe_socket_state(&sock).await;
    assert!(
        matches!(state, SocketProbeState::Uncertain(_)),
        "stalled listener must yield SocketProbeState::Uncertain, got {state:?}"
    );

    accept_task.abort();
    cleanup(&dir);
}

#[test]
fn parse_linux_scope_unit_from_cgroup_validates_prefix_and_rejects_foreign_segments() {
    use nexus_harness_codex::app_server::supervisor::parse_linux_scope_unit_from_cgroup;

    let valid =
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-codex-s_1-123-1.scope\n";
    assert_eq!(
        parse_linux_scope_unit_from_cgroup(valid, "nexus-codex-").as_deref(),
        Some("nexus-codex-s_1-123-1.scope")
    );
    assert_eq!(
        parse_linux_scope_unit_from_cgroup(valid, "nexus-mux-"),
        None
    );

    let foreign =
        "0::/user.slice/user-1000.slice/user@1000.service/app.slice/nexus-daemon.service\n";
    assert_eq!(
        parse_linux_scope_unit_from_cgroup(foreign, "nexus-codex-"),
        None
    );

    let traversal = "0::/user.slice/nexus-codex-..evil.scope\n";
    assert_eq!(
        parse_linux_scope_unit_from_cgroup(traversal, "nexus-codex-"),
        None
    );
}

#[cfg(unix)]
#[tokio::test]
async fn adopted_handle_retirement_never_removes_replacement_server_endpoints() {
    let dir = tempdir("adopted-retire-replacement");
    let opts = SupervisorOpts {
        mcp_hub: None,
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("codex-home")),
        model: None,
        bus_mcp: None,
        cwd: None,
        env: vec![("NEXUS_NO_SYSTEMD_SCOPE".to_string(), "1".to_string())],
    };

    // Start server A, adopt it via a separate handle, then kill server A directly.
    let mut server_a = CodexAppServer::start(opts.clone()).await.expect("start A");
    let pid_a = server_a.process_ledger().unwrap().os_pid;
    let mut adopted_a = CodexAppServer::adopt_existing_only(&opts)
        .await
        .expect("adopt A")
        .expect("A adoptable");
    assert!(adopted_a.adopted_existing());

    // Disarm A's Drop and kill A directly without going through adopted_a.
    server_a.disarm_drop_for_test();
    drop(server_a);
    // SAFETY: test kills its own isolated fake app-server child A.
    unsafe {
        libc::kill(pid_a as libc::pid_t, libc::SIGKILL);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while nexus_common::process_ids::process_identity_for_pid(pid_a).is_some_and(|i| i.is_live)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // Start replacement server B at the exact same deterministic codex.sock & app-server.pid.
    let server_b = CodexAppServer::start(opts).await.expect("start B");
    let pid_b = server_b.process_ledger().unwrap().os_pid;
    assert_ne!(pid_a, pid_b);

    // Retiring the stale adopted handle for A must leave B, its socket, and its PID file intact!
    adopted_a.terminate_owner().await;

    assert!(
        server_b.socket().exists(),
        "replacement codex.sock must survive"
    );
    assert!(
        dir.join("app-server.pid").exists(),
        "replacement app-server.pid must survive"
    );
    let pid_json: serde_json::Value = serde_json::from_str(
        std::fs::read_to_string(dir.join("app-server.pid"))
            .unwrap()
            .trim(),
    )
    .unwrap();
    assert_eq!(pid_json["pid"], pid_b);
    assert_eq!(
        CodexAppServer::probe_socket_state(server_b.socket()).await,
        SocketProbeState::Live
    );

    server_b.shutdown().await;
    cleanup(&dir);
}

#[cfg(target_os = "linux")]
#[test]
fn adopted_handle_ignores_unattested_scope_unit_and_never_invokes_systemctl() {
    use std::os::unix::fs::PermissionsExt as _;

    const CHILD_ENV: &str = "NEXUS_UNATTESTED_SCOPE_CHILD";
    if std::env::var_os(CHILD_ENV).is_none() {
        let dir = tempdir("unattested-scope-runner");
        let bin_dir = dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let systemctl_log = dir.join("systemctl.log");
        let systemctl = bin_dir.join("systemctl");
        std::fs::write(
            &systemctl,
            format!(
                "#!/bin/sh\necho \"$@\" >> '{}'\nexit 0\n",
                systemctl_log.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_val = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "adopted_handle_ignores_unattested_scope_unit_and_never_invokes_systemctl",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, dir.to_string_lossy().as_ref())
            .env("PATH", path_val)
            .env("NEXUS_NO_SYSTEMD_SCOPE", "1")
            .output()
            .expect("spawn child test");
        cleanup(&dir);
        assert!(
            output.status.success(),
            "child test failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ENV).unwrap());
    let session_dir = root.join("session");
    std::fs::create_dir_all(&session_dir).unwrap();
    let systemctl_log = root.join("systemctl.log");

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let opts = SupervisorOpts {
            mcp_hub: None,
            codex_exe: FAKE_BIN.to_string(),
            session_dir: session_dir.clone(),
            codex_home: Some(root.join("codex-home")),
            model: None,
            bus_mcp: None,
            cwd: None,
            env: vec![("NEXUS_NO_SYSTEMD_SCOPE".to_string(), "1".to_string())],
        };
        let mut srv = CodexAppServer::start(opts.clone()).await.unwrap();
        let ledger = srv.process_ledger().unwrap();
        let ident = nexus_common::process_ids::process_identity_for_pid(ledger.os_pid).unwrap();
        // Inject a forged scope_unit in app-server.pid that is NOT present in /proc/<pid>/cgroup.
        std::fs::write(
            session_dir.join("app-server.pid"),
            format!(
                "{{\"pid\":{},\"pgid\":{},\"start_time_ticks\":{},\"scope_unit\":\"nexus-codex-fake-999.scope\"}}\n",
                ident.ids.os_pid,
                ident.ids.os_pgid,
                ident.start_time_ticks.unwrap()
            ),
        )
        .unwrap();

        let mut adopted = CodexAppServer::adopt_existing_only(&opts)
            .await
            .unwrap()
            .expect("adopt");
        assert!(
            adopted.scope_unit().is_none(),
            "unattested sidecar scope_unit must NOT be adopted"
        );
        assert!(!adopted.is_detached_survivable());

        srv.disarm_drop_for_test();
        drop(srv);
        adopted.terminate_owner().await;
        assert!(
            !systemctl_log.exists(),
            "terminate_owner must NEVER call systemctl on an unattested scope"
        );
    });
}

#[cfg(target_os = "linux")]
#[test]
fn hanging_systemd_run_probe_times_out_nonblocking_and_reaps_child() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const CHILD_ENV: &str = "NEXUS_HANG_SYSTEMD_RUN_CHILD";
    if std::env::var_os(CHILD_ENV).is_none() {
        let dir = tempdir("hang-systemd-run");
        let bin_dir = dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let hang_pid = dir.join("hang.pid");
        let systemd_run = bin_dir.join("systemd-run");
        std::fs::write(
            &systemd_run,
            format!(
                "#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n",
                hang_pid.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemd_run, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_val = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "hanging_systemd_run_probe_times_out_nonblocking_and_reaps_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, dir.to_string_lossy().as_ref())
            .env("PATH", path_val)
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nexus-test-dbus")
            .output()
            .expect("spawn child test");
        cleanup(&dir);
        assert!(
            output.status.success(),
            "child test failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ENV).unwrap());
    let hang_pid = root.join("hang.pid");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_bg = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                ticks_bg.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        });

        let started = std::time::Instant::now();
        let available =
            nexus_harness_codex::app_server::supervisor::probe_systemd_user_scope_with_timeout(
                std::time::Duration::from_millis(250),
            )
            .await;
        let elapsed = started.elapsed();
        ticker.abort();

        assert!(!available, "hanging systemd-run probe must return false");
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "hanging probe took too long: {elapsed:?}"
        );
        assert!(
            ticks.load(Ordering::Relaxed) >= 3,
            "sibling Tokio task must make progress while probe runs"
        );
        let pid: u32 = std::fs::read_to_string(&hang_pid)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            nexus_common::process_ids::process_identity_for_pid(pid).is_none(),
            "timed-out systemd-run PID {pid} must be killed and reaped"
        );
    });
}

#[cfg(target_os = "linux")]
#[test]
fn hanging_systemctl_stop_and_drop_are_bounded_and_reap_children() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const CHILD_ENV: &str = "NEXUS_HANG_SYSTEMCTL_CHILD";
    const FAKE_CGROUP_ENV: &str = "NEXUS_HANG_SYSTEMCTL_CGROUP";
    if std::env::var_os(CHILD_ENV).is_none() {
        let dir = tempdir("hang-systemctl");
        let bin_dir = dir.join("bin");
        let fake_cgroup_dir = dir.join("fake-cgroup");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::create_dir_all(&fake_cgroup_dir).unwrap();
        let hang_pid = dir.join("systemctl.pid");

        let systemd_run = bin_dir.join("systemd-run");
        std::fs::write(
            &systemd_run,
            format!(
                "#!/bin/sh\nunit=\"\"\nwhile [ \"$#\" -gt 0 ]; do\n  case \"$1\" in\n    --unit=*) unit=\"${{1#--unit=}}\" ;;\n    --) shift; break ;;\n  esac\n  shift\ndone\nif [ -n \"$unit\" ]; then\n  printf '%s\\n' \"$unit\" > '{}'\"/$$\"\nfi\nexec \"$@\"\n",
                fake_cgroup_dir.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemd_run, std::fs::Permissions::from_mode(0o755)).unwrap();

        let systemctl = bin_dir.join("systemctl");
        std::fs::write(
            &systemctl,
            format!(
                "#!/bin/sh\necho $$ > '{}'\nexec sleep 60\n",
                hang_pid.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_val = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "hanging_systemctl_stop_and_drop_are_bounded_and_reap_children",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, dir.to_string_lossy().as_ref())
            .env(FAKE_CGROUP_ENV, fake_cgroup_dir.to_string_lossy().as_ref())
            .env("PATH", path_val)
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nexus-test-dbus")
            .env_remove("NEXUS_NO_SYSTEMD_SCOPE")
            .output()
            .expect("spawn child test");
        cleanup(&dir);
        assert!(
            output.status.success(),
            "child test failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ENV).unwrap());
    let fake_cgroup_dir = std::path::PathBuf::from(std::env::var_os(FAKE_CGROUP_ENV).unwrap());
    let hang_pid = root.join("systemctl.pid");
    nexus_harness_codex::app_server::supervisor::set_test_cgroup_reader(Some(Arc::new(
        move |pid| {
            let unit = std::fs::read_to_string(fake_cgroup_dir.join(pid.to_string())).ok()?;
            Some(format!(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/{}\n",
                unit.trim()
            ))
        },
    )));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_bg = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                ticks_bg.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        });

        let started = std::time::Instant::now();
        let stopped = nexus_harness_codex::app_server::supervisor::stop_scope_unit_bounded_async(
            "nexus-codex-hang.scope",
            std::time::Duration::from_millis(250),
        )
        .await;
        assert!(!stopped);
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        assert!(ticks.load(Ordering::Relaxed) >= 3);
        let pid: u32 = std::fs::read_to_string(&hang_pid)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            nexus_common::process_ids::process_identity_for_pid(pid).is_none(),
            "timed-out systemctl stop PID {pid} must be killed and reaped"
        );
        ticker.abort();

        // Dropping a scoped handle while `systemctl` hangs must NOT block the runtime thread!
        let _ = std::fs::remove_file(&hang_pid);
        let session_dir = root.join("s_drop");
        std::fs::create_dir_all(&session_dir).unwrap();
        let srv = CodexAppServer::start(SupervisorOpts {
            mcp_hub: None,
            codex_exe: FAKE_BIN.to_string(),
            session_dir,
            codex_home: Some(root.join("codex-home")),
            model: None,
            bus_mcp: None,
            cwd: None,
            env: vec![("NEXUS_SESSION_ID".to_string(), "s_drop".to_string())],
        })
        .await
        .unwrap();
        assert!(srv.scope_unit().is_some());

        let drop_started = std::time::Instant::now();
        drop(srv);
        assert!(
            drop_started.elapsed() < std::time::Duration::from_millis(900),
            "Drop must not block waiting on hanging systemctl (took {:?})",
            drop_started.elapsed()
        );
        // Allow the detached background stop thread's 1.5s budget to kill & reap its fake systemctl.
        tokio::time::sleep(std::time::Duration::from_millis(1700)).await;
        if let Ok(raw) = std::fs::read_to_string(&hang_pid) {
            if let Ok(pid) = raw.trim().parse::<u32>() {
                assert!(
                    nexus_common::process_ids::process_identity_for_pid(pid).is_none(),
                    "Drop's bounded scope-stop thread must reap hanging systemctl {pid}"
                );
            }
        }
    });
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn supervision_liveness_reports_zombie_adopted_handle_as_dead() {
    use std::os::unix::process::CommandExt as _;

    let dir = tempdir("zombie-adopted-liveness");
    let sock = CodexAppServer::socket_path_for_session_dir(&dir);
    let codex_home = dir.join("codex-home");
    std::fs::create_dir_all(&codex_home).unwrap();

    // Spawn fake app-server directly without a background waiter so SIGKILL leaves a kernel zombie.
    let mut cmd = std::process::Command::new(FAKE_BIN);
    cmd.args([
        "app-server",
        "--listen",
        &format!("unix://{}", sock.display()),
    ])
    .env("CODEX_HOME", &codex_home)
    .stdin(std::process::Stdio::null())
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::null())
    .process_group(0);
    let mut child = cmd.spawn().unwrap();
    let pid = child.id();

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !matches!(
        CodexAppServer::probe_socket_state(&sock).await,
        SocketProbeState::Live
    ) && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    let opts = SupervisorOpts {
        mcp_hub: None,
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(codex_home),
        model: None,
        bus_mcp: None,
        cwd: None,
        env: vec![("NEXUS_NO_SYSTEMD_SCOPE".to_string(), "1".to_string())],
    };
    let adopted = CodexAppServer::adopt_existing_only(&opts)
        .await
        .unwrap()
        .expect("live direct app-server must be adoptable");
    assert!(adopted.try_is_alive());

    // Kill without waiting so `pid` becomes a kernel zombie 'Z'.
    // SAFETY: isolated child spawned by this test.
    unsafe {
        libc::kill(pid as libc::pid_t, libc::SIGKILL);
    }
    let z_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while nexus_common::process_ids::process_identity_for_pid(pid).is_some_and(|i| i.is_live)
        && std::time::Instant::now() < z_deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        nexus_common::process_ids::process_identity_for_pid(pid).is_some_and(|i| !i.is_live),
        "unwaited killed child must be observed as zombie 'Z'"
    );
    assert!(
        !adopted.try_is_alive(),
        "supervision liveness must report zombie adopted handle as dead (false)"
    );

    let _ = child.wait();
    cleanup(&dir);
}

#[test]
fn classify_recorded_process_status_fails_closed_on_probe_uncertainty_and_same_generation_pgid_change(
) {
    use nexus_common::process_ids::{ProcessIdentity, ProcessIdentityProbe, RuntimeProcessIds};
    use nexus_harness_codex::app_server::supervisor::classify_recorded_process_status;
    use nexus_harness_codex::AppServerPidFile;

    let record = AppServerPidFile {
        pid: 1234,
        pgid: 4321,
        start_time_ticks: Some(777),
        socket_dev: Some(1),
        socket_ino: Some(2),
        scope_unit: None,
        codex_home: None,
    };

    // Proc read error, malformed stat, and unsupported non-Linux probes must NEVER certify death.
    for reason in [
        "read /proc/1234/stat: permission denied",
        "malformed /proc/1234/stat",
        "process identity probe unsupported on this platform",
    ] {
        let status = classify_recorded_process_status(
            &record,
            11,
            22,
            ProcessIdentityProbe::Unavailable(reason.to_string()),
        );
        assert!(
            matches!(status, RecordedProcessStatus::Unknown(_)),
            "probe uncertainty ({reason}) must fail closed as Unknown, got {status:?}"
        );
    }

    // Same-generation live process that changed PGID must fail closed as Unknown (not ProvenDead).
    let same_gen_changed_pgid = ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: 1234,
            os_pgid: 9999,
        },
        start_time_ticks: Some(777),
        is_live: true,
    };
    let status = classify_recorded_process_status(
        &record,
        11,
        22,
        ProcessIdentityProbe::Found(same_gen_changed_pgid),
    );
    assert!(
        matches!(status, RecordedProcessStatus::Unknown(_)),
        "same-generation live process with changed PGID must NOT certify death, got {status:?}"
    );

    // Same-generation zombie/mid-exit must also fail closed as Unknown.
    let same_gen_zombie = ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: 1234,
            os_pgid: 4321,
        },
        start_time_ticks: Some(777),
        is_live: false,
    };
    assert!(matches!(
        classify_recorded_process_status(
            &record,
            11,
            22,
            ProcessIdentityProbe::Found(same_gen_zombie)
        ),
        RecordedProcessStatus::Unknown(_)
    ));

    // Same-generation live process with matching PGID -> Alive.
    let same_gen_live = ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: 1234,
            os_pgid: 4321,
        },
        start_time_ticks: Some(777),
        is_live: true,
    };
    assert_eq!(
        classify_recorded_process_status(
            &record,
            11,
            22,
            ProcessIdentityProbe::Found(same_gen_live)
        ),
        RecordedProcessStatus::Alive(RuntimeProcessIds {
            os_pid: 1234,
            os_pgid: 4321,
        })
    );

    // Legacy record without start_time_ticks and changed PGID must also fail closed as Unknown.
    let legacy_record = AppServerPidFile {
        pid: 1234,
        pgid: 4321,
        start_time_ticks: None,
        socket_dev: None,
        socket_ino: None,
        scope_unit: None,
        codex_home: None,
    };
    assert!(matches!(
        classify_recorded_process_status(
            &legacy_record,
            11,
            22,
            ProcessIdentityProbe::Found(same_gen_changed_pgid)
        ),
        RecordedProcessStatus::Unknown(_)
    ));

    // Positive start-time generation replacement -> ProvenDead with exact witness.
    let replaced_gen = ProcessIdentity {
        ids: RuntimeProcessIds {
            os_pid: 1234,
            os_pgid: 4321,
        },
        start_time_ticks: Some(888),
        is_live: true,
    };
    match classify_recorded_process_status(
        &record,
        11,
        22,
        ProcessIdentityProbe::Found(replaced_gen),
    ) {
        RecordedProcessStatus::ProvenDead(w) => {
            assert_eq!(w.pid, 1234);
            assert_eq!(w.pgid, 4321);
            assert_eq!(w.start_time_ticks, Some(777));
            assert_eq!(w.pid_file_dev, 11);
            assert_eq!(w.pid_file_ino, 22);
        }
        other => panic!("expected ProvenDead on generation replacement, got {other:?}"),
    }

    // Positive disappearance -> ProvenDead with exact witness.
    match classify_recorded_process_status(&record, 11, 22, ProcessIdentityProbe::NotFound) {
        RecordedProcessStatus::ProvenDead(w) => {
            assert_eq!(w.pid, 1234);
            assert_eq!(w.pgid, 4321);
            assert_eq!(w.start_time_ticks, Some(777));
            assert_eq!(w.pid_file_dev, 11);
            assert_eq!(w.pid_file_ino, 22);
        }
        other => panic!("expected ProvenDead on NotFound, got {other:?}"),
    }
}

#[test]
fn bounded_command_separates_caller_deadline_from_retained_delayed_reap() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use nexus_harness_codex::app_server::supervisor::{
        run_bounded_wait_with_retained_reap, BoundedCommandOutcome,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let killed = Arc::new(AtomicBool::new(false));
        let reaped = Arc::new(AtomicBool::new(false));
        let ticks = Arc::new(AtomicUsize::new(0));

        let ticks_bg = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                ticks_bg.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        let killed_mark = killed.clone();
        let reaped_bg = reaped.clone();
        let started = std::time::Instant::now();
        let outcome = run_bounded_wait_with_retained_reap(
            Duration::from_millis(200),
            std::future::pending::<Result<bool, ()>>(),
            move || {
                killed_mark.store(true, Ordering::SeqCst);
            },
            async move {
                tokio::time::sleep(Duration::from_millis(800)).await;
                reaped_bg.store(true, Ordering::SeqCst);
            },
        )
        .await;
        let elapsed = started.elapsed();

        assert_eq!(outcome, BoundedCommandOutcome::TimedOutReapPending);
        assert!(
            elapsed < Duration::from_millis(450),
            "caller must return strictly within bounded budget despite 800ms delayed reap (took {elapsed:?})"
        );
        assert!(
            killed.load(Ordering::SeqCst),
            "start_kill must be invoked immediately on timeout"
        );
        assert!(
            !reaped.load(Ordering::SeqCst),
            "reap must still be pending when caller returns at deadline"
        );
        assert!(
            ticks.load(Ordering::Relaxed) >= 4,
            "sibling Tokio task must continue ticking concurrently"
        );

        tokio::time::sleep(Duration::from_millis(900)).await;
        ticker.abort();
        assert!(
            reaped.load(Ordering::SeqCst),
            "retained background reaper must complete delayed reap without abandoning ownership"
        );
    });
}

#[cfg(target_os = "linux")]
#[test]
fn production_bounded_runner_cancellation_before_budget_kills_group_and_reaps() {
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    const CHILD_ENV: &str = "NEXUS_SUPERVISOR_CANCEL_RUNNER_CHILD";
    if std::env::var_os(CHILD_ENV).is_none() {
        let dir = tempdir("cancel-runner");
        let bin_dir = dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        let probe_root_pid = dir.join("probe-root.pid");
        let probe_child_pid = dir.join("probe-child.pid");
        let systemd_run = bin_dir.join("systemd-run");
        std::fs::write(
            &systemd_run,
            format!(
                "#!/bin/sh\n\
                 echo $$ > '{}'\n\
                 sleep 60 </dev/null >/dev/null 2>&1 &\n\
                 echo $! > '{}'\n\
                 wait\n",
                probe_root_pid.display(),
                probe_child_pid.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemd_run, std::fs::Permissions::from_mode(0o755)).unwrap();

        let stop_root_pid = dir.join("stop-root.pid");
        let stop_child_pid = dir.join("stop-child.pid");
        let systemctl = bin_dir.join("systemctl");
        std::fs::write(
            &systemctl,
            format!(
                "#!/bin/sh\n\
                 echo $$ > '{}'\n\
                 sleep 60 </dev/null >/dev/null 2>&1 &\n\
                 echo $! > '{}'\n\
                 wait\n",
                stop_root_pid.display(),
                stop_child_pid.display(),
            ),
        )
        .unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o755)).unwrap();

        let path_val = format!(
            "{}:{}",
            bin_dir.display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "production_bounded_runner_cancellation_before_budget_kills_group_and_reaps",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, dir.to_string_lossy().as_ref())
            .env("PATH", path_val)
            .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/nexus-test-dbus")
            .env_remove("NEXUS_NO_SYSTEMD_SCOPE")
            .output()
            .expect("spawn cancellation test child");
        cleanup(&dir);
        assert!(
            output.status.success(),
            "child test failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let root = std::path::PathBuf::from(std::env::var_os(CHILD_ENV).unwrap());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_bg = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                ticks_bg.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });

        let wait_pid_file = |path: std::path::PathBuf| async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            loop {
                if let Ok(raw) = std::fs::read_to_string(&path) {
                    if let Ok(pid) = raw.trim().parse::<u32>() {
                        return pid;
                    }
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "timed out waiting for pid file {}",
                    path.display()
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };

        let assert_gone_and_reaped = |pid: u32, label: &'static str| async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while nexus_common::process_ids::runtime_process_ids_for_pid(pid).is_some()
                && std::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(
                nexus_common::process_ids::runtime_process_ids_for_pid(pid).is_none(),
                "{label} pid {pid} must be killed and reaped after cancellation"
            );
        };

        // 1. Cancel production `probe_systemd_user_scope_with_timeout` well before its 30s budget.
        let started = std::time::Instant::now();
        let probe_handle = tokio::spawn(async {
            nexus_harness_codex::app_server::supervisor::probe_systemd_user_scope_with_timeout(
                Duration::from_secs(30),
            )
            .await
        });
        let probe_root_pid = wait_pid_file(root.join("probe-root.pid")).await;
        let probe_child_pid = wait_pid_file(root.join("probe-child.pid")).await;
        let ticks_before = ticks.load(Ordering::Relaxed);
        probe_handle.abort();
        let _ = probe_handle.await;
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "probe cancellation must complete promptly well before 30s budget"
        );
        assert_gone_and_reaped(probe_root_pid, "cancelled systemd-run helper").await;
        assert_gone_and_reaped(probe_child_pid, "cancelled systemd-run child").await;

        // 2. Cancel production `stop_scope_unit_bounded_async` well before its 30s budget.
        let started_stop = std::time::Instant::now();
        let stop_handle = tokio::spawn(async {
            nexus_harness_codex::app_server::supervisor::stop_scope_unit_bounded_async(
                "nexus-codex-cancel-1.scope",
                Duration::from_secs(30),
            )
            .await
        });
        let stop_root_pid = wait_pid_file(root.join("stop-root.pid")).await;
        let stop_child_pid = wait_pid_file(root.join("stop-child.pid")).await;
        stop_handle.abort();
        let _ = stop_handle.await;
        assert!(
            started_stop.elapsed() < Duration::from_secs(5),
            "stop cancellation must complete promptly well before 30s budget"
        );
        assert_gone_and_reaped(stop_root_pid, "cancelled systemctl helper").await;
        assert_gone_and_reaped(stop_child_pid, "cancelled systemctl child").await;

        assert!(
            ticks.load(Ordering::Relaxed) > ticks_before,
            "sibling Tokio task must continue progressing through helper cancellations"
        );
        ticker.abort();
    });
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn owned_child_reaping_preserves_live_owner_and_reaps_exact_exit() {
    let dir = tempdir("t636-owned-reap");
    let mut server = CodexAppServer::start(SupervisorOpts {
        codex_exe: FAKE_BIN.to_string(),
        session_dir: dir.clone(),
        codex_home: Some(dir.join("private-home")),
        model: None,
        bus_mcp: None,
        mcp_hub: None,
        cwd: None,
        env: vec![("NEXUS_NO_SYSTEMD_SCOPE".into(), "1".into())],
    })
    .await
    .unwrap();
    let pid = server.process_ledger().unwrap().os_pid;
    for _ in 0..3 {
        assert!(
            !server.reap_exited_owned_child(),
            "a live native owner must never be killed"
        );
        assert!(server.try_is_alive());
    }
    // Only the test-created owned root is signalled; the production reaper receives no PID input.
    unsafe {
        assert_eq!(libc::kill(pid as libc::pid_t, libc::SIGTERM), 0);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while server.try_is_alive() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !server.try_is_alive(),
        "the exact root must have exited before reaping"
    );
    assert!(server.reap_exited_owned_child());
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "owned child must be reaped without another launch"
    );
    assert!(
        !server.reap_exited_owned_child(),
        "the same exit cannot be reaped twice"
    );
    drop(server);
    cleanup(&dir);
}
