#![cfg(test)]

use super::*;
use crate::cli::ambient::TestEnvGuard;
use clap::Parser;

#[test]
fn daemon_cli_parses_lifecycle_verbs() {
    let parse = |args: &[&str]| {
        DaemonCli::try_parse_from(std::iter::once("nexus").chain(args.iter().copied()))
            .unwrap()
            .into_daemon_args()
    };
    assert!(matches!(
        parse(&["daemon", "run"]).command,
        Some(DaemonCommand::Run)
    ));
    assert!(matches!(
        parse(&["daemon", "start"]).command,
        Some(DaemonCommand::Start(_))
    ));
    assert!(matches!(
        parse(&["daemon", "stop", "--force"]).command,
        Some(DaemonCommand::Stop(StopArgs { force: true }))
    ));
    assert!(matches!(
        parse(&["daemon", "restart", "--binary", "/bin/nexus"]).command,
        Some(DaemonCommand::Restart(_))
    ));
    assert!(matches!(
        parse(&["daemon", "install"]).command,
        Some(DaemonCommand::Install(_))
    ));
    assert!(matches!(
        parse(&["daemon", "uninstall"]).command,
        Some(DaemonCommand::Uninstall)
    ));
}

#[test]
fn ambient_tripwire_refuses_agent_supervision() {
    let _env = TestEnvGuard::new(&[
        ("NEXUS_NAME", Some("demoa")),
        ("NEXUS_CLIENT_KEY", Some("ck_demoa")),
        ("NEXUS_SESSION_ID", Some("s_demoa")),
    ]);

    assert!(matches!(
        ensure_operator_supervision(),
        Err(LifecycleError::OperatorOnly)
    ));
}

#[test]
fn refused_supervision_attempt_records_attribution() {
    let home = tempfile::tempdir().unwrap();
    let home_s = home.path().to_string_lossy().to_string();
    let _env = TestEnvGuard::new(&[
        ("NEXUS_HOME", Some(home_s.as_str())),
        ("NEXUS_NAME", Some("demoa")),
        ("NEXUS_CLIENT_KEY", Some("ck_demoa")),
        ("NEXUS_SESSION_ID", Some("s_demoa")),
    ]);

    assert!(matches!(
        ensure_operator_supervision_for("stop"),
        Err(LifecycleError::OperatorOnly)
    ));
    let body = fs::read_to_string(home.path().join(SHUTDOWN_ATTRIBUTION)).unwrap();
    assert!(body.contains(r#""verb":"stop""#));
    assert!(body.contains(r#""outcome":"refused""#));
    assert!(body.contains("NEXUS_NAME=demoa"));
    assert!(body.contains("NEXUS_CLIENT_KEY=ck_demoa"));
    assert!(body.contains("NEXUS_SESSION_ID=s_demoa"));
}

#[test]
fn ambient_tripwire_allows_bare_operator_terminal() {
    let _env = TestEnvGuard::new(&[
        ("NEXUS_NAME", None),
        ("NEXUS_CLIENT_KEY", None),
        ("NEXUS_SESSION_ID", None),
    ]);

    assert!(ensure_operator_supervision().is_ok());
}

#[test]
fn status_exit_codes_are_scriptable() {
    let home = tempfile::tempdir().unwrap();
    let paths = DaemonPaths {
        home: home.path().to_path_buf(),
        pid_file: home.path().join("daemon.pid"),
        lock_file: home.path().join("daemon.lock"),
        log_file: home.path().join("daemon.log"),
        gateway_file: home.path().join("gateway.json"),
        shutdown_attribution_file: home.path().join("shutdown.json"),
    };
    let base = DaemonStatus {
        paths,
        node_id: None,
        supervisor: "self (no crash restart)".into(),
        running: true,
        pid: Some(1),
        uptime_hint: None,
        restart_pending: false,
        binary_current: None,
        binary_running: None,
        gateway: GatewayStatus::Missing,
        lane_depths: Vec::new(),
        wedged_intents: 0,
        dead_letters: DeadLetterStatus {
            count: 0,
            oldest_age_hint: None,
        },
        transport_pairs: Vec::new(),
        startup_revive: None,
        memory: None,
        gateway_storage: None,
        gateway_retention: None,
        unlinked_agents: Vec::new(),
        failed_plugins: Vec::new(),
        owner_notice: Default::default(),
        pact_recorder: None,
        store_error: None,
    };
    assert_eq!(base.exit_code(), ExitCode::SUCCESS);
    let mut with_dead_letters = base.clone();
    with_dead_letters.dead_letters.count = 2;
    assert_eq!(
        with_dead_letters.exit_code(),
        ExitCode::SUCCESS,
        "dead-letter count is an operator visibility signal, not a daemon health failure"
    );
    let mut degraded = base.clone();
    degraded.restart_pending = true;
    assert_eq!(degraded.exit_code(), ExitCode::from(1));
    let mut degraded_revive = base.clone();
    degraded_revive.startup_revive = Some(nexus_contracts::StartupReviveStatus {
        boot_epoch: "boot_deg".into(),
        enabled: true,
        degraded_reason: Some(
            crate::daemon::app::STARTUP_REVIVE_DEGRADED_PLAN_CAPTURE_FAILED.into(),
        ),
        pending: 0,
        in_progress: 0,
        respawned: 0,
        adopted: 0,
        skipped: 0,
        failed: 0,
        notice_pending: 0,
        candidates: Vec::new(),
    });
    assert_eq!(
        degraded_revive.exit_code(),
        ExitCode::from(1),
        "degraded startup revive must report degraded exit code 1"
    );
    let mut down = base;
    down.running = false;
    assert_eq!(down.exit_code(), ExitCode::from(2));
}

#[test]
fn service_path_preserves_install_path_and_adds_stable_fallbacks_once() {
    let rendered = build_service_execution_path(
        Path::new("/opt/nexus/bin/nexus"),
        [
            PathBuf::from("/home/user/.local/bin"),
            PathBuf::new(),
            PathBuf::from("/custom/bin"),
            PathBuf::from("/home/user/.local/bin"),
        ],
        [
            PathBuf::from("/home/user/.local/bin"),
            PathBuf::from("/usr/local/bin"),
            PathBuf::from("/usr/bin"),
        ],
        ':',
    );

    assert_eq!(
        rendered,
        "/opt/nexus/bin:/home/user/.local/bin:/custom/bin:/usr/local/bin:/usr/bin"
    );
}

#[test]
fn service_path_falls_back_when_install_path_is_missing() {
    let rendered = build_service_execution_path(
        Path::new("/opt/nexus/bin/nexus"),
        Vec::<PathBuf>::new(),
        [PathBuf::from("/usr/local/bin"), PathBuf::from("/usr/bin")],
        ':',
    );

    assert_eq!(rendered, "/opt/nexus/bin:/usr/local/bin:/usr/bin");
}

#[cfg(target_os = "linux")]
#[test]
fn running_current_binary_uses_fast_file_identity() {
    let pid = std::process::id();
    let (current, running, restart_pending) = binary_status(Some(pid));

    assert_eq!(current, running);
    assert!(current.unwrap().starts_with("file:"));
    assert!(!restart_pending);
}

#[cfg(target_os = "linux")]
#[test]
fn same_binary_file_recognizes_a_hard_link_without_a_second_read() {
    let directory = tempfile::tempdir().unwrap();
    let binary = directory.path().join("nexus");
    let running = directory.path().join("nexus-running");
    fs::write(&binary, b"release candidate").unwrap();
    fs::hard_link(&binary, &running).unwrap();

    assert!(same_binary_file(&binary, &running));
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_unit_records_run_command_and_nexus_home() {
    let paths = DaemonPaths {
        home: PathBuf::from("/home/user/.nexus"),
        pid_file: PathBuf::from("/home/user/.nexus/daemon.pid"),
        lock_file: PathBuf::from("/home/user/.nexus/daemon.lock"),
        log_file: PathBuf::from("/home/user/.nexus/daemon.log"),
        gateway_file: PathBuf::from("/home/user/.nexus/gateway.json"),
        shutdown_attribution_file: PathBuf::from("/home/user/.nexus/shutdown.json"),
    };
    let unit = systemd_unit(Path::new("/usr/bin/nexus"), &paths);
    assert!(unit.contains("ExecStart=/usr/bin/nexus daemon run"));
    assert!(unit.contains("Restart=on-failure"));
    assert!(unit.contains("Environment=NEXUS_HOME=/home/user/.nexus"));
    assert!(!unit.contains("NEXUS_GATEWAY_DIR"));
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_unit_pins_the_install_time_service_path() {
    let paths = DaemonPaths {
        home: PathBuf::from("/home/user/.nexus"),
        pid_file: PathBuf::from("/home/user/.nexus/daemon.pid"),
        lock_file: PathBuf::from("/home/user/.nexus/daemon.lock"),
        log_file: PathBuf::from("/home/user/.nexus/daemon.log"),
        gateway_file: PathBuf::from("/home/user/.nexus/gateway.json"),
        shutdown_attribution_file: PathBuf::from("/home/user/.nexus/shutdown.json"),
    };
    let unit = systemd_unit_with_path(
        Path::new("/opt/nexus/bin/nexus"),
        &paths,
        "/opt/nexus/bin:/home/user/.local/bin:/usr/bin",
    );

    assert!(unit.contains("Environment=\"PATH=/opt/nexus/bin:/home/user/.local/bin:/usr/bin\""));
    assert!(unit.contains("KillMode=mixed"));
    assert!(unit.contains("TimeoutStopSec=60s"));
}

#[test]
fn launchd_plist_pins_and_xml_escapes_the_service_path() {
    let plist = launchd_service_plist_with_path(
        Path::new("/Applications/Nexus/nexus"),
        Path::new("/Users/user/.nexus"),
        Path::new("/Users/user/.nexus/daemon.log"),
        "/Users/user/a&b:/usr/bin",
    );

    assert!(plist.contains("<key>PATH</key><string>/Users/user/a&amp;b:/usr/bin</string>"));
}

#[test]
fn windows_task_xml_escapes_special_characters_and_omits_shell_wrappers() {
    let xml = windows_task_xml(
        Path::new(r"C:\Users\operator\A&B\AppData\Local\Egregore\nexus\runtime\versions\0.3.8\bin\nexus-tray.exe"),
        Path::new(r"C:\Users\operator\A&B\.nexus"),
        Some(r"DOM\A&B"),
    );

    assert!(xml.contains("A&amp;B"));
    assert!(xml.contains("nexus-tray.exe"));
    assert!(!xml.to_ascii_lowercase().contains("powershell"));
    assert!(!xml.to_ascii_lowercase().contains("wscript"));
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_unit_ignores_legacy_sqld_configuration() {
    let paths = DaemonPaths {
        home: PathBuf::from("/home/user/.nexus"),
        pid_file: PathBuf::from("/home/user/.nexus/daemon.pid"),
        lock_file: PathBuf::from("/home/user/.nexus/daemon.lock"),
        log_file: PathBuf::from("/home/user/.nexus/daemon.log"),
        gateway_file: PathBuf::from("/home/user/.nexus/gateway.json"),
        shutdown_attribution_file: PathBuf::from("/home/user/.nexus/shutdown.json"),
    };
    let unit = systemd_unit(Path::new("/usr/bin/nexus"), &paths);

    assert!(!unit.contains("nexus-sqld.service"));
    assert!(!unit.contains("NEXUS_DB_URL"));
    assert!(unit.contains("ExecStart=/usr/bin/nexus daemon run"));
}

#[test]
fn db_url_preflight_is_a_noop_after_embedded_store_cutover() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let config = Config {
        db_url: Some(format!("http://{addr}")),
        ..Config::default()
    };

    preflight_configured_db_url(&config).expect("legacy db_url must not gate daemon startup");
}

#[test]
fn self_daemon_supervisor_uses_the_shared_detach_boundary() {
    let source = include_str!("../../src/daemon/lifecycle.rs");

    assert!(source.contains("lifecycle_process::spawn_detached"));
    assert!(!source.contains("fn detach_command("));
}

#[test]
fn daemon_service_manager_commands_use_the_shared_bounded_process_boundary() {
    let source = include_str!("../../src/daemon/lifecycle.rs");

    assert!(source.contains("lifecycle_process::run_bounded"));
    assert!(!source.contains(".args(&self.args).output()"));
}

#[cfg(unix)]
#[test]
fn service_command_explicit_budget_is_honored_without_changing_default() {
    let command = CommandSpec::new("sh", ["-c", "sleep 0.1"]);
    assert!(command
        .run_checked_with_timeout(Duration::from_millis(20))
        .is_err());
    command
        .run_checked_with_timeout(Duration::from_secs(2))
        .unwrap();
    assert_eq!(SERVICE_HELPER_TIMEOUT, Duration::from_secs(5));
}
#[tokio::test]
async fn startup_confirmation_waits_for_positive_evidence_and_bounds_unresponsive_probe() {
    let mut attempts = 0;
    super::wait_for_ready_probe(std::time::Duration::from_secs(1), || {
        attempts += 1;
        std::future::ready(attempts == 2)
    })
    .await
    .unwrap();
    assert_eq!(attempts, 2);
    assert!(
        super::wait_for_ready_probe(std::time::Duration::from_millis(10), || {
            std::future::ready(false)
        })
        .await
        .is_err()
    );
    assert!(
        super::wait_for_ready_probe(std::time::Duration::from_millis(10), || {
            std::future::pending::<bool>()
        })
        .await
        .is_err()
    );
    assert!(
        super::wait_for_ready_probe(std::time::Duration::from_millis(10), || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            std::future::ready(true)
        })
        .await
        .is_err(),
        "late positive evidence must not defeat the deadline"
    );
}

#[cfg(windows)]
#[test]
fn windows_liveness_observes_native_process_exit_without_tasklist() {
    let mut child = Command::new("powershell.exe")
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "Start-Sleep -Seconds 30",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let alive = process_alive(child.id());
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(alive);
    assert!(!process_alive(child.id()));
    assert!(!process_alive(0));
}

fn test_launchd_supervisor(home: &Path) -> LaunchdSupervisor {
    LaunchdSupervisor {
        paths: DaemonPaths {
            home: home.to_path_buf(),
            pid_file: home.join("daemon.pid"),
            lock_file: home.join("daemon.lock"),
            log_file: home.join("daemon.log"),
            gateway_file: home.join("gateway.json"),
            shutdown_attribution_file: home.join("shutdown.json"),
        },
        binary: home.join("nexus"),
    }
}

#[test]
fn launchd_start_kickstarts_when_already_loaded() {
    let home = tempfile::tempdir().unwrap();
    let supervisor = test_launchd_supervisor(home.path());
    let plist = home.path().join("io.egregore.nexus.daemon.plist");
    let uid = current_uid_label();
    let expected_target = format!("gui/{uid}/io.egregore.nexus.daemon");
    let mut calls = Vec::new();

    supervisor
        .start_with(&plist, |args| {
            calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
            Ok(())
        })
        .unwrap();

    assert_eq!(
        calls,
        vec![
            vec!["print".to_string(), expected_target.clone()],
            vec!["kickstart".to_string(), expected_target],
        ]
    );
}

#[test]
fn launchd_start_bootstraps_when_not_loaded() {
    let home = tempfile::tempdir().unwrap();
    let supervisor = test_launchd_supervisor(home.path());
    let plist = home.path().join("io.egregore.nexus.daemon.plist");
    let uid = current_uid_label();
    let expected_domain = format!("gui/{uid}");
    let expected_target = format!("{expected_domain}/io.egregore.nexus.daemon");
    let mut calls = Vec::new();

    supervisor
        .start_with(&plist, |args| {
            calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
            if args[0] == "print" {
                Err((Some(113), "Could not find service".into()))
            } else {
                Ok(())
            }
        })
        .unwrap();

    assert_eq!(
        calls,
        vec![
            vec!["print".to_string(), expected_target],
            vec![
                "bootstrap".to_string(),
                expected_domain,
                plist.display().to_string(),
            ],
        ]
    );
}

#[test]
fn launchd_start_propagates_print_errors_without_bootstrapping() {
    let home = tempfile::tempdir().unwrap();
    let supervisor = test_launchd_supervisor(home.path());
    let plist = home.path().join("io.egregore.nexus.daemon.plist");
    let mut calls = Vec::new();

    let error = supervisor
        .start_with(&plist, |args| {
            calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
            Err((Some(1), "domain unavailable".into()))
        })
        .unwrap_err();

    assert!(error.to_string().contains("domain unavailable"));
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0][0], "print");
}

#[test]
fn launchd_stop_bootouts_when_loaded_and_is_idempotent_when_absent() {
    let home = tempfile::tempdir().unwrap();
    let supervisor = test_launchd_supervisor(home.path());
    let uid = current_uid_label();
    let expected_target = format!("gui/{uid}/io.egregore.nexus.daemon");

    let mut loaded_calls = Vec::new();
    let mut booted_out = false;
    supervisor
        .stop_with(|args| {
            loaded_calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
            if args.first().copied() == Some("bootout") {
                booted_out = true;
                return Ok(());
            }
            if booted_out && args.first().copied() == Some("print") {
                return Err((Some(113), "Could not find service".into()));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        loaded_calls,
        vec![
            vec!["print".to_string(), expected_target.clone()],
            vec!["bootout".to_string(), expected_target.clone()],
            vec!["print".to_string(), expected_target.clone()],
        ]
    );

    let mut absent_calls = Vec::new();
    supervisor
        .stop_with(|args| {
            absent_calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
            Err((Some(113), "Could not find service".into()))
        })
        .unwrap();
    assert_eq!(
        absent_calls,
        vec![vec!["print".to_string(), expected_target]]
    );
}

#[path = "daemon_service_repair.rs"]
mod installed_definition_repair;

struct RestartRetirementFixture {
    paths: DaemonPaths,
    starts: std::cell::Cell<usize>,
    stops: std::cell::Cell<usize>,
}
impl Supervisor for RestartRetirementFixture {
    fn kind_label(&self) -> &'static str {
        "launchd-absent-job-fixture"
    }
    fn installed(&self) -> bool {
        true
    }
    fn install(&self) -> Result<(), LifecycleError> {
        Ok(())
    }
    fn uninstall(&self) -> Result<(), LifecycleError> {
        Ok(())
    }
    fn start(&self) -> Result<(), LifecycleError> {
        self.starts.set(self.starts.get() + 1);
        Ok(())
    }
    // launchctl print=ENOSERVICE can acknowledge stop while another same-home daemon still lives.
    fn stop(&self, _: bool) -> Result<(), LifecycleError> {
        self.stops.set(self.stops.get() + 1);
        Ok(())
    }
    fn paths(&self) -> &DaemonPaths {
        &self.paths
    }
}
#[test]
fn accepted_stop_without_native_retirement_refuses_bootstrap_of_a_second_owner() {
    let root = tempfile::tempdir().unwrap();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(root.path().to_str().unwrap()))]);
    let paths = DaemonPaths::resolve();
    std::fs::write(&paths.pid_file, std::process::id().to_string()).unwrap();
    let fixture = RestartRetirementFixture {
        paths,
        starts: 0.into(),
        stops: 0.into(),
    };
    let error = fixture.restart(false).unwrap_err();
    assert!(error.to_string().contains("refusing to start replacement"));
    assert_eq!(fixture.stops.get(), 1);
    assert_eq!(fixture.starts.get(), 0);
}
#[test]
fn retired_owner_allows_exactly_one_replacement_start() {
    let root = tempfile::tempdir().unwrap();
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some(root.path().to_str().unwrap()))]);
    let fixture = RestartRetirementFixture {
        paths: DaemonPaths::resolve(),
        starts: 0.into(),
        stops: 0.into(),
    };
    fixture.restart(false).unwrap();
    assert_eq!(fixture.stops.get(), 1);
    assert_eq!(fixture.starts.get(), 1);
}

#[test]
fn doctor_findings_flags_gateway_storage_and_retention_issues() {
    let home = tempfile::tempdir().unwrap();
    let paths = DaemonPaths {
        home: home.path().to_path_buf(),
        pid_file: home.path().join("daemon.pid"),
        lock_file: home.path().join("daemon.lock"),
        log_file: home.path().join("daemon.log"),
        gateway_file: home.path().join("gateway.json"),
        shutdown_attribution_file: home.path().join("shutdown.json"),
    };
    let healthy = DaemonStatus {
        paths,
        node_id: None,
        supervisor: "self (no crash restart)".into(),
        running: true,
        pid: Some(1),
        uptime_hint: None,
        restart_pending: false,
        binary_current: None,
        binary_running: None,
        gateway: GatewayStatus::Missing,
        lane_depths: Vec::new(),
        wedged_intents: 0,
        dead_letters: DeadLetterStatus {
            count: 0,
            oldest_age_hint: None,
        },
        transport_pairs: Vec::new(),
        startup_revive: None,
        memory: None,
        gateway_storage: Some(crate::gateway_lifecycle::GatewayStorageDiagnostics {
            db_bytes: 8 * 1024 * 1024,
            wal_bytes: Some(0),
            freelist_bytes: Some(1024),
            auto_vacuum: Some("incremental".into()),
            reclaim_needs_vacuum: false,
        }),
        gateway_retention: Some(crate::gateway_lifecycle::GatewayRetentionDiagnostics {
            oldest_event_at: Some(1_700_000_000_000),
            retention_days: 7,
            max_rows: 100_000,
            max_bytes: 256 * 1024 * 1024,
            last_pruned_at: Some(1_700_000_100_000),
            pruned_rows_total: 10,
            reclaimed_pages_total: 2,
            last_prune_error: None,
        }),
        unlinked_agents: Vec::new(),
        failed_plugins: Vec::new(),
        owner_notice: Default::default(),
        pact_recorder: None,
        store_error: None,
    };

    let healthy_findings = doctor_findings(&healthy);
    assert!(
        !healthy_findings.iter().any(|f| f.contains("gateway")),
        "healthy gateway storage should emit no gateway findings: {healthy_findings:?}"
    );

    for notice in [OwnerKeyNotice::File, OwnerKeyNotice::Unlocked] {
        let mut advisory = healthy.clone();
        advisory.owner_notice = notice;
        assert_eq!(doctor_findings(&advisory), healthy_findings);
        assert!(advisory.owner_notice.message().is_some());
    }
    let mut locked = healthy.clone();
    locked.owner_notice = OwnerKeyNotice::Locked;
    let mut expected = healthy_findings;
    expected.insert(0, OwnerKeyNotice::Locked.locked_message().into());
    assert_eq!(doctor_findings(&locked), expected);
    assert_eq!(locked.exit_code(), healthy.exit_code());

    let mut unhealthy = healthy;
    unhealthy.gateway_storage = Some(crate::gateway_lifecycle::GatewayStorageDiagnostics {
        db_bytes: 512 * 1024 * 1024,
        wal_bytes: Some(1024),
        freelist_bytes: Some(128 * 1024 * 1024),
        auto_vacuum: Some("none".into()),
        reclaim_needs_vacuum: true,
    });
    unhealthy.gateway_retention = Some(crate::gateway_lifecycle::GatewayRetentionDiagnostics {
        oldest_event_at: Some(1_700_000_000_000),
        retention_days: 7,
        max_rows: 100_000,
        max_bytes: 256 * 1024 * 1024,
        last_pruned_at: Some(1_700_000_100_000),
        pruned_rows_total: 0,
        reclaimed_pages_total: 0,
        last_prune_error: Some("sqlite_full".into()),
    });

    let findings = doctor_findings(&unhealthy);
    assert!(findings.iter().any(|f| {
        f.contains("auto_vacuum is 'none'") && f.contains("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")
    }));
    assert!(findings.iter().any(|f| f.contains("freelist is")));
    assert!(findings
        .iter()
        .any(|f| f.contains("exceeds retention max_bytes")));
    assert!(findings.iter().any(|f| f.contains("sqlite_full")));
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_unit_leaves_log_level_to_live_log_setting() {
    let paths = DaemonPaths {
        home: PathBuf::from("/home/test/.nexus"),
        pid_file: PathBuf::from("/home/test/.nexus/daemon.pid"),
        lock_file: PathBuf::from("/home/test/.nexus/daemon.lock"),
        log_file: PathBuf::from("/home/test/.nexus/daemon.log"),
        gateway_file: PathBuf::from("/home/test/.nexus/gateway.json"),
        shutdown_attribution_file: PathBuf::from("/home/test/.nexus/shutdown.json"),
    };
    let unit = systemd_unit_with_path(Path::new("/usr/local/bin/nexus"), &paths, "/usr/local/bin:/usr/bin");
    assert!(
        !unit.contains("RUST_LOG"),
        "nexus-daemon.service must not pin RUST_LOG; live log mode controls verbosity:\n{unit}"
    );
    assert!(unit.contains("Environment=NEXUS_HOME=/home/test/.nexus"));
    assert!(unit.contains("Environment=\"PATH=/usr/local/bin:/usr/bin\""));
}

#[test]
fn nexus_home_expands_tilde_and_matches_config_db_parent() {
    let _env = TestEnvGuard::new(&[("NEXUS_HOME", Some("~/custom-nexus-home"))]);
    let resolved = nexus_home();
    let cfg = Config::default();
    let db_parent = Path::new(&cfg.db_path).parent().map(Path::to_path_buf);
    assert_eq!(Some(resolved.clone()), db_parent);
    assert!(
        !resolved.to_string_lossy().starts_with("~/"),
        "expected expanded path, got {}",
        resolved.display()
    );
}

#[tokio::test]
async fn restart_waits_for_positive_idle_evidence_after_observing_work() {
    let mut replies = [Some(1), None, Some(0)].into_iter();
    wait_before_restart(
        || std::future::ready(replies.next().unwrap()),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(replies.len(), 0);
    assert!(wait_before_restart(|| std::future::ready(Some(1)), Duration::ZERO)
        .await
        .is_err());
}
