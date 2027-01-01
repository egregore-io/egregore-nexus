use std::ffi::OsString;
use std::path::PathBuf;

use async_trait::async_trait;
use nexus::gateway_service::{
    install_gateway_service_with, launchd_plist, rewrite_gateway_service_definition_with,
    systemd_unit, uninstall_gateway_service_with, windows_registration_script,
    windows_runner_script, GatewayServiceBackend, GatewayServiceSpec,
};

#[cfg(unix)]
#[test]
fn unix_npm_gateway_pins_node_from_the_installers_path() {
    use std::{fs, os::unix::fs::PermissionsExt};

    use nexus::gateway_lifecycle::resolve_gateway_installation;
    use tempfile::TempDir;

    let temp = TempDir::new().unwrap();
    let gateway_dir = temp.path().join("npm prefix");
    let node_dir = temp.path().join("version manager");
    fs::create_dir(&gateway_dir).unwrap();
    fs::create_dir(&node_dir).unwrap();
    let gateway = gateway_dir.join("nexus-gateway");
    let node = node_dir.join("node");
    fs::write(&gateway, "#!/usr/bin/env node\n").unwrap();
    fs::write(&node, "fake").unwrap();
    for path in [&gateway, &node] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    for explicit in [None, Some(gateway.clone().into_os_string())] {
        let path = std::env::join_paths([&gateway_dir, &node_dir]).unwrap();
        let installation = resolve_gateway_installation(explicit, Some(path), false).unwrap();
        assert_eq!(installation.executable, node);
        assert_eq!(installation.args, [gateway.clone().into_os_string()]);

        let spec = GatewayServiceSpec {
            executable: installation.executable,
            args: installation.args,
            home: temp.path().into(),
            log: temp.path().join("gateway.log"),
            allow_talk_links: true,
        };
        assert!(launchd_plist(&spec).contains(&format!(
            "<key>ProgramArguments</key><array><string>{}</string><string>--optimize-for-size</string><string>{}</string>",
            node.display(),
            gateway.display()
        )));
        assert!(systemd_unit(&spec).contains(&format!(
            "ExecStart=\"{}\" \"--optimize-for-size\" \"{}\"",
            node.display(),
            gateway.display()
        )));
    }
    let path = std::env::join_paths([&gateway_dir]).unwrap();
    let missing = resolve_gateway_installation(None, Some(path), false).unwrap_err();
    assert!(missing
        .to_string()
        .contains("requires Node.js on the current PATH"));
}

#[test]
fn launchd_restart_after_rewrite_or_explicit_unload_bootstraps_without_second_stop() {
    for previously_loaded in [false, true] {
        let mut calls = Vec::new();
        nexus::gateway_service::launchd_start_with(
            "gui/501",
            "io.egregore.nexus.gateway",
            "/tmp/gateway.plist",
            true,
            |args| {
                calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
                if args[0] == "print" && !previously_loaded {
                    Err((Some(113), "service absent".into()))
                } else {
                    Ok(())
                }
            },
        )
        .unwrap();
        let expected = if previously_loaded {
            vec!["kickstart", "-k", "gui/501/io.egregore.nexus.gateway"]
        } else {
            vec!["bootstrap", "gui/501", "/tmp/gateway.plist"]
        };
        assert_eq!(calls[1], expected);
        assert_eq!(calls.len(), 2);
    }
}

#[test]
fn launchd_query_and_action_errors_are_not_classified_as_absence() {
    for code in [None, Some(1), Some(3), Some(5), Some(125)] {
        let mut calls = 0;
        let result = nexus::gateway_service::launchd_start_with(
            "gui/501",
            "label",
            "/tmp/service.plist",
            false,
            |_| {
                calls += 1;
                Err((code, "manager denied".into()))
            },
        );
        assert_eq!(result.unwrap_err(), "manager denied");
        assert_eq!(calls, 1);
    }
    let result = nexus::gateway_service::launchd_start_with(
        "gui/501",
        "label",
        "/tmp/service.plist",
        true,
        |args| {
            if args[0] == "print" {
                Err((Some(113), "absent".into()))
            } else {
                Err((Some(5), "bootstrap denied".into()))
            }
        },
    );
    assert_eq!(result.unwrap_err(), "bootstrap denied");
}

#[test]
fn launchd_stop_is_idempotent_only_for_confirmed_missing_service() {
    for (code, expected_ok) in [(113, true), (1, false), (3, false), (125, false)] {
        let mut calls = 0;
        let result = nexus::gateway_service::launchd_stop_with("gui/501/label", |_| {
            calls += 1;
            Err((Some(code), "query failed".into()))
        });
        assert_eq!(result.is_ok(), expected_ok);
        assert_eq!(calls, 1);
    }
    let mut calls = Vec::new();
    let result = nexus::gateway_service::launchd_stop_with("gui/501/label", |args| {
        calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
        if args[0] == "print" {
            Ok(())
        } else {
            Err((Some(1), "stop denied".into()))
        }
    });
    assert_eq!(result.unwrap_err(), "stop denied");
    assert_eq!(
        calls,
        [
            vec!["print", "gui/501/label"],
            vec!["bootout", "gui/501/label"]
        ]
    );
}

#[test]
fn launchd_definition_restart_unloads_cached_arguments_before_bootstrap() {
    for initially_loaded in [false, true] {
        let mut loaded = initially_loaded;
        let mut calls = Vec::new();
        nexus::gateway_service::launchd_restart_with(
            "gui/501",
            "label",
            "/tmp/repaired.plist",
            |args| {
                calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
                match args[0] {
                    "print" if !loaded => Err((Some(113), "absent".into())),
                    "bootout" => {
                        loaded = false;
                        Ok(())
                    }
                    "bootstrap" => {
                        loaded = true;
                        Ok(())
                    }
                    "print" => Ok(()),
                    _ => panic!("must not kickstart cached arguments"),
                }
            },
        )
        .unwrap();
        assert!(loaded);
        let mut expected = vec![vec!["print", "gui/501/label"]];
        if initially_loaded {
            expected.push(vec!["bootout", "gui/501/label"]);
        }
        expected.extend([
            vec!["print", "gui/501/label"],
            vec!["bootstrap", "gui/501", "/tmp/repaired.plist"],
        ]);
        assert_eq!(calls, expected);
    }
    let mut calls = Vec::new();
    let error = nexus::gateway_service::launchd_restart_with(
        "gui/501",
        "label",
        "/tmp/repaired.plist",
        |args| {
            calls.push(args[0].to_owned());
            if args[0] == "print" {
                Ok(())
            } else {
                Err((Some(5), "bootout denied".into()))
            }
        },
    )
    .unwrap_err();
    assert_eq!(error, "bootout denied");
    assert_eq!(calls, ["print", "bootout"]);
}

#[test]
fn launchd_restart_waits_for_async_bootout_unload_and_retries_transient_bootstrap() {
    let mut calls = Vec::new();
    let mut sleeps = 0usize;
    let mut post_bootout_prints = 0usize;
    let mut bootstrap_attempts = 0usize;
    let mut booted_out = false;

    nexus::gateway_service::launchd_restart_with_sleep(
        "gui/501",
        "io.egregore.nexus.gateway",
        "/tmp/repaired.plist",
        &mut |args| {
            calls.push(args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>());
            match args[0] {
                "print" if !booted_out => Ok(()),
                "bootout" => {
                    booted_out = true;
                    Ok(())
                }
                "print" => {
                    post_bootout_prints += 1;
                    if post_bootout_prints <= 3 {
                        Ok(())
                    } else {
                        Err((Some(113), "Could not find service".into()))
                    }
                }
                "bootstrap" => {
                    bootstrap_attempts += 1;
                    match bootstrap_attempts {
                        1 => Err((Some(5), "Bootstrap failed: 5: Input/output error".into())),
                        2 => Err((Some(113), "Bootstrap failed: 113".into())),
                        _ => Ok(()),
                    }
                }
                other => panic!("must never call {other} during teardown race"),
            }
        },
        &mut |_| sleeps += 1,
    )
    .unwrap();

    assert_eq!(post_bootout_prints, 4);
    assert_eq!(bootstrap_attempts, 3);
    assert_eq!(sleeps, 5);
    assert!(calls.iter().all(|call| call[0] != "kickstart"));
}

#[test]
fn launchd_restart_times_out_boundedly_if_service_never_unloads() {
    let mut booted_out = false;
    let mut bootstrap_called = false;
    let mut sleeps = 0usize;

    let error = nexus::gateway_service::launchd_restart_with_sleep(
        "gui/501",
        "io.egregore.nexus.gateway",
        "/tmp/repaired.plist",
        &mut |args| match args[0] {
            "print" => Ok(()),
            "bootout" => {
                booted_out = true;
                Ok(())
            }
            "bootstrap" => {
                bootstrap_called = true;
                Ok(())
            }
            other => panic!("unexpected command: {other}"),
        },
        &mut |_| sleeps += 1,
    )
    .unwrap_err();

    assert!(booted_out);
    assert!(!bootstrap_called);
    assert!(sleeps > 0);
    assert!(error.contains("timed out waiting for launchd service"));
}

#[test]
fn launchd_start_falls_back_to_bootstrap_when_kickstart_races_113_and_does_not_retry_fatal_errors() {
    let mut calls = Vec::new();
    let mut bootstrap_attempts = 0usize;
    let mut sleeps = 0usize;

    nexus::gateway_service::launchd_start_with_sleep(
        "gui/501",
        "io.egregore.nexus.daemon",
        "/tmp/daemon.plist",
        true,
        &mut |args| {
            calls.push(args[0].to_owned());
            match args[0] {
                "print" => Ok(()),
                "kickstart" => Err((Some(113), "service vanished before kickstart".into())),
                "bootstrap" => {
                    bootstrap_attempts += 1;
                    if bootstrap_attempts == 1 {
                        Err((Some(5), "Bootstrap failed: 5: Input/output error".into()))
                    } else {
                        Ok(())
                    }
                }
                other => panic!("unexpected command: {other}"),
            }
        },
        &mut |_| sleeps += 1,
    )
    .unwrap();

    assert_eq!(calls, ["print", "kickstart", "bootstrap", "bootstrap"]);
    assert_eq!(sleeps, 1);

    // Non-transient bootstrap exit code (e.g. 1) fails immediately with 0 retries.
    let mut fatal_sleeps = 0usize;
    let mut fatal_attempts = 0usize;
    let err = nexus::gateway_service::launchd_start_with_sleep(
        "gui/501",
        "io.egregore.nexus.daemon",
        "/tmp/daemon.plist",
        false,
        &mut |args| match args[0] {
            "print" => Err((Some(113), "absent".into())),
            "bootstrap" => {
                fatal_attempts += 1;
                Err((Some(1), "malformed plist".into()))
            }
            other => panic!("unexpected command: {other}"),
        },
        &mut |_| fatal_sleeps += 1,
    )
    .unwrap_err();
    assert_eq!(err, "malformed plist");
    assert_eq!(fatal_attempts, 1);
    assert_eq!(fatal_sleeps, 0);
}

#[test]
fn launchd_restart_handles_bootout_113_race() {
    let mut calls = Vec::new();
    let mut sleeps = 0usize;
    nexus::gateway_service::launchd_restart_with_sleep(
        "gui/501",
        "io.egregore.nexus.gateway",
        "/tmp/repaired.plist",
        &mut |args| {
            calls.push(args[0].to_owned());
            match args[0] {
                "print" => Ok(()),
                "bootout" => Err((Some(113), "already unloaded".into())),
                "bootstrap" => Ok(()),
                other => panic!("unexpected command: {other}"),
            }
        },
        &mut |_| sleeps += 1,
    )
    .unwrap();
    assert_eq!(calls, ["print", "bootout", "bootstrap"]);
    assert_eq!(sleeps, 0);
}

#[derive(Default)]
struct FakeBackend {
    calls: Vec<&'static str>,
    installed: bool,
    current: bool,
    failure: Option<&'static str>,
}

#[async_trait(?Send)]
impl GatewayServiceBackend for FakeBackend {
    async fn ensure_daemon_service(&mut self) -> Result<(), String> {
        self.calls.push("ensure-daemon");
        Ok(())
    }

    fn resolve_gateway(&mut self) -> Result<GatewayServiceSpec, String> {
        self.calls.push("resolve-gateway");
        Ok(spec())
    }

    fn definition_matches(&mut self, _spec: &GatewayServiceSpec) -> Result<bool, String> {
        self.calls.push("compare-definition");
        if self.failure == Some("compare") {
            return Err("definition unreadable".into());
        }
        Ok(self.current)
    }

    fn write_definition(&mut self, _spec: &GatewayServiceSpec) -> Result<(), String> {
        self.calls.push("write-definition");
        if self.failure == Some("write") {
            return Err("write denied".into());
        }
        self.installed = true;
        self.current = true;
        Ok(())
    }

    fn reload(&mut self) -> Result<(), String> {
        self.calls.push("reload");
        if self.failure == Some("reload") {
            return Err("reload denied".into());
        }
        Ok(())
    }

    fn enable(&mut self) -> Result<(), String> {
        self.calls.push("enable");
        Ok(())
    }

    fn start(&mut self) -> Result<(), String> {
        self.calls.push("start");
        Ok(())
    }

    fn restart(&mut self) -> Result<(), String> {
        self.calls.push("restart");
        if self.failure == Some("restart") {
            return Err("restart denied".into());
        }
        Ok(())
    }

    async fn wait_healthy(&mut self) -> Result<(), String> {
        self.calls.push("health");
        if self.failure == Some("health") {
            return Err("readiness failed".into());
        }
        Ok(())
    }

    fn stop(&mut self) -> Result<(), String> {
        self.calls.push("stop");
        Ok(())
    }

    fn disable(&mut self) -> Result<(), String> {
        self.calls.push("disable");
        Ok(())
    }

    fn remove_definition(&mut self) -> Result<(), String> {
        self.calls.push("remove-definition");
        self.installed = false;
        Ok(())
    }

    fn installed(&self) -> bool {
        self.installed
    }
}

#[tokio::test]
async fn install_ensures_daemon_before_starting_gateway() {
    let mut backend = FakeBackend::default();

    let report = install_gateway_service_with(&mut backend).await.unwrap();

    assert!(report.installed);
    assert!(report.running);
    assert_eq!(
        backend.calls,
        [
            "ensure-daemon",
            "resolve-gateway",
            "write-definition",
            "enable",
            "start",
            "health",
        ]
    );
}

#[test]
fn definition_repair_never_installs_starts_or_enables_an_absent_or_current_service() {
    let mut absent = FakeBackend::default();
    assert!(!rewrite_gateway_service_definition_with(&mut absent).unwrap());
    assert!(absent.calls.is_empty());
    let mut current = FakeBackend {
        installed: true,
        current: true,
        ..FakeBackend::default()
    };
    assert!(!rewrite_gateway_service_definition_with(&mut current).unwrap());
    assert_eq!(current.calls, ["resolve-gateway", "compare-definition"]);
}

#[test]
fn definition_repair_reloads_only_the_changed_definition_and_is_idempotent() {
    let mut edited = FakeBackend {
        installed: true,
        ..FakeBackend::default()
    };
    assert!(rewrite_gateway_service_definition_with(&mut edited).unwrap());
    assert_eq!(
        edited.calls,
        [
            "resolve-gateway",
            "compare-definition",
            "write-definition",
            "reload"
        ]
    );
    edited.calls.clear();
    assert!(!rewrite_gateway_service_definition_with(&mut edited).unwrap());
    assert_eq!(edited.calls, ["resolve-gateway", "compare-definition"]);
}

#[test]
fn definition_repair_propagates_read_write_and_reload_failures_without_starting() {
    for failure in ["compare", "write", "reload"] {
        let mut backend = FakeBackend {
            installed: true,
            failure: Some(failure),
            ..FakeBackend::default()
        };
        assert!(rewrite_gateway_service_definition_with(&mut backend).is_err());
        for forbidden in ["ensure-daemon", "enable", "start", "restart", "health"] {
            assert!(!backend.calls.contains(&forbidden));
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn reinstall_restarts_registered_service_and_requires_readiness() {
    let mut backend = FakeBackend {
        installed: true,
        ..FakeBackend::default()
    };
    assert!(
        install_gateway_service_with(&mut backend)
            .await
            .unwrap()
            .running
    );
    assert_eq!(
        backend.calls,
        [
            "ensure-daemon",
            "resolve-gateway",
            "write-definition",
            "enable",
            "restart",
            "health"
        ]
    );
    for failure in ["restart", "health"] {
        let mut failing = FakeBackend {
            installed: true,
            failure: Some(failure),
            ..FakeBackend::default()
        };
        assert!(install_gateway_service_with(&mut failing).await.is_err());
        assert!(!failing.calls.contains(&"start"));
        assert_eq!(failing.calls.contains(&"health"), failure == "health");
    }
}

#[test]
fn uninstall_is_gateway_only_and_idempotent() {
    let mut absent = FakeBackend::default();
    let first = uninstall_gateway_service_with(&mut absent).unwrap();
    assert!(!first.installed);
    assert!(absent.calls.is_empty());

    let mut installed = FakeBackend {
        installed: true,
        ..FakeBackend::default()
    };
    let removed = uninstall_gateway_service_with(&mut installed).unwrap();
    assert!(!removed.installed);
    assert_eq!(installed.calls, ["stop", "disable", "remove-definition"]);
}

#[test]
fn systemd_unit_is_dependency_ordered_and_shell_free() {
    let rendered = systemd_unit(&spec());

    assert!(rendered.contains("Requires=nexus-daemon.service"));
    assert!(rendered.contains("After=nexus-daemon.service"));
    assert!(rendered.contains("PartOf=nexus-daemon.service"));
    assert!(rendered.contains("Restart=on-failure"));
    assert!(rendered.contains("ExecStart=\"/opt/egregore gateway/nexus-gateway\""));
    assert!(!rendered.contains("sh -c"));
}

#[test]
fn launchd_uses_program_arguments_and_keepalive() {
    let rendered = launchd_plist(&spec());

    assert!(rendered.contains("<key>ProgramArguments</key>"));
    assert!(rendered.contains("<key>KeepAlive</key><true/>"));
    assert!(rendered.contains("/opt/egregore gateway/nexus-gateway"));
    assert!(!rendered.contains("/bin/sh"));
}

#[test]
fn windows_task_uses_native_action_fields() {
    let rendered = windows_registration_script(&GatewayServiceSpec {
        executable: PathBuf::from(r"C:\Program Files\Egregore\nexus-gateway.cmd"),
        ..spec()
    });

    assert!(rendered.contains("New-ScheduledTaskAction"));
    assert!(rendered.contains("-Execute 'powershell.exe'"));
    assert!(rendered.contains("nexus-gateway.cmd"));
    assert!(rendered.contains("EgregoreNexusGateway"));
}

#[test]
fn gateway_unit_wires_recording_worker_when_provisioned() {
    let dir = tempfile::tempdir().unwrap();
    let py = dir
        .path()
        .join("runtime")
        .join("recording-worker")
        .join("bin")
        .join("python");
    std::fs::create_dir_all(py.parent().unwrap()).unwrap();
    std::fs::write(&py, "#!/bin/sh\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&py, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let s = GatewayServiceSpec {
        home: dir.path().to_path_buf(),
        log: dir.path().join("gateway.log"),
        ..spec()
    };
    let unit = systemd_unit(&s);
    let escape_unit_value = |value: &str| {
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('%', "%%")
            .replace(['\n', '\r'], "")
    };
    let expected_python = format!(
        "Environment=\"{}\"",
        escape_unit_value(&format!("NEXUS_RECORDING_PYTHON={}", py.display()))
    );
    assert!(unit.contains(&expected_python), "{unit}");
    assert!(!unit.contains("NEXUS_RECORDING_ROOT"), "{unit}");

    let plist = launchd_plist(&s);
    assert!(plist.contains("<key>NEXUS_RECORDING_PYTHON</key>"), "{plist}");
    assert!(!plist.contains("NEXUS_RECORDING_ROOT"), "{plist}");
}

#[test]
fn windows_runner_invokes_a_spaced_cmd_shim_without_a_cmd_exe_wrapper() {
    // PowerShell passes hand-written quotes through literally, so `cmd.exe /S /C "<path>"` had
    // its quotes stripped straight back off and a spaced installation path was split at the
    // space. PowerShell executes a `.cmd` shim directly, so call it directly.
    let rendered = windows_runner_script(&GatewayServiceSpec {
        executable: PathBuf::from(r"C:\Program Files\Egregore\nexus-gateway.cmd"),
        ..spec()
    });

    assert!(rendered.contains(r"& 'C:\Program Files\Egregore\nexus-gateway.cmd'"));
    assert!(!rendered.contains("cmd.exe"));
    assert!(!rendered.contains(r#"\""#));
    assert!(rendered.contains("$env:NEXUS_GATEWAY_DISCOVERY = 'write'"));
}

#[test]
fn native_service_manager_commands_use_the_shared_bounded_process_boundary() {
    let source = include_str!("../../src/gateway_service.rs");

    assert!(source.contains("lifecycle_process::run_bounded"));
    assert!(!source.contains(".output()"));
    assert!(!source.contains(".status()"));
}

#[test]
fn service_definitions_include_node_and_script_args_when_present() {
    let script_spec = GatewayServiceSpec {
        executable: PathBuf::from("/opt/homebrew/bin/node"),
        args: vec![OsString::from("/repo/gateway/scripts/nexus-gateway.mjs")],
        ..spec()
    };

    let plist = launchd_plist(&script_spec);
    assert!(plist.contains(
        "<key>ProgramArguments</key><array><string>/opt/homebrew/bin/node</string><string>--optimize-for-size</string><string>/repo/gateway/scripts/nexus-gateway.mjs</string></array>"
    ));

    let unit = systemd_unit(&script_spec);
    assert!(unit.contains(
        "ExecStart=\"/opt/homebrew/bin/node\" \"--optimize-for-size\" \"/repo/gateway/scripts/nexus-gateway.mjs\""
    ));

    let ps = windows_runner_script(&script_spec);
    assert!(ps.contains(
        "& '/opt/homebrew/bin/node' '--optimize-for-size' '/repo/gateway/scripts/nexus-gateway.mjs'"
    ));
}

#[test]
fn service_definitions_inject_talk_links_env_when_enabled() {
    let talk_spec = GatewayServiceSpec {
        allow_talk_links: true,
        ..spec()
    };
    assert!(systemd_unit(&talk_spec).contains("Environment=NEXUS_ALLOW_TALK_LINKS=1"));
    assert!(
        launchd_plist(&talk_spec).contains("<key>NEXUS_ALLOW_TALK_LINKS</key><string>1</string>")
    );
    assert!(windows_runner_script(&talk_spec).contains("$env:NEXUS_ALLOW_TALK_LINKS = '1'"));
}

#[test]
fn service_definitions_enforce_default_and_configured_memory_budget_mb() {
    use nexus::gateway_lifecycle::{
        gateway_memory_budget_mb, gateway_node_options_for_budget,
        DEFAULT_GATEWAY_MEMORY_BUDGET_MB,
    };

    // Default 192 MB budget when nexus.toml has no [gateway] section.
    let default_spec = spec();
    assert_eq!(DEFAULT_GATEWAY_MEMORY_BUDGET_MB, 192);
    assert_eq!(
        gateway_node_options_for_budget(192),
        "--max-old-space-size=192 --max-semi-space-size=4"
    );
    let unit = systemd_unit(&default_spec);
    assert!(unit.contains("Environment=\"NODE_OPTIONS=--max-old-space-size=192 --max-semi-space-size=4\""));
    assert!(unit.contains("Environment=MALLOC_ARENA_MAX=2"));
    assert!(unit.contains("Environment=NEXUS_GATEWAY_MEMORY_BUDGET_MB=192"));
    assert!(launchd_plist(&default_spec)
        .contains("<key>NODE_OPTIONS</key><string>--max-old-space-size=192 --max-semi-space-size=4</string>"));
    assert!(windows_runner_script(&default_spec)
        .contains("$env:NODE_OPTIONS = '--max-old-space-size=192 --max-semi-space-size=4'"));

    // Explicit [gateway].memoryBudgetMb in nexus.toml overrides default and clamps to [128, 4096].
    let tmp = tempfile::tempdir().expect("tempdir");
    std::fs::write(tmp.path().join("nexus.toml"), "[gateway]\nmemoryBudgetMb = 384\n").unwrap();
    assert_eq!(gateway_memory_budget_mb(tmp.path()), 384);
    let custom_spec = GatewayServiceSpec {
        executable: PathBuf::from("/usr/bin/node"),
        args: vec![OsString::from("/opt/nexus/nexus-gateway.mjs")],
        home: tmp.path().to_path_buf(),
        ..spec()
    };
    let custom_unit = systemd_unit(&custom_spec);
    assert!(custom_unit.contains("Environment=\"NODE_OPTIONS=--max-old-space-size=384\""));
    assert!(custom_unit.contains("Environment=NEXUS_GATEWAY_MEMORY_BUDGET_MB=384"));
    assert!(
        !custom_unit.contains("--optimize-for-size"),
        "budgets > 256 MB omit --optimize-for-size"
    );

    // Non-node wrapper binaries must never receive Node CLI flags on argv.
    assert!(!unit.contains("--optimize-for-size"));

    // Floor clamping: values below 128 MB clamp to 128 MB and enable --optimize-for-size.
    std::fs::write(tmp.path().join("nexus.toml"), "[gateway]\nmemory_budget_mb = 32\n").unwrap();
    assert_eq!(gateway_memory_budget_mb(tmp.path()), 128);
    let tight_unit = systemd_unit(&custom_spec);
    assert!(tight_unit.contains(
        "ExecStart=\"/usr/bin/node\" \"--optimize-for-size\" \"/opt/nexus/nexus-gateway.mjs\""
    ));
    assert!(tight_unit.contains("Environment=\"NODE_OPTIONS=--max-old-space-size=128 --max-semi-space-size=4\""));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn installed_edited_definition_is_repaired_from_current_custom_prefix_without_starting() {
    use nexus::gateway_service::{
        gateway_service_needs_refresh, rewrite_installed_gateway_service_definition,
    };
    use std::{
        env, fs,
        os::unix::fs::{symlink, MetadataExt, PermissionsExt},
    };

    // This integration target has no other environment-mutating tests. Restore inherited
    // supervision identity even if an assertion fails; never touch the operator's service files.
    struct SavedEnv(Vec<(&'static str, Option<OsString>)>);
    impl Drop for SavedEnv {
        fn drop(&mut self) {
            for (key, value) in &self.0 {
                match value {
                    Some(value) => env::set_var(key, value),
                    None => env::remove_var(key),
                }
            }
        }
    }
    let _saved = SavedEnv(
        [
            "HOME",
            "NEXUS_HOME",
            "XDG_CONFIG_HOME",
            "PATH",
            "NEXUS_GATEWAY_BIN",
            "NEXUS_ALLOW_TALK_LINKS",
            "NEXUS_CLIENT_KEY",
            "NEXUS_SESSION_ID",
            "NEXUS_NAME",
            "NEXUS_TEST_GATEWAY_COMMANDS",
        ]
        .into_iter()
        .map(|key| (key, env::var_os(key)))
        .collect(),
    );
    let temp = tempfile::TempDir::new().unwrap();
    let user = temp.path().join("user");
    let home = user.join(".nexus");
    let config = temp.path().join("config");
    let bin = temp.path().join("custom npm prefix/bin");
    let node_dir = temp.path().join("current node/bin");
    for dir in [&home, &user, &config, &bin, &node_dir] {
        fs::create_dir_all(dir).unwrap();
    }
    let gateway = bin.join("nexus-gateway");
    let node = node_dir.join("node");
    let commands = temp.path().join("service-commands");
    fs::write(&gateway, "#!/usr/bin/env node\n").unwrap();
    fs::write(&node, "#!/bin/sh\nexit 97\n").unwrap();
    let manager = bin.join("systemctl");
    fs::write(
        &manager,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$NEXUS_TEST_GATEWAY_COMMANDS\"\n",
    )
    .unwrap();
    for executable in [&gateway, &node, &manager] {
        fs::set_permissions(executable, fs::Permissions::from_mode(0o700)).unwrap();
    }
    env::set_var("HOME", &user);
    env::set_var("NEXUS_HOME", &home);
    env::set_var("XDG_CONFIG_HOME", &config);
    env::set_var("PATH", env::join_paths([&bin, &node_dir]).unwrap());
    env::set_var("NEXUS_GATEWAY_BIN", &gateway);
    env::set_var("NEXUS_TEST_GATEWAY_COMMANDS", &commands);
    for key in ["NEXUS_CLIENT_KEY", "NEXUS_SESSION_ID", "NEXUS_NAME"] {
        env::remove_var(key);
    }

    let definition = if cfg!(target_os = "macos") {
        user.join("Library/LaunchAgents/io.egregore.nexus.gateway.plist")
    } else {
        config.join("systemd/user/nexus-gateway.service")
    };
    let render = if cfg!(target_os = "macos") {
        launchd_plist
    } else {
        systemd_unit
    };
    assert!(!gateway_service_needs_refresh().unwrap());
    assert!(!rewrite_installed_gateway_service_definition().unwrap());
    assert!(!definition.exists());
    assert!(!commands.exists());

    fs::create_dir_all(definition.parent().unwrap()).unwrap();
    for talk in [true, false] {
        fs::write(
            home.join("nexus.toml"),
            format!("[peer]\nallow_talk_links = {talk}\n"),
        )
        .unwrap();
        env::set_var("NEXUS_ALLOW_TALK_LINKS", if talk { "0" } else { "1" });
        let expected = GatewayServiceSpec {
            executable: node.clone(),
            args: vec![gateway.clone().into_os_string()],
            home: home.clone(),
            log: home.join("gateway.log"),
            allow_talk_links: talk,
        };
        let legacy = GatewayServiceSpec {
            executable: gateway.clone(),
            args: Vec::new(),
            ..expected.clone()
        };
        let edited = if cfg!(target_os = "macos") {
            render(&legacy).replace("<key>NEXUS_HOME</key>", "<key>PATH</key><string>/operator/edited/bin:/usr/bin</string><key>NEXUS_HOME</key>")
        } else {
            render(&legacy).replace(
                "[Service]\n",
                "[Service]\nEnvironment=PATH=/operator/edited/bin:/usr/bin\n",
            )
        };
        fs::write(&definition, &edited).unwrap();
        let retained = temp.path().join(format!("old-definition-{talk}"));
        fs::hard_link(&definition, &retained).unwrap();
        let old = fs::metadata(&definition).unwrap();
        assert!(gateway_service_needs_refresh().unwrap());
        assert!(rewrite_installed_gateway_service_definition().unwrap());
        assert_eq!(fs::read_to_string(&definition).unwrap(), render(&expected));
        // Atomic replacement must not truncate a retained hard link to the old inode.
        assert_eq!(fs::read_to_string(&retained).unwrap(), edited);
        assert_ne!(fs::metadata(&definition).unwrap().ino(), old.ino());
        assert_eq!(
            fs::metadata(&definition).unwrap().mode() & 0o777,
            old.mode() & 0o777
        );
        let calls = fs::read_to_string(&commands).unwrap_or_default();
        assert!(!gateway_service_needs_refresh().unwrap());
        assert!(!rewrite_installed_gateway_service_definition().unwrap());
        assert_eq!(fs::read_to_string(&commands).unwrap_or_default(), calls);
    }
    let calls = fs::read_to_string(&commands).unwrap_or_default();
    if cfg!(target_os = "linux") {
        assert_eq!(
            calls.lines().collect::<Vec<_>>(),
            ["--user daemon-reload", "--user daemon-reload"]
        );
    } else {
        assert!(calls.is_empty());
    }

    fs::remove_file(&definition).unwrap();
    // Both plist and unit contents may be owned by a dotfiles manager at the symlink target.
    for (index, contents) in [launchd_plist(&spec()), systemd_unit(&spec())]
        .iter()
        .enumerate()
    {
        let target = temp.path().join(format!("unrelated-definition-{index}"));
        fs::write(&target, contents).unwrap();
        symlink(&target, &definition).unwrap();
        assert!(gateway_service_needs_refresh().is_err());
        assert!(rewrite_installed_gateway_service_definition().is_err());
        assert_eq!(fs::read_link(&definition).unwrap(), target);
        assert_eq!(fs::read_to_string(&target).unwrap(), *contents);
        fs::remove_file(&definition).unwrap();
    }
    let missing_target = temp.path().join("missing-dotfiles-target");
    symlink(&missing_target, &definition).unwrap();
    assert!(gateway_service_needs_refresh().is_err());
    assert!(rewrite_installed_gateway_service_definition().is_err());
    assert!(!missing_target.exists());
    assert_eq!(fs::read_link(&definition).unwrap(), missing_target);
    fs::remove_file(&definition).unwrap();

    fs::create_dir(&definition).unwrap();
    assert!(gateway_service_needs_refresh().is_err());
    assert!(rewrite_installed_gateway_service_definition().is_err());
    assert!(definition.is_dir());
    fs::remove_dir(&definition).unwrap();

    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let fifo = CString::new(definition.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    assert!(gateway_service_needs_refresh().is_err());
    assert!(rewrite_installed_gateway_service_definition().is_err());
    assert!(!fs::symlink_metadata(&definition).unwrap().is_file());
    fs::remove_file(&definition).unwrap();

    let oversized = vec![b'x'; 64 * 1024 + 1];
    fs::write(&definition, &oversized).unwrap();
    assert!(gateway_service_needs_refresh().is_err());
    assert!(rewrite_installed_gateway_service_definition().is_err());
    assert_eq!(fs::read(&definition).unwrap(), oversized);
    assert_eq!(fs::read_to_string(&commands).unwrap_or_default(), calls);
    assert!(fs::read_dir(definition.parent().unwrap())
        .unwrap()
        .all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".nexus-gateway-")));
    assert!(!home.join("daemon-ipc-endpoint.json").exists());
    assert!(!home.join("gateway.json").exists());
}

fn spec() -> GatewayServiceSpec {
    GatewayServiceSpec {
        executable: PathBuf::from("/opt/egregore gateway/nexus-gateway"),
        args: Vec::new(),
        home: PathBuf::from("/home/alpha/.nexus"),
        log: PathBuf::from("/home/alpha/.nexus/gateway.log"),
        allow_talk_links: false,
    }
}

#[cfg(target_os = "linux")]
#[test]
fn packaged_gateway_receives_the_script_first_even_on_a_small_heap() {
    use nexus::gateway_lifecycle::gateway_exec_args_for_budget;

    let root = PathBuf::from("/opt/egregore-lens/resources/nexus");
    let launcher = root.join("node-runtime/node");
    let script = root.join("gateway/scripts/nexus-gateway.mjs");
    let args = [script.into_os_string(), OsString::from("--api-only")];
    assert_eq!(gateway_exec_args_for_budget(&launcher, &args, 128), args);
}
