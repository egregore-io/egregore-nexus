#![cfg(test)]

use std::ffi::OsString;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

use tempfile::TempDir;

use super::*;

#[test]
fn explicit_gateway_binary_wins_over_path() {
    let temp = TempDir::new().unwrap();
    let explicit = temp.path().join("chosen-gateway");
    fs::write(&explicit, "fake").unwrap();
    make_executable(&explicit);

    let installation = resolve_gateway_installation(
        Some(explicit.clone().into_os_string()),
        Some(OsString::from("")),
        false,
    )
    .unwrap();

    assert_eq!(installation.executable, explicit);
}

#[test]
fn missing_gateway_is_typed_and_actionable() {
    let error = resolve_gateway_installation(None, Some(OsString::from("")), false).unwrap_err();

    assert_eq!(error.code(), "GATEWAY_NOT_INSTALLED");
    assert!(error.hint().unwrap().contains("@egregore/nexus-gateway"));
}

#[test]
fn path_resolution_finds_gateway_command() {
    let temp = TempDir::new().unwrap();
    let executable = temp.path().join("nexus-gateway");
    fs::write(&executable, "fake").unwrap();
    make_executable(&executable);

    let installation = resolve_gateway_installation(
        None,
        Some(std::env::join_paths([temp.path()]).unwrap()),
        false,
    )
    .unwrap();

    assert_eq!(installation.executable, executable);
}

#[test]
fn windows_path_resolution_finds_the_cmd_shim() {
    let temp = TempDir::new().unwrap();
    let executable = temp.path().join("nexus-gateway.cmd");
    fs::write(&executable, "@echo off").unwrap();

    let installation = resolve_gateway_installation(
        None,
        Some(std::env::join_paths([temp.path()]).unwrap()),
        true,
    )
    .unwrap();

    assert_eq!(installation.executable, executable);
}

#[cfg(windows)]
#[test]
fn windows_gateway_shim_command_invokes_batch_shim_directly() {
    let temp = TempDir::new().unwrap();
    let install_dir = temp.path().join("Program Files/Egregore Nexus");
    fs::create_dir_all(&install_dir).unwrap();
    let launcher = install_dir.join("nexus-gateway.cmd");
    let capture = temp.path().join("argv.txt");
    fs::write(
        &launcher,
        "@echo off\r\n:next\r\nif \"%~1\"==\"\" goto done\r\n>>\"%CAPTURE_ARGS%\" echo %~1\r\nshift\r\ngoto next\r\n:done\r\nexit /b 0\r\n",
    )
    .unwrap();

    let installation =
        resolve_gateway_installation(Some(launcher.clone().into_os_string()), None, true).unwrap();
    let mut command = gateway_command(&installation);
    command
        .arg("--api-only")
        .env("CAPTURE_ARGS", &capture)
        .stdin(Stdio::null());

    assert!(command.status().unwrap().success());
    assert_eq!(
        fs::read_to_string(&capture)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        vec!["--api-only"],
        "the shim must receive its argv intact"
    );
}

#[test]
fn windows_shims_are_never_wrapped_in_a_hand_rolled_cmd_invocation() {
    // `Command::arg` escapes every `"` it is handed, so a manually quoted shim path reaches
    // cmd.exe as a literal `\"C:\...\nexus-gateway.cmd\"` and fails with "is not recognized as an
    // internal or external command". The standard library builds the batch command line
    // correctly, so the executable must be named directly.
    let source = include_str!("../../src/gateway_lifecycle.rs");
    let code: String = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");

    assert!(
        !code.contains("cmd.exe"),
        "gateway spawning must not hand-roll a cmd.exe wrapper"
    );
    assert!(code.contains("Command::new(&installation.executable)"));
}

#[test]
fn cold_gateway_start_has_a_full_minute_readiness_budget() {
    let source = include_str!("../../src/gateway_lifecycle.rs");

    assert!(
        source.contains("GATEWAY_READY_TIMEOUT: Duration = Duration::from_secs(60)"),
        "a capped cold gateway build can exceed the old 12-second readiness window"
    );
}

#[test]
fn gateway_runtime_receives_daemon_ipc_home_not_a_store_url() {
    let source = include_str!("../../src/gateway_lifecycle.rs");

    assert!(source.contains(".env(\"NEXUS_HOME\", &self.paths.home)"));
    assert!(
        !source.contains(".env(\"NEXUS_DB_URL\""),
        "the gateway must not receive a direct durable-store endpoint"
    );
}

#[test]
fn gateway_health_tolerates_one_loaded_event_loop_delay() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0_u8; 256];
        let _ = stream.read(&mut request);
        std::thread::sleep(Duration::from_millis(900));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .unwrap();
    });

    assert!(health_ok(&format!("http://{address}")));
    server.join().unwrap();
}

#[test]
fn gateway_uses_shared_detach_and_never_orchestrates_gateway_migrations() {
    let source = include_str!("../../src/gateway_lifecycle.rs");

    assert!(source.contains("lifecycle_process::spawn_detached"));
    assert!(!source.contains("run_gateway_store_migration"));
    assert!(!source.contains("--migrate-only"));
    assert!(!source.contains("fn detach_command("));
}

struct FakeBackend {
    installed: bool,
    state: Mutex<GatewayRuntimeStatus>,
    operations: Mutex<Vec<&'static str>>,
}

impl FakeBackend {
    fn installed(state: GatewayRuntimeStatus) -> Self {
        Self {
            installed: true,
            state: Mutex::new(state),
            operations: Mutex::new(Vec::new()),
        }
    }

    fn missing() -> Self {
        Self {
            installed: false,
            state: Mutex::new(GatewayRuntimeStatus::Down),
            operations: Mutex::new(Vec::new()),
        }
    }

    fn operations(&self) -> Vec<&'static str> {
        self.operations.lock().unwrap().clone()
    }
}

#[async_trait::async_trait(?Send)]
impl GatewayBackend for FakeBackend {
    fn resolve(&self) -> Result<GatewayInstallation, GatewayLifecycleError> {
        self.operations.lock().unwrap().push("resolve");
        if !self.installed {
            return Err(GatewayLifecycleError::not_installed());
        }
        Ok(GatewayInstallation {
            executable: PathBuf::from("nexus-gateway"),
            args: Vec::new(),
        })
    }

    async fn ensure_daemon(&self) -> Result<(), GatewayLifecycleError> {
        self.operations.lock().unwrap().push("ensure_daemon");
        Ok(())
    }

    fn status(&self) -> GatewayRuntimeStatus {
        self.operations.lock().unwrap().push("status");
        self.state.lock().unwrap().clone()
    }

    fn clear_stale(&self) -> Result<(), GatewayLifecycleError> {
        self.operations.lock().unwrap().push("clear_stale");
        *self.state.lock().unwrap() = GatewayRuntimeStatus::Down;
        Ok(())
    }

    fn spawn(&self, _installation: &GatewayInstallation) -> Result<(), GatewayLifecycleError> {
        self.operations.lock().unwrap().push("spawn");
        Ok(())
    }

    async fn wait_ready(&self) -> Result<GatewayRuntimeStatus, GatewayLifecycleError> {
        self.operations.lock().unwrap().push("wait_ready");
        let live = GatewayRuntimeStatus::Live {
            pid: 41,
            url: "http://localhost:4100".into(),
        };
        *self.state.lock().unwrap() = live.clone();
        Ok(live)
    }

    fn stop(&self, _force: bool) -> Result<(), GatewayLifecycleError> {
        self.operations.lock().unwrap().push("stop");
        *self.state.lock().unwrap() = GatewayRuntimeStatus::Down;
        Ok(())
    }
}

#[tokio::test]
async fn missing_gateway_does_not_ensure_daemon() {
    let backend = FakeBackend::missing();

    let error = start_with(&backend).await.unwrap_err();

    assert_eq!(error.code(), "GATEWAY_NOT_INSTALLED");
    assert_eq!(backend.operations(), ["resolve"]);
}

#[tokio::test]
async fn start_ensures_daemon_before_gateway_spawn() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Down);

    let result = start_with(&backend).await.unwrap();

    assert!(matches!(result, GatewayRuntimeStatus::Live { .. }));
    assert_eq!(
        backend.operations(),
        ["resolve", "ensure_daemon", "status", "spawn", "wait_ready"]
    );
}

#[tokio::test]
async fn live_start_is_idempotent_but_still_ensures_daemon() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Live {
        pid: 41,
        url: "http://localhost:4100".into(),
    });

    start_with(&backend).await.unwrap();

    assert_eq!(
        backend.operations(),
        ["resolve", "ensure_daemon", "status"]
    );
}

#[tokio::test]
async fn start_never_signals_a_degraded_discovery_pid() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Degraded {
        reason: "health probe timed out".into(),
    });

    start_with(&backend).await.unwrap();

    assert_eq!(
        backend.operations(),
        [
            "resolve",
            "ensure_daemon",
            "status",
            "clear_stale",
            "spawn",
            "wait_ready"
        ]
    );
}

#[tokio::test]
async fn restart_stops_only_gateway_then_starts_it() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Live {
        pid: 41,
        url: "http://localhost:4100".into(),
    });

    restart_with(&backend, false).await.unwrap();

    assert_eq!(
        backend.operations(),
        [
            "resolve",
            "ensure_daemon",
            "status",
            "stop",
            "spawn",
            "wait_ready"
        ]
    );
}

#[tokio::test]
async fn restart_requires_force_before_signalling_a_degraded_discovery_pid() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Degraded {
        reason: "health probe timed out".into(),
    });

    let error = restart_with(&backend, false).await.unwrap_err();

    assert!(error.message().contains("--force"));
    assert_eq!(
        backend.operations(),
        ["resolve", "ensure_daemon", "status"]
    );
}

#[tokio::test]
async fn restart_stops_a_live_but_unhealthy_gateway_before_respawn() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Degraded {
        reason: "health probe timed out".into(),
    });

    restart_with(&backend, true).await.unwrap();

    assert_eq!(
        backend.operations(),
        [
            "resolve",
            "ensure_daemon",
            "status",
            "stop",
            "spawn",
            "wait_ready"
        ]
    );
}

#[test]
fn stop_terminates_a_live_but_unhealthy_gateway() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Degraded {
        reason: "health probe timed out".into(),
    });

    stop_with(&backend, true).unwrap();

    assert_eq!(backend.operations(), ["resolve", "status", "stop"]);
}

#[test]
fn stop_requires_force_before_signalling_a_degraded_discovery_pid() {
    let backend = FakeBackend::installed(GatewayRuntimeStatus::Degraded {
        reason: "health probe timed out".into(),
    });

    let error = stop_with(&backend, false).unwrap_err();

    assert!(error.message().contains("--force"));
    assert_eq!(backend.operations(), ["resolve", "status"]);
}

#[test]
fn repo_checkout_fallback_resolves_mjs_launcher_with_absolute_node_path() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("repo");
    let script = repo.join("gateway/scripts/nexus-gateway.mjs");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, "// gateway").unwrap();

    let bin_dir = temp.path().join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let node = bin_dir.join("node");
    fs::write(&node, "#!/bin/sh\n").unwrap();
    make_executable(&node);

    for profile in ["release", "debug"] {
        let exe = repo.join(format!("core/target/{profile}/nexus"));
        fs::create_dir_all(exe.parent().unwrap()).unwrap();
        fs::write(&exe, "binary").unwrap();

        let installation = resolve_gateway_installation_with_exe(
            None,
            Some(std::env::join_paths([&bin_dir]).unwrap()),
            Some(&exe),
            false,
        )
        .unwrap();

        assert_eq!(installation.executable, node);
        assert!(installation.executable.is_absolute());
        assert_eq!(installation.args, vec![script.clone().into_os_string()]);

        let command = gateway_command(&installation);
        assert_eq!(command.get_program(), node.as_os_str());
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            vec![script.as_os_str()]
        );
    }
}

#[test]
fn gateway_resolution_order_prefers_env_then_path_then_repo_checkout() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("repo");
    let script = repo.join("gateway/scripts/nexus-gateway.mjs");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, "// gateway").unwrap();

    let exe = repo.join("core/target/debug/nexus");
    fs::create_dir_all(exe.parent().unwrap()).unwrap();
    fs::write(&exe, "binary").unwrap();

    let node_dir = temp.path().join("node-bin");
    fs::create_dir_all(&node_dir).unwrap();
    let node = node_dir.join("node");
    fs::write(&node, "#!/bin/sh\n").unwrap();
    make_executable(&node);

    let path_dir = temp.path().join("path-bin");
    fs::create_dir_all(&path_dir).unwrap();
    let path_gateway = path_dir.join("nexus-gateway");
    fs::write(&path_gateway, "fake").unwrap();
    make_executable(&path_gateway);

    let explicit_gateway = temp.path().join("explicit-gateway");
    fs::write(&explicit_gateway, "fake").unwrap();
    make_executable(&explicit_gateway);

    let full_path = std::env::join_paths([&path_dir, &node_dir]).unwrap();
    let env_wins = resolve_gateway_installation_with_exe(
        Some(explicit_gateway.clone().into_os_string()),
        Some(full_path.clone()),
        Some(&exe),
        false,
    )
    .unwrap();
    assert_eq!(env_wins.executable, explicit_gateway);
    assert!(env_wins.args.is_empty());

    let path_wins =
        resolve_gateway_installation_with_exe(None, Some(full_path), Some(&exe), false).unwrap();
    assert_eq!(path_wins.executable, path_gateway);
    assert!(path_wins.args.is_empty());

    let repo_wins = resolve_gateway_installation_with_exe(
        None,
        Some(std::env::join_paths([&node_dir]).unwrap()),
        Some(&exe),
        false,
    )
    .unwrap();
    assert_eq!(repo_wins.executable, node);
    assert_eq!(repo_wins.args, vec![script.into_os_string()]);
}

#[test]
fn missing_gateway_error_lists_exact_searched_locations() {
    let temp = TempDir::new().unwrap();
    let missing_explicit = temp.path().join("absent-gateway");
    let explicit_err = resolve_gateway_installation_with_exe(
        Some(missing_explicit.clone().into_os_string()),
        None,
        None,
        false,
    )
    .unwrap_err();
    assert!(explicit_err.message().contains("NEXUS_GATEWAY_BIN="));
    assert!(explicit_err
        .message()
        .contains(&missing_explicit.display().to_string()));

    let repo = temp.path().join("repo");
    let script = repo.join("gateway/scripts/nexus-gateway.mjs");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, "// gateway").unwrap();
    let exe = repo.join("core/target/release/nexus");
    fs::create_dir_all(exe.parent().unwrap()).unwrap();
    fs::write(&exe, "binary").unwrap();

    let empty_bin = temp.path().join("empty-bin");
    fs::create_dir_all(&empty_bin).unwrap();
    let missing_node_err = resolve_gateway_installation_with_exe(
        None,
        Some(std::env::join_paths([&empty_bin]).unwrap()),
        Some(&exe),
        false,
    )
    .unwrap_err();
    assert!(missing_node_err
        .message()
        .contains("NEXUS_GATEWAY_BIN (unset)"));
    assert!(missing_node_err
        .message()
        .contains(&empty_bin.display().to_string()));
    assert!(missing_node_err
        .message()
        .contains(&script.display().to_string()));
    assert!(missing_node_err.message().contains("node on PATH"));

    let outside_exe = temp.path().join("usr/local/bin/nexus");
    let outside_err = resolve_gateway_installation_with_exe(
        None,
        Some(std::env::join_paths([&empty_bin]).unwrap()),
        Some(&outside_exe),
        false,
    )
    .unwrap_err();
    assert!(outside_err
        .message()
        .contains(&outside_exe.display().to_string()));
}

#[test]
fn persist_allow_talk_links_updates_nexus_toml_without_clobbering_existing_settings() {
    let temp = TempDir::new().unwrap();
    let config_path = temp.path().join("nexus.toml");
    fs::write(
        &config_path,
        "# Operator configuration\ndrain_limit = 77\nreap_interval = \"weekly\"\n",
    )
    .unwrap();

    assert!(!allow_talk_links_configured(temp.path()));
    persist_allow_talk_links(temp.path(), true).unwrap();
    assert!(allow_talk_links_configured(temp.path()));

    let updated = fs::read_to_string(&config_path).unwrap();
    assert!(
        updated.contains("# Operator configuration"),
        "comments must be preserved: {updated}"
    );
    let parsed: toml::Table = updated.parse().unwrap();
    assert_eq!(parsed["drain_limit"].as_integer(), Some(77));
    assert_eq!(parsed["reap_interval"].as_str(), Some("weekly"));
    assert_eq!(
        parsed["peer"]["allow_talk_links"].as_bool(),
        Some(true)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&config_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "nexus.toml must be private 0600");
    }

    // Subsequent update inside existing [peer] section also preserves inline comments and sibling keys.
    fs::write(
        &config_path,
        "# header\ndrain_limit = 77\n\n[peer]\n# peer section comment\nnode = \"milan\"\nallow_talk_links = false # default\n",
    )
    .unwrap();
    persist_allow_talk_links(temp.path(), true).unwrap();
    let second = fs::read_to_string(&config_path).unwrap();
    assert!(second.contains("# header"), "{second}");
    assert!(second.contains("# peer section comment"), "{second}");
    assert!(second.contains("# default"), "{second}");
    let second_parsed: toml::Table = second.parse().unwrap();
    assert_eq!(second_parsed["peer"]["node"].as_str(), Some("milan"));
    assert_eq!(
        second_parsed["peer"]["allow_talk_links"].as_bool(),
        Some(true)
    );
}

#[test]
fn persist_allow_talk_links_preserves_original_config_byte_identically_on_replace_failure() {
    let temp = TempDir::new().unwrap();
    let config_path = temp.path().join("nexus.toml");
    let original_bytes =
        b"# Critical operator settings\ndb_path = \"/var/lib/nexus/nexus.db\"\ndrain_limit = 42\n";
    fs::write(&config_path, original_bytes).unwrap();

    let err = persist_allow_talk_links_with_replace(temp.path(), true, |_tmp, _dst| {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "simulated atomic rename failure",
        ))
    })
    .unwrap_err();
    assert!(err.message().contains("simulated atomic rename failure"));

    let after_bytes = fs::read(&config_path).unwrap();
    assert_eq!(
        after_bytes.as_slice(),
        original_bytes,
        "failed atomic replace must leave nexus.toml byte-identical"
    );

    let leftover_entries: Vec<String> = fs::read_dir(temp.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        leftover_entries,
        vec!["nexus.toml".to_string()],
        "failed atomic replace must clean up temporary files"
    );
}

#[test]
fn gateway_health_probe_parses_storage_and_retention_diagnostics() {
    let temp = TempDir::new().unwrap();
    fs::write(temp.path().join("gateway.db-wal"), vec![0_u8; 4096]).unwrap();

    let payload = r#"{
        "status":"ok",
        "store":"gateway",
        "storage":{
            "dbBytes":1048576,
            "walBytes":4096,
            "freelistBytes":65536,
            "autoVacuum":"incremental",
            "reclaimNeedsVacuum":false
        },
        "retention":{
            "oldestEventAt":1700000000000,
            "retentionDays":7,
            "maxRows":100000,
            "maxBytes":268435456,
            "lastPrunedAt":1700000100000,
            "prunedRowsTotal":500,
            "reclaimedPagesTotal":16,
            "lastPruneError":null
        }
    }"#;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0_u8; 256];
        let _ = stream.read(&mut request);
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            payload.len(),
            payload
        );
        stream.write_all(resp.as_bytes()).unwrap();
    });

    let (storage, retention) =
        probe_gateway_health_storage(temp.path(), &format!("http://{address}"));
    server.join().unwrap();

    assert_eq!(
        storage,
        Some(GatewayStorageDiagnostics {
            db_bytes: 1_048_576,
            wal_bytes: Some(4096),
            freelist_bytes: Some(65_536),
            auto_vacuum: Some("incremental".into()),
            reclaim_needs_vacuum: false,
        })
    );
    assert_eq!(
        retention,
        Some(GatewayRetentionDiagnostics {
            oldest_event_at: Some(1_700_000_000_000),
            retention_days: 7,
            max_rows: 100_000,
            max_bytes: 268_435_456,
            last_pruned_at: Some(1_700_000_100_000),
            pruned_rows_total: 500,
            reclaimed_pages_total: 16,
            last_prune_error: None,
        })
    );
}

#[test]
fn gateway_health_probe_decodes_chunked_response() {
    let temp = TempDir::new().unwrap();
    let payload = r#"{"status":"ok","storage":{"dbBytes":8192,"freelistBytes":0,"autoVacuum":"none","reclaimNeedsVacuum":true},"retention":{"oldestEventAt":null,"retentionDays":7,"maxRows":100000,"maxBytes":268435456,"lastPrunedAt":null,"prunedRowsTotal":0,"reclaimedPagesTotal":0,"lastPruneError":"sqlite_full"}}"#;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0_u8; 256];
        let _ = stream.read(&mut request);
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            payload.len(),
            payload
        );
        stream.write_all(resp.as_bytes()).unwrap();
    });

    let (storage, retention) =
        probe_gateway_health_storage(temp.path(), &format!("http://{address}"));
    server.join().unwrap();

    assert_eq!(
        storage,
        Some(GatewayStorageDiagnostics {
            db_bytes: 8192,
            wal_bytes: None,
            freelist_bytes: Some(0),
            auto_vacuum: Some("none".into()),
            reclaim_needs_vacuum: true,
        })
    );
    assert_eq!(
        retention
            .as_ref()
            .and_then(|r| r.last_prune_error.as_deref()),
        Some("sqlite_full")
    );
}

#[test]
fn offline_gateway_storage_never_reads_gateway_db_files_directly_and_json_report_is_additive() {
    let temp = TempDir::new().unwrap();
    assert_eq!(read_offline_gateway_storage(temp.path()), (None, None));

    fs::write(temp.path().join("gateway.db"), vec![0_u8; 1234]).unwrap();
    fs::write(temp.path().join("gateway.db-wal"), vec![0_u8; 567]).unwrap();

    // Core does not read Gateway-owned SQLite or WAL files directly (T-1866).
    let (storage, retention) = read_offline_gateway_storage(temp.path());
    assert!(retention.is_none());
    assert!(storage.is_none());

    let without_storage = GatewayStatusReport {
        installed: true,
        daemon_running: true,
        runtime: GatewayRuntimeStatus::Down,
        log_path: temp.path().join("gateway.log"),
        storage: None,
        retention: None,
        projection: None,
    };
    let json_without = serde_json::to_value(&without_storage).unwrap();
    assert!(json_without.get("storage").is_none());
    assert!(json_without.get("retention").is_none());
    assert!(json_without.get("projection").is_none());

    let with_storage = GatewayStatusReport {
        storage: Some(GatewayStorageDiagnostics {
            db_bytes: 1234,
            wal_bytes: Some(567),
            freelist_bytes: None,
            auto_vacuum: None,
            reclaim_needs_vacuum: false,
        }),
        ..without_storage
    };
    let json_with = serde_json::to_value(&with_storage).unwrap();
    assert_eq!(json_with["storage"]["dbBytes"], 1234);
    assert_eq!(json_with["storage"]["walBytes"], 567);
}

#[test]
fn gateway_health_probe_handles_overflowing_content_length_and_chunk_size_without_panicking() {
    assert_eq!(decode_chunked_body(b"ffffffffffffffff\r\n"), None);
    assert_eq!(
        decode_chunked_body(b"5\r\nhello\r\nffffffffffffffff\r\n"),
        None
    );

    let temp = TempDir::new().unwrap();
    for raw_response in [
        "HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551615\r\nConnection: close\r\n\r\n",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nffffffffffffffff\r\n",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 256];
            let _ = stream.read(&mut request);
            stream.write_all(raw_response.as_bytes()).unwrap();
        });

        let (storage, retention) =
            probe_gateway_health_storage(temp.path(), &format!("http://{address}"));
        server.join().unwrap();

        assert_eq!((storage, retention), (None, None));
    }
}

#[test]
fn gateway_health_probe_enforces_total_deadline_on_trickled_headers() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0_u8; 256];
        let _ = stream.read(&mut request);
        let partial = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n";
        for byte in partial {
            if stream.write_all(&[*byte]).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(35));
        }
    });

    let started = std::time::Instant::now();
    let probe = probe_health_with_timeout(&format!("http://{address}"), Duration::from_millis(180));
    let elapsed = started.elapsed();
    let _ = server.join();

    assert!(probe.is_none(), "trickled partial headers must fail closed");
    assert!(
        elapsed < Duration::from_millis(600),
        "probe exceeded bounded total deadline: {elapsed:?}"
    );
}

#[test]
fn gateway_health_probe_enforces_total_deadline_on_trickled_body() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0_u8; 256];
        let _ = stream.read(&mut request);
        if stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\nConnection: close\r\n\r\n")
            .is_err()
        {
            return;
        }
        for _ in 0..40 {
            if stream.write_all(b"{").is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(35));
        }
    });

    let started = std::time::Instant::now();
    let probe = probe_health_with_timeout(&format!("http://{address}"), Duration::from_millis(180));
    let elapsed = started.elapsed();
    let _ = server.join();

    assert!(probe.is_none(), "trickled incomplete body must fail closed");
    assert!(
        elapsed < Duration::from_millis(600),
        "probe exceeded bounded total deadline: {elapsed:?}"
    );
}

#[cfg(unix)]
fn make_executable(path: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = fs::metadata(path).unwrap().permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(path, permissions).unwrap();
}

#[cfg(windows)]
fn make_executable(_path: &std::path::Path) {}

#[test]
fn gateway_status_reports_a_stalled_projection_plainly() {
    let body = r#"{"status":"ok","store":"gateway","projection":{"status":"degraded","lastError":"projection_stalled","since":1796928536532,"throughSeq":2939,"daemonEpoch":"boot_1","consecutiveFailures":1}}"#;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0_u8; 256];
        let _ = stream.read(&mut request);
        stream.write_all(response.as_bytes()).unwrap();
    });

    let projection = probe_gateway_health_projection(&format!("http://{address}"))
        .expect("health body carries projection status");
    server.join().unwrap();

    assert!(projection.is_stalled());
    assert_eq!(projection.through_seq, Some(2939));
    let line = format_projection_line(&projection);
    assert!(
        line.starts_with("projection: STALLED at seq 2939"),
        "{line}"
    );

    let healthy = GatewayProjectionHealth {
        status: "ok".into(),
        last_error: None,
        since: None,
        through_seq: Some(7),
        daemon_epoch: Some("boot_1".into()),
    };
    assert_eq!(format_projection_line(&healthy), "projection: ok at seq 7");
}

#[test]
fn windows_gateway_cmd_shim_unwraps_directly_to_node_exe() {
    let dir = TempDir::new().unwrap();
    let npm_dir = dir.path().join("npm");
    let script = npm_dir
        .join("node_modules")
        .join("@egregore")
        .join("nexus")
        .join("bin")
        .join("nexus-gateway.mjs");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, "#!/usr/bin/env node\nconsole.log('ok');\n").unwrap();
    let node_exe = npm_dir.join("node.exe");
    fs::write(&node_exe, b"MZnode").unwrap();
    let shim = npm_dir.join("nexus-gateway.cmd");
    fs::write(
        &shim,
        "@ECHO off\r\n\"%_prog%\"  \"%dp0%\\node_modules\\@egregore\\nexus\\bin\\nexus-gateway.mjs\" %*\r\n",
    )
    .unwrap();

    let resolved = resolve_gateway_installation(None, Some(npm_dir.as_os_str().to_os_string()), true)
        .expect("must unwrap nexus-gateway.cmd directly to node.exe");
    assert_eq!(
        fs::canonicalize(&resolved.executable).unwrap(),
        fs::canonicalize(&node_exe).unwrap()
    );
    assert_eq!(resolved.args.len(), 1);
    assert_eq!(
        fs::canonicalize(Path::new(&resolved.args[0])).unwrap(),
        fs::canonicalize(&script).unwrap()
    );
}

#[test]
fn bundled_node_near_exe_is_resolved_for_standalone_windows_bundles() {
    let dir = TempDir::new().unwrap();
    let bin_dir = dir.path().join("runtime").join("bin");
    let node_dir = dir.path().join("runtime").join("node");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&node_dir).unwrap();
    let nexus_exe = bin_dir.join("nexus.exe");
    fs::write(&nexus_exe, b"MZnexus").unwrap();

    // 1. `<runtime>/node/node.exe` when no sibling `bin/node.exe` exists.
    let nested_node = node_dir.join("node.exe");
    fs::write(&nested_node, b"MZnode").unwrap();
    let found_nested = resolve_bundled_node_near_exe(Some(&nexus_exe), true)
        .expect("must find ../node/node.exe");
    assert!(found_nested.ends_with(Path::new("node").join("node.exe")));

    // 2. Sibling `<runtime>/bin/node.exe` takes precedence over `../node/node.exe`.
    let sibling_node = bin_dir.join("node.exe");
    fs::write(&sibling_node, b"MZnode").unwrap();
    let found_sibling = resolve_bundled_node_near_exe(Some(&nexus_exe), true)
        .expect("must find sibling bin/node.exe");
    assert_eq!(
        fs::canonicalize(&found_sibling).unwrap(),
        fs::canonicalize(&sibling_node).unwrap()
    );
}
