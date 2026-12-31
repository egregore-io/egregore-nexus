//! T-1869 core plugin persisted failure state, truthful list/doctor status, and safe retry tests.
//!
//! Verifies:
//! 1. Failed boot migration of a pre-enabled plugin persists `lastFailure` in `registry.json`
//!    while keeping desired `state == "enabled"` (preserving fail-closed boot fencing across
//!    restarts rather than silently flipping to `disabled`).
//! 2. `PluginManager::list_plugins_with_runtime`, `nexus plugins list` (human + JSON),
//!    `nexus plugins status`, `collect_failed_plugins_from_registry`, and `doctor_findings`
//!    truthfully report `failed (desired: enabled)` with the failure reason instead of `enabled`.
//! 3. Restarting `PluginManager` preserves the fail-closed fence when failure persists.
//! 4. Failed `retry_plugin` keeps desired `enabled`, updates persisted failure reason/phase,
//!    writes no migration marker, and keeps the plugin inactive + fenced.
//! 5. Successful `retry_plugin` re-runs `onEnable` hook + migration + durable completion marker
//!    BEFORE clearing `lastFailure`, lifting the fence, and marking the plugin active.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, RwLock};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use nexus::cli::plugin_registry::{
    load_registry, ExtensionPointKind, PluginState,
};
use nexus::daemon::lifecycle::{
    collect_failed_plugins_from_registry, doctor_findings, DaemonPaths, DaemonStatus,
    DeadLetterStatus, GatewayStatus,
};
use nexus::daemon::plugin_manager::PluginManager;
use nexus_store::{PluginDbEngine, RetentionRegistry};

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn write_file(path: &Path, content: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, content).unwrap();
}

#[tokio::test]
async fn failed_boot_migration_persists_failure_fences_restarts_reports_truthfully_and_retries_safely() {
    let dir = tempfile::Builder::new()
        .prefix("t1869-fail-state-")
        .tempdir_in("/tmp")
        .unwrap();
    let home = dir.path();
    let db_path = home.join("nexus.db");
    let db_engine = PluginDbEngine::open(&db_path).expect("open nexus.db");

    // Pre-enabled storage plugin with a fail-closed extension point and an `on-enable` hook
    // controlled by a failure-reason file so we can test boot fail -> restart -> failed retry
    // -> successful retry deterministically.
    let install_dir = home.join("plugins").join("recorder-fixture");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let fail_reason_file = home.join("fail-reason.txt");
    let hook_log_file = home.join("hook-runs.log");
    write_file(&fail_reason_file, "initial boot migration boom");

    let plugin_bin = bin_dir.join("recorder-fixture-bin");
    let script = format!(
        r#"#!/usr/bin/python3
import os, sys
phase = os.environ.get("NEXUS_PLUGIN_PHASE", "")
has_tok = "1" if os.environ.get("NEXUS_PLUGIN_DB_TOKEN") else "0"
with open({log_path:?}, "a") as fh:
    fh.write(f"phase={{phase}} tok={{has_tok}} args={{' '.join(sys.argv[1:])}}\n")
if os.path.exists({fail_path:?}):
    reason = open({fail_path:?}).read().strip()
    sys.stderr.write(reason + "\n")
    sys.exit(1)
sys.exit(0)
"#,
        log_path = hook_log_file.display().to_string(),
        fail_path = fail_reason_file.display().to_string(),
    );
    write_file(&plugin_bin, &script);
    std::fs::set_permissions(&plugin_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let digest = sha256_hex(script.as_bytes());

    let reg = json!({
        "schemaVersion": 1,
        "plugins": {
            "recorder-fixture": {
                "id": "recorder-fixture",
                "state": "enabled",
                "installDir": install_dir.display().to_string(),
                "stateDir": "recorder-fixture",
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "recorder-fixture",
                    "package": "@test/recorder-fixture",
                    "version": "0.1.0",
                    "displayName": "Recorder Fixture",
                    "binary": "bin/recorder-fixture-bin",
                    "stateDir": "recorder-fixture",
                    "storage": {
                        "prefix": "recfix_",
                        "tables": {}
                    },
                    "lifecycle": {
                        "onEnable": ["on-enable"]
                    },
                    "provides": [{
                        "point": "mcp.tools",
                        "rpc": "recfix.mcp_tools",
                        "transport": "oneshot",
                        "order": 100,
                        "timeoutMs": 3000,
                        "failMode": "closed",
                        "toolPrefix": "recfix__"
                    }],
                    "files": {
                        "bin/recorder-fixture-bin": digest
                    }
                }
            }
        }
    });
    write_file(
        &home.join("plugins").join("registry.json"),
        &serde_json::to_string_pretty(&reg).unwrap(),
    );

    let fake_nexus = home.join("fake-nexus");
    write_file(&fake_nexus, "#!/bin/sh\nexit 0\n");

    // 1. First boot: migration fails -> plugin is fenced, token revoked, desired state STAYS
    //    `enabled`, and `lastFailure` is persisted in `registry.json`!
    let pm1 = PluginManager::new(
        home,
        Some(Arc::clone(&db_engine)),
        Arc::new(RwLock::new(RetentionRegistry::default())),
    );
    let report1 = pm1.boot_reconcile().await.expect("boot_reconcile");
    assert!(report1.loaded_plugins.is_empty());
    assert_eq!(report1.skipped_plugins.len(), 1);
    assert!(!pm1.is_enabled("recorder-fixture"));
    assert!(
        pm1.db_token_for("recorder-fixture").is_none(),
        "failed plugin must have DB credential revoked"
    );
    let fence_err = pm1
        .check_fail_closed_boot_fence(ExtensionPointKind::McpTools)
        .unwrap_err();
    assert!(
        fence_err.message.contains("initial boot migration boom"),
        "expected fail-closed fence error, got: {fence_err:?}"
    );
    assert!(
        db_engine
            .plugin_migration_completed("recorder-fixture")
            .await
            .unwrap()
            .is_none(),
        "failed migration must never stamp completion marker"
    );

    let reg_after_boot = load_registry(home).unwrap();
    let rec = &reg_after_boot.plugins["recorder-fixture"];
    assert_eq!(
        rec.state,
        PluginState::Enabled,
        "desired state must stay Enabled so fail-closed fence survives restart"
    );
    assert!(rec.is_failed());
    assert_eq!(rec.effective_status_str(), "failed");
    let lf = rec
        .last_failure
        .as_ref()
        .expect("last_failure must be persisted in registry.json");
    assert_eq!(lf.phase, "boot_migrate");
    assert!(lf.reason.contains("initial boot migration boom"), "{lf:?}");
    assert_eq!(lf.version, "0.1.0");

    // 2. Truthful live `list_plugins_with_runtime` + offline `doctor_findings` + CLI `plugins list`!
    let live_list = pm1.list_plugins_with_runtime().unwrap();
    assert_eq!(live_list.len(), 1);
    assert_eq!(live_list[0].desired_state, PluginState::Enabled);
    assert_eq!(live_list[0].actual_state, "failed");
    assert!(!live_list[0].active_in_daemon);
    assert!(live_list[0]
        .failure_reason
        .as_deref()
        .unwrap_or("")
        .contains("initial boot migration boom"));

    let failed_diag = collect_failed_plugins_from_registry(home);
    assert_eq!(failed_diag.len(), 1);
    assert_eq!(failed_diag[0].plugin_id, "recorder-fixture");
    assert_eq!(failed_diag[0].phase, "boot_migrate");
    assert!(failed_diag[0].reason.contains("initial boot migration boom"));

    let doc_status = DaemonStatus {
        paths: DaemonPaths {
            home: home.to_path_buf(),
            pid_file: home.join("daemon.pid"),
            lock_file: home.join("daemon.lock"),
            log_file: home.join("daemon.log"),
            gateway_file: home.join("gateway.json"),
            shutdown_attribution_file: home.join("shutdown.json"),
        },
        node_id: Some("node-test".into()),
        supervisor: "systemd".into(),
        running: true,
        pid: Some(1234),
        uptime_hint: Some("1m".into()),
        restart_pending: false,
        binary_current: None,
        binary_running: None,
        gateway: GatewayStatus::Missing,
        lane_depths: vec![],
        wedged_intents: 0,
        dead_letters: DeadLetterStatus::default(),
        transport_pairs: vec![],
        startup_revive: None,
        memory: None,
        gateway_storage: None,
        gateway_retention: None,
        unlinked_agents: vec![],
        failed_plugins: failed_diag,
        owner_notice: Default::default(),
        pact_recorder: None,
        store_error: None,
    };
    let findings = doctor_findings(&doc_status);
    let doc_hit = findings
        .iter()
        .find(|f| f.contains("recorder-fixture"))
        .expect("doctor_findings must report failed plugin");
    assert!(doc_hit.contains("desired: enabled"), "{doc_hit}");
    assert!(doc_hit.contains("initial boot migration boom"), "{doc_hit}");
    assert!(doc_hit.contains("nexus plugins retry recorder-fixture"), "{doc_hit}");

    // Verify real `nexus plugins list`, `nexus plugins list --json`, and `nexus plugins status`
    // against this isolated NEXUS_HOME (no running daemon -> reads persisted registry.json).
    let nexus_bin = env!("CARGO_BIN_EXE_nexus");
    let list_human = Command::new(nexus_bin)
        .env("NEXUS_HOME", home)
        .args(["plugins", "list"])
        .output()
        .expect("run nexus plugins list");
    assert!(list_human.status.success());
    let list_human_out = String::from_utf8_lossy(&list_human.stdout);
    assert!(
        list_human_out.contains("failed (desired: enabled)"),
        "CLI list must report failed (desired: enabled), got:\n{list_human_out}"
    );
    assert!(
        list_human_out.contains("initial boot migration boom"),
        "CLI list must include persisted error reason, got:\n{list_human_out}"
    );

    let list_json = Command::new(nexus_bin)
        .env("NEXUS_HOME", home)
        .args(["plugins", "list", "--json"])
        .output()
        .expect("run nexus plugins list --json");
    assert!(list_json.status.success());
    let parsed: Vec<Value> =
        serde_json::from_slice(&list_json.stdout).expect("valid JSON array");
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0]["desiredState"], json!("enabled"));
    assert_eq!(parsed[0]["actualState"], json!("failed"));
    assert_eq!(parsed[0]["state"], json!("enabled"));
    assert!(parsed[0]["lastFailure"]["reason"]
        .as_str()
        .unwrap_or("")
        .contains("initial boot migration boom"));

    let status_out = Command::new(nexus_bin)
        .env("NEXUS_HOME", home)
        .args(["plugins", "status", "recorder-fixture"])
        .output()
        .expect("run nexus plugins status");
    assert!(status_out.status.success());
    let status_txt = String::from_utf8_lossy(&status_out.stdout);
    assert!(
        status_txt.contains("failed (desired: enabled)")
            && status_txt.contains("nexus plugins retry recorder-fixture"),
        "CLI status must report failed + retry hint, got:\n{status_txt}"
    );

    // 3. Simulated daemon restart: new PluginManager over same home MUST preserve the fail-closed
    //    fence because desired state stayed `enabled`!
    let pm2 = PluginManager::new(
        home,
        Some(Arc::clone(&db_engine)),
        Arc::new(RwLock::new(RetentionRegistry::default())),
    );
    let _ = pm2.boot_reconcile().await.expect("second boot_reconcile");
    assert!(!pm2.is_enabled("recorder-fixture"));
    assert!(
        pm2.check_fail_closed_boot_fence(ExtensionPointKind::McpTools)
            .is_err(),
        "fail-closed fence must survive daemon restart"
    );

    // 4. Failed retry: updates persisted reason/phase, keeps desired `enabled`, writes NO marker,
    //    and keeps plugin inactive + fenced!
    write_file(&fail_reason_file, "still broken on retry");
    let retry_err = pm2
        .retry_plugin("recorder-fixture", true, &fake_nexus)
        .await
        .unwrap_err();
    assert!(retry_err.message.contains("still broken on retry"), "{retry_err:?}");
    assert!(!pm2.is_enabled("recorder-fixture"));
    assert!(
        pm2.check_fail_closed_boot_fence(ExtensionPointKind::McpTools)
            .is_err()
    );
    assert!(db_engine
        .plugin_migration_completed("recorder-fixture")
        .await
        .unwrap()
        .is_none());
    let reg_after_failed_retry = load_registry(home).unwrap();
    let rec2 = &reg_after_failed_retry.plugins["recorder-fixture"];
    assert_eq!(rec2.state, PluginState::Enabled);
    let lf2 = rec2.last_failure.as_ref().expect("persisted retry failure");
    assert_eq!(lf2.phase, "retry_migrate");
    assert!(lf2.reason.contains("still broken on retry"), "{lf2:?}");

    // 5. Resolve error & run safe retry: re-runs hook + migration + durable marker BEFORE
    //    clearing `last_failure`, lifting the fail-closed fence, and counting as active!
    std::fs::remove_file(&fail_reason_file).unwrap();
    let recovered = pm2
        .retry_plugin("recorder-fixture", true, &fake_nexus)
        .await
        .expect("safe retry after resolving failure");
    assert_eq!(recovered.state, PluginState::Enabled);
    assert!(recovered.last_failure.is_none());
    assert!(!recovered.is_failed());
    assert!(pm2.is_enabled("recorder-fixture"));
    assert!(
        pm2.check_fail_closed_boot_fence(ExtensionPointKind::McpTools)
            .is_ok(),
        "fail-closed fence must lift once safe retry completes hook, migration, and marker"
    );
    assert_eq!(
        db_engine
            .plugin_migration_completed("recorder-fixture")
            .await
            .unwrap()
            .as_deref(),
        Some("0.1.0"),
        "safe retry must stamp durable migration completion marker"
    );
    let hook_log = std::fs::read_to_string(&hook_log_file).unwrap();
    assert!(
        hook_log.contains("phase=retry tok=1 args=on-enable --yes"),
        "retry must execute onEnable hook with minted DB token in retry phase:\n{hook_log}"
    );
    let live_after = pm2.list_plugins_with_runtime().unwrap();
    assert_eq!(live_after[0].actual_state, "enabled");
    assert!(live_after[0].active_in_daemon);
    assert!(live_after[0].failure_reason.is_none());
    assert!(collect_failed_plugins_from_registry(home).is_empty());
}
