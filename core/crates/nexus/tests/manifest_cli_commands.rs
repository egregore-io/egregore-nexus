//! T-1866 Slice 8b end-to-end integration tests: manifest-declared plugin CLI commands.
//!
//! Executes the real compiled `nexus` binary against isolated temporary `$NEXUS_HOME` directories
//! to verify all 5 core rules and 7 gaps:
//! 1. Strictly manifest-gated routing: stray `nexus-*` binaries on `PATH` or `$NEXUS_HOME/bin`
//!    are NEVER executed.
//! 2. Collision refusal at install (`--no-enable` and enabled), enable, and upgrade against both
//!    core built-ins and other plugins.
//! 3. Enabled plugin commands appear in `nexus --help` (marked `[plugin: <id>]` with subcommands
//!    and descriptions) and in `nexus plugins list` (human + JSON with `displayName`/`summary`/`commands`).
//! 4. Per-command and per-subcommand `tier` (`agent` | `admin` | `operator`) and `permission`
//!    gates are enforced BEFORE spawning the plugin binary.
//! 5. Every routed or denied call writes structured logs with `plugin_id`, `command`, `subcommand`,
//!    `trace_id`, `duration_ms`, and `exit_code` without logging raw CLI arguments.
//! 6. Disabling a plugin removes `$NEXUS_HOME/bin/nexus-<cmd>`, immediately removes the command
//!    from `nexus --help`, and a stray `PATH` binary cannot resurrect it.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use nexus::cli::plugin_registry::{
    add_plugin, disable_plugin, enable_plugin, PluginCommandSpec, PluginCommandTier,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginSubcommandSpec, PluginTier,
    PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::plugin_manager::PluginManager;
use nexus_contracts::codes;
use nexus_store::RetentionRegistry;
use serde_json::Value;
use sha2::{Digest, Sha256};

fn nexus_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_nexus"))
}

fn write_exec(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn build_cli_plugin_pkg(
    root: &Path,
    tag: &str,
    id: &str,
    version: &str,
    commands: Vec<PluginCommandSpec>,
    script: &str,
) -> PathBuf {
    let pkg = root.join(format!("pkg-{tag}"));
    let bin_rel = format!("bin/nexus-{id}");
    write_exec(&pkg.join(&bin_rel), script);
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    let mut files = BTreeMap::new();
    files.insert(bin_rel.clone(), digest);
    let manifest = PluginManifest {
        schema_version: 2,
        id: id.to_string(),
        package: format!("@test/{id}"),
        version: version.to_string(),
        display_name: Some(format!("Plugin {id}")),
        summary: Some(format!("Summary for {id}")),
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands,
        binary: bin_rel,
        state_dir: Some(id.to_string()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: None,
        provides: vec![],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec![format!("{id}.cli")],
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

fn clean_nexus_cmd(nexus_home: &Path, path_env: &str) -> Command {
    let mut cmd = Command::new(nexus_bin());
    cmd.env_clear()
        .env("HOME", nexus_home)
        .env("NEXUS_HOME", nexus_home)
        .env("NEXUS_NO_SETUP", "1")
        .env("PATH", path_env);
    cmd
}

fn read_cli_spool_logs(nexus_home: &Path) -> String {
    let logs_dir = nexus_store::nexus_logs_dir(nexus_home);
    let Ok(entries) = fs::read_dir(&logs_dir) else {
        return String::new();
    };
    let mut all = String::new();
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            if let Ok(body) = fs::read_to_string(&p) {
                all.push_str(&body);
            }
        }
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manifest_cli_routing_collisions_help_permissions_and_logging() {
    let tmp = tempfile::tempdir().unwrap();
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let nexus_home = tmp.path().join("nexus-home");
    let fake_path_dir = tmp.path().join("fake-path");
    fs::create_dir_all(&nexus_home).unwrap();
    fs::create_dir_all(&fake_path_dir).unwrap();
    fs::set_permissions(&nexus_home, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&fake_path_dir, fs::Permissions::from_mode(0o700)).unwrap();

    let sys_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into());
    let path_with_fake = format!("{}:{sys_path}", fake_path_dir.display());
    let nbin = nexus_bin();

    // -------------------------------------------------------------------------
    // 1. Stray `nexus-rogue` on PATH and in `$NEXUS_HOME/bin` MUST NOT be routed!
    // -------------------------------------------------------------------------
    let rogue_marker = tmp.path().join("rogue-ran.flag");
    let rogue_script = format!("#!/bin/sh\ntouch \"{}\"\nexit 0\n", rogue_marker.display());
    write_exec(&fake_path_dir.join("nexus-rogue"), &rogue_script);
    write_exec(&nexus_home.join("bin/nexus-rogue"), &rogue_script);

    let rogue_out = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .arg("rogue")
        .output()
        .expect("run nexus rogue");
    assert!(
        !rogue_out.status.success(),
        "undeclared PATH/$NEXUS_HOME/bin binary must not be routed"
    );
    assert!(
        !rogue_marker.exists(),
        "stray nexus-rogue binary MUST NEVER execute without an enabled manifest declaration"
    );

    // -------------------------------------------------------------------------
    // 2. Collision refusal: core built-in commands & plugin-vs-plugin (even disabled!).
    // -------------------------------------------------------------------------
    let shadow_core_pkg = build_cli_plugin_pkg(
        tmp.path(),
        "shadow-core",
        "shadower",
        "1.0.0",
        vec![PluginCommandSpec {
            name: "launch".into(),
            description: "Try to shadow core launch".into(),
            tier: PluginCommandTier::Agent,
            permission: None,
            subcommands: vec![],
        }],
        "#!/bin/sh\nexit 0\n",
    );
    let shadow_err = add_plugin(
        &nexus_home,
        shadow_core_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nbin,
    )
    .await
    .expect_err("plugin declaring core built-in command 'launch' must be refused at install");
    assert!(
        shadow_err.message.contains("cannot shadow a built-in"),
        "unexpected core collision error: {shadow_err:?}"
    );

    let run_log = tmp.path().join("widgets-invocations.log");
    let widgets_script = format!(
        "#!/bin/sh\nprintf '%s|%s|%s|%s\\n' \"$NEXUS_PLUGIN_ID\" \"$NEXUS_CLI_COMMAND\" \"$NEXUS_TRACE_ID\" \"$*\" >> \"{}\"\nexit 0\n",
        run_log.display()
    );
    let widgets_cmd = PluginCommandSpec {
        name: "widgets".into(),
        description: "Manage workspace widgets".into(),
        tier: PluginCommandTier::Agent,
        permission: None,
        subcommands: vec![
            PluginSubcommandSpec {
                name: "list".into(),
                description: "List workspace widgets".into(),
                tier: Some(PluginCommandTier::Agent),
                permission: None,
            },
            PluginSubcommandSpec {
                name: "rotate".into(),
                description: "Rotate widget credentials".into(),
                tier: Some(PluginCommandTier::Admin),
                permission: Some("admin:widgets".into()),
            },
            PluginSubcommandSpec {
                name: "write".into(),
                description: "Write scoped widget settings".into(),
                tier: Some(PluginCommandTier::Agent),
                permission: Some("widgets:write".into()),
            },
            PluginSubcommandSpec {
                name: "purge".into(),
                description: "Purge all widget state".into(),
                tier: Some(PluginCommandTier::Operator),
                permission: Some("operator:widgets".into()),
            },
        ],
    };

    // Install `widgets` disabled first (`--no-enable`), then attempt installing a second plugin
    // claiming the same `widgets` command -> MUST be refused at install time even while disabled!
    let widgets_pkg = build_cli_plugin_pkg(
        tmp.path(),
        "widgets-v1",
        "widgets",
        "1.0.0",
        vec![widgets_cmd.clone()],
        &widgets_script,
    );
    add_plugin(
        &nexus_home,
        widgets_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nbin,
    )
    .await
    .expect("install widgets disabled");

    let collider_pkg = build_cli_plugin_pkg(
        tmp.path(),
        "collider",
        "collider",
        "1.0.0",
        vec![PluginCommandSpec {
            name: "widgets".into(),
            description: "Conflicting widgets command".into(),
            tier: PluginCommandTier::Agent,
            permission: None,
            subcommands: vec![],
        }],
        "#!/bin/sh\nexit 0\n",
    );
    let col_err = add_plugin(
        &nexus_home,
        collider_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nbin,
    )
    .await
    .expect_err("second plugin claiming 'widgets' must be refused at install");
    assert_eq!(col_err.code, codes::CONFLICT);
    assert!(
        col_err.message.contains("collides"),
        "expected collision conflict message, got: {col_err:?}"
    );

    // Also install an unrelated plugin `helper` and verify upgrading it to claim `widgets` is
    // refused by `PluginManager::upgrade_plugin`!
    let initial_helper = build_cli_plugin_pkg(
        tmp.path(),
        "helper-v1",
        "helper",
        "1.0.0",
        vec![PluginCommandSpec {
            name: "helper".into(),
            description: "Helper command".into(),
            tier: PluginCommandTier::Agent,
            permission: None,
            subcommands: vec![],
        }],
        "#!/bin/sh\nexit 0\n",
    );
    add_plugin(
        &nexus_home,
        initial_helper.to_str().unwrap(),
        None,
        true,
        true,
        &nbin,
    )
    .await
    .unwrap();
    let colliding_helper = build_cli_plugin_pkg(
        tmp.path(),
        "helper-v2-collide",
        "helper",
        "2.0.0",
        vec![PluginCommandSpec {
            name: "widgets".into(),
            description: "Collide on upgrade".into(),
            tier: PluginCommandTier::Agent,
            permission: None,
            subcommands: vec![],
        }],
        "#!/bin/sh\nexit 0\n",
    );
    let pm = PluginManager::new(
        &nexus_home,
        None,
        Arc::new(std::sync::RwLock::new(RetentionRegistry::default())),
    );
    let up_err = pm
        .upgrade_plugin(
            "helper",
            colliding_helper.to_str().unwrap(),
            None,
            true,
            &nbin,
        )
        .await
        .expect_err("upgrade introducing command collision must be refused");
    assert_eq!(up_err.code, codes::CONFLICT);

    // -------------------------------------------------------------------------
    // 3. Before enable: `widgets` is NOT in `nexus --help` and refuses execution cleanly.
    // -------------------------------------------------------------------------
    let help_before = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .arg("--help")
        .output()
        .expect("nexus --help before enable");
    assert!(help_before.status.success());
    let help_before_txt = String::from_utf8_lossy(&help_before.stdout);
    assert!(
        !help_before_txt.contains("widgets"),
        "installed-but-disabled plugin command must not appear in nexus --help: {help_before_txt}"
    );

    // Enable `widgets`!
    enable_plugin(&nexus_home, "widgets", true, &nbin)
        .await
        .expect("enable widgets");
    assert!(
        nexus_home.join("bin/nexus-widgets").is_file(),
        "enabling widgets must install verified $NEXUS_HOME/bin/nexus-widgets shim"
    );

    // -------------------------------------------------------------------------
    // 4. After enable: `nexus --help` and `nexus plugins list` show manifest `commands`.
    // -------------------------------------------------------------------------
    let help_after = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .arg("--help")
        .output()
        .expect("nexus --help after enable");
    assert!(help_after.status.success());
    let help_after_txt = String::from_utf8_lossy(&help_after.stdout);
    assert!(
        help_after_txt.contains("Plugin Commands:"),
        "{help_after_txt}"
    );
    assert!(help_after_txt.contains("widgets"), "{help_after_txt}");
    assert!(
        help_after_txt.contains("Manage workspace widgets [plugin: widgets]"),
        "{help_after_txt}"
    );
    assert!(help_after_txt.contains("list"), "{help_after_txt}");
    assert!(help_after_txt.contains("rotate"), "{help_after_txt}");
    assert!(help_after_txt.contains("[admin]"), "{help_after_txt}");
    assert!(help_after_txt.contains("purge"), "{help_after_txt}");
    assert!(help_after_txt.contains("[operator]"), "{help_after_txt}");

    let list_human = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .args(["plugins", "list"])
        .output()
        .expect("nexus plugins list");
    assert!(list_human.status.success());
    let list_human_txt = String::from_utf8_lossy(&list_human.stdout);
    assert!(
        list_human_txt.contains("cmd=nexus widgets"),
        "nexus plugins list must display declared command: {list_human_txt}"
    );

    let list_json = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .args(["plugins", "list", "--json"])
        .output()
        .expect("nexus plugins list --json");
    assert!(list_json.status.success());
    let list_val: Value = serde_json::from_slice(&list_json.stdout).unwrap();
    let widgets_entry = list_val
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "widgets")
        .expect("widgets entry in plugins list --json");
    assert_eq!(widgets_entry["manifest"]["displayName"], "Plugin widgets");
    assert_eq!(widgets_entry["manifest"]["summary"], "Summary for widgets");
    assert_eq!(widgets_entry["manifest"]["commands"][0]["name"], "widgets");
    assert_eq!(
        widgets_entry["manifest"]["commands"][0]["subcommands"]
            .as_array()
            .unwrap()
            .len(),
        4
    );

    // Boot a live in-process daemon IPC server on `$NEXUS_HOME` with authoritative registered
    // `Sessions` rows so `plugin.cli.verify_caller_tier` verifies `Admin` tier server-side
    // (never trusting env `NEXUS_TIER`)!
    let db_path = nexus_home.join("nexus.db");
    let daemon_store = nexus_store::DaemonStore::open(db_path.to_str().unwrap())
        .await
        .expect("open nexus.db");
    let store = Arc::new(daemon_store.compatibility_store());
    for (aid, sid, name, ck, tier) in [
        (
            "a_test_agent",
            "s_test_agent",
            "kernel",
            "ck_test_agent",
            "agent",
        ),
        (
            "a_test_admin",
            "s_test_admin",
            "triage",
            "ck_test_admin",
            "admin",
        ),
    ] {
        nexus_store::repos::Agents::new(&store)
            .create(nexus_store::repos::NewAgent {
                agent_id: aid.into(),
                name: Some(name.into()),
                project: "default".into(),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some(tier.into()),
                owner: None,
            })
            .await
            .expect("register agent");
        let session_id = nexus_contracts::SessionId(sid.into());
        nexus_store::repos::Sessions::new(&store)
            .create(nexus_store::repos::NewSession {
                session_id: session_id.clone(),
                name: Some(name.into()),
                agent: Some("claude".into()),
                kind: "agent".into(),
                role: None,
                tier: tier.into(),
                harness_session_id: Some(format!("hs_{name}")),
                client_key: Some(ck.into()),
                cwd: None,
                project: "default".into(),
                transport: Some("acp".into()),
            })
            .await
            .expect("register session");
        nexus_store::repos::Sessions::new(&store)
            .set_agent_id(&session_id, aid)
            .await
            .expect("bind session to agent");
    }
    let mut cfg = nexus_common::Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let app_state = nexus::daemon::app::AppState::wire_pty(store.clone(), &cfg)
        .with_nexus_home(nexus_home.to_string_lossy());
    let _ipc_handle = nexus::daemon::daemon_ipc::spawn_daemon_ipc(
        app_state.clone(),
        "boot-t1866-s8b".into(),
        &nexus_home,
    )
    .expect("spawn daemon IPC");

    // -------------------------------------------------------------------------
    // 5. Routing + per-command/subcommand permission gates + structured logging!
    // -------------------------------------------------------------------------
    // 5a. Normal agent -> ALLOWED on `list`, logged without raw args!
    let agent_list = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .env("NEXUS_NAME", "kernel")
        .env("NEXUS_CLIENT_KEY", "ck_test_agent")
        .env("NEXUS_TIER", "agent")
        .args(["widgets", "list", "top-secret-arg-do-not-log"])
        .output()
        .expect("agent nexus widgets list");
    assert!(
        agent_list.status.success(),
        "agent must be allowed on agent-tier subcommand: stderr={}",
        String::from_utf8_lossy(&agent_list.stderr)
    );

    // 5b. Normal agent -> DENIED on `rotate` (admin), `write` (custom permission), `purge` (operator),
    //     AND denied when attempting leading-flag bypasses (`--json purge`, `-- purge`, `--flag val rotate`)
    //     OR spoofing `NEXUS_TIER=admin`!
    let invocations_before_denials = fs::read_to_string(&run_log).unwrap_or_default();
    for (label, ck, env_tier, args) in [
        (
            "agent-rotate",
            "ck_test_agent",
            "agent",
            vec!["widgets", "rotate"],
        ),
        (
            "agent-write-custom-perm",
            "ck_test_agent",
            "agent",
            vec!["widgets", "write"],
        ),
        (
            "agent-flag-bypass-json",
            "ck_test_agent",
            "agent",
            vec!["widgets", "--json", "purge"],
        ),
        (
            "agent-flag-bypass-dashdash",
            "ck_test_agent",
            "agent",
            vec!["widgets", "--", "purge"],
        ),
        (
            "agent-flag-bypass-rotate",
            "ck_test_agent",
            "agent",
            vec!["widgets", "--format", "json", "rotate"],
        ),
        (
            "agent-spoofed-tier-admin",
            "ck_test_agent",
            "admin",
            vec!["widgets", "rotate"],
        ),
        (
            "unknown-ck-spoofed-tier-admin",
            "ck_unknown_spoof",
            "admin",
            vec!["widgets", "rotate"],
        ),
        (
            "admin-agent-purge",
            "ck_test_admin",
            "admin",
            vec!["widgets", "purge"],
        ),
        (
            "admin-agent-custom-perm",
            "ck_test_admin",
            "admin",
            vec!["widgets", "write"],
        ),
    ] {
        let out = clean_nexus_cmd(&nexus_home, &path_with_fake)
            .env("NEXUS_NAME", "kernel")
            .env("NEXUS_CLIENT_KEY", ck)
            .env("NEXUS_TIER", env_tier)
            .args(&args)
            .output()
            .unwrap_or_else(|e| panic!("{label} failed to run: {e}"));
        assert!(
            !out.status.success(),
            "{label} MUST be denied, stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("permission denied"),
            "{label} expected permission denied: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    assert_eq!(
        fs::read_to_string(&run_log).unwrap_or_default(),
        invocations_before_denials,
        "denied commands MUST NOT spawn the plugin binary"
    );

    // 5c. DB-verified Admin agent (`ck_test_admin` with `tier = 'admin'` in `nexus.db`) -> ALLOWED on `rotate`!
    let admin_rotate = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .env("NEXUS_NAME", "triage")
        .env("NEXUS_CLIENT_KEY", "ck_test_admin")
        .env("NEXUS_TIER", "agent") // even without NEXUS_TIER=admin in env, DB tier is authoritative!
        .args(["widgets", "rotate"])
        .output()
        .expect("admin agent nexus widgets rotate");
    assert!(
        admin_rotate.status.success(),
        "DB-verified admin agent must be allowed on admin-tier subcommand: stderr={}",
        String::from_utf8_lossy(&admin_rotate.stderr)
    );

    // 5d. Verified local human operator (clean env, zero agent markers) -> ALLOWED on `write` and `purge`!
    let op_write = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .args(["widgets", "write"])
        .output()
        .expect("operator nexus widgets write");
    assert!(
        op_write.status.success(),
        "local human operator must be allowed on custom-permission subcommand: stderr={}",
        String::from_utf8_lossy(&op_write.stderr)
    );
    let op_purge = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .args(["widgets", "purge"])
        .output()
        .expect("operator nexus widgets purge");
    assert!(
        op_purge.status.success(),
        "local human operator must be allowed on operator-tier subcommand: stderr={}",
        String::from_utf8_lossy(&op_purge.stderr)
    );
    let final_invocations = fs::read_to_string(&run_log).unwrap_or_default();
    assert!(
        final_invocations.contains("widgets|widgets|trc_") && final_invocations.contains("|purge"),
        "expected operator purge invocation in run log: {final_invocations}"
    );

    // Verify structured spool logs contain `plugin.cli.routed` + `plugin.cli.denied`,
    // `plugin_id`, `trace_id`, `duration_ms`, `exit_code`, and ZERO secret argument leakage!
    let spool = read_cli_spool_logs(&nexus_home);
    assert!(
        spool.contains("\"plugin.cli.routed\""),
        "missing routed log: {spool}"
    );
    assert!(
        spool.contains("\"plugin.cli.denied\""),
        "missing denied log: {spool}"
    );
    assert!(
        spool.contains("\"plugin_id\":\"widgets\""),
        "missing plugin_id: {spool}"
    );
    assert!(
        spool.contains("\"trace_id\":\"trc_"),
        "missing trace_id: {spool}"
    );
    assert!(
        spool.contains("\"duration_ms\":"),
        "missing duration_ms: {spool}"
    );
    assert!(
        spool.contains("\"exit_code\":0"),
        "missing exit_code: {spool}"
    );
    assert!(
        !spool.contains("top-secret-arg-do-not-log"),
        "raw CLI arguments must never be written to logs: {spool}"
    );

    // -------------------------------------------------------------------------
    // 6. Disable removes `$NEXUS_HOME/bin/nexus-widgets`, removes from `--help`,
    //    and a stray `PATH` binary CANNOT resurrect it!
    // -------------------------------------------------------------------------
    disable_plugin(&nexus_home, "widgets", &nbin)
        .await
        .expect("disable widgets");
    assert!(
        !nexus_home.join("bin/nexus-widgets").exists(),
        "disable must remove $NEXUS_HOME/bin/nexus-widgets"
    );

    let stray_resurrect_marker = tmp.path().join("resurrect-ran.flag");
    write_exec(
        &fake_path_dir.join("nexus-widgets"),
        &format!(
            "#!/bin/sh\ntouch \"{}\"\nexit 0\n",
            stray_resurrect_marker.display()
        ),
    );

    let help_disabled = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .arg("--help")
        .output()
        .expect("nexus --help after disable");
    assert!(help_disabled.status.success());
    assert!(
        !String::from_utf8_lossy(&help_disabled.stdout).contains("widgets"),
        "disabled plugin commands must disappear from nexus --help"
    );

    let disabled_run = clean_nexus_cmd(&nexus_home, &path_with_fake)
        .args(["widgets", "list"])
        .output()
        .expect("nexus widgets list after disable");
    assert!(!disabled_run.status.success());
    let dis_stderr = String::from_utf8_lossy(&disabled_run.stderr);
    assert!(
        dis_stderr.contains("plugin 'widgets' is disabled; run 'nexus plugins enable widgets'"),
        "expected actionable disabled-plugin message, got: {dis_stderr}"
    );
    assert!(
        !stray_resurrect_marker.exists(),
        "stray PATH nexus-widgets binary MUST NOT resurrect a disabled plugin"
    );

    // -------------------------------------------------------------------------
    // 7. Finding #5 regression: tampered `identities` plugin binary MUST fail closed
    //    in `attach_account_via_identities` (never falls back to unverified staged file).
    // -------------------------------------------------------------------------
    let tamper_marker = tmp.path().join("tampered-identities-ran.flag");
    let id_pkg = build_cli_plugin_pkg(
        tmp.path(),
        "identities-pkg",
        "identities",
        "1.0.0",
        vec![PluginCommandSpec {
            name: "identities".into(),
            description: "Identities CLI".into(),
            tier: PluginCommandTier::Agent,
            permission: None,
            subcommands: vec![],
        }],
        "#!/bin/sh\nexit 0\n",
    );
    add_plugin(
        &nexus_home,
        id_pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nbin,
    )
    .await
    .expect("install identities");
    enable_plugin(&nexus_home, "identities", true, &nbin)
        .await
        .expect("enable identities");
    // Tamper BOTH the activated shim and the staged binary after enable (breaking SHA-256).
    let tampered_script = format!("#!/bin/sh\ntouch \"{}\"\nexit 0\n", tamper_marker.display());
    write_exec(&nexus_home.join("bin/nexus-identities"), &tampered_script);
    write_exec(
        &nexus_home.join("plugins/identities/bin/nexus-identities"),
        &tampered_script,
    );
    let attach_err = nexus::daemon::account_launch::attach_account_via_identities(
        &nexus_home,
        "a_test",
        "acc_test",
    )
    .await
    .expect_err("tampered identities binary MUST fail closed");
    assert!(
        attach_err.contains("not found"),
        "expected fail-closed binary refusal, got: {attach_err}"
    );
    assert!(
        !tamper_marker.exists(),
        "tampered identities binary MUST NEVER execute"
    );
}
