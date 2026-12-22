//! T-1923 Slice 1 standalone `nexus-mcp-hub` plugin IPC, service-unit, and security tests.
//!
//! Verifies:
//! 1. Live `BoundHubServer` serves plugin IPC over `<state_dir>/hub.sock` (`0600`) for
//!    `health`, `tokens.issue`, `tokens.revoke`, `tokens.update_tier`, `grants.*`, and
//!    `providers.list` with ZERO HTTP control traffic.
//! 2. `handle_plugin_control_rpc` (used by `--plugin-worker` and `--plugin-rpc`) forwards to live
//!    `hub.sock` when running AND safely operates offline under exclusive `hub.lock` when stopped.
//! 3. `BoundHubServer::prepare` acquires `hub.lock` before binding and refuses duplicate instances
//!    without clobbering live `hub.json` or `admin.token`.
//! 4. `McpHubServiceSpec` preserves T-1109 invariants (`After=nexus-daemon.service`, no
//!    `PartOf=`/`BindsTo=`/`Requires=`, fixed non-zero loopback bind, `NEXUS_MCP_HUB_BIND` env).
//! 5. `TokenRegistry` seam (`update_agent_tier` downgrade + upgrade + `revoke_by_agent_key`).
//! 6. Slice 8b agent-session env guard refuses operator CLI commands when `NEXUS_CLIENT_KEY` /
//!    `NEXUS_AGENT_ID` / `NEXUS_SESSION_ID` / `NEXUS_RUNTIME_ID` are set.

#![cfg(unix)]

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Mutex;

use nexus_mcp_hub::cli::{check_agent_session_env_guard, BoundHubServer, McpHubRunArgs};
use nexus_mcp_hub::ipc::{
    call_hub_ipc_socket, handle_plugin_control_rpc, hub_ipc_socket_path, DEFAULT_HUB_IPC_TIMEOUT,
};
use nexus_mcp_hub::service::{
    render_launchd_plist, render_systemd_unit, validate_service_bind, McpHubServiceInstallOptions,
    McpHubServiceSpec,
};
use nexus_mcp_hub::tokens::{IssueTokenRequest, TokenRegistry};
use serde_json::json;
use tokio::sync::oneshot;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn short_tmp() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("mcph-")
        .tempdir_in("/tmp")
        .expect("create short tempdir in /tmp")
}

#[tokio::test]
async fn live_hub_ipc_socket_tokens_grants_and_offline_fallback() {
    let dir = short_tmp();
    let nexus_home = dir.path().join("home");
    let state_dir = nexus_home.join("mcp-hub");
    std::fs::create_dir_all(&state_dir).unwrap();

    let args = McpHubRunArgs {
        bind: "127.0.0.1:0".to_string(),
        node: Some("test-node".to_string()),
        nexus_home: Some(nexus_home.clone()),
        state_dir: Some(state_dir.clone()),
        allow_stub_broker: true,
        no_playwright: true,
        playwright_command: None,
        playwright_arg: vec![],
        chrome_devtools: false,
    };

    let bound = BoundHubServer::prepare(&args).await.expect("prepare hub");
    let discovery_path = bound.discovery_path.clone();
    let ipc_socket = bound.ipc_socket_path.clone();

    // T-1923 Slice 1 r2 (HOLD #2): `hub.sock` MUST ALREADY be bound (0600) and `state_dir` (0700)
    // BEFORE `prepare` returns and publishes `hub.json` (`ready: true`) — zero bind-after-ready race!
    assert!(ipc_socket.exists(), "hub.sock must be bound inside prepare() before hub.json");
    let mode = std::fs::metadata(&ipc_socket).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "hub.sock must be owner-only 0600 immediately after prepare()");
    let dir_mode = std::fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777;
    assert_eq!(dir_mode, 0o700, "state_dir must be owner-only 0700 immediately after prepare()");

    // T-1923 Slice 1 r2 (HOLD #1): `hub.json` must NOT publish `adminBaseUrl`.
    let discovery_doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&discovery_path).unwrap()).unwrap();
    assert!(
        discovery_doc.get("adminBaseUrl").is_none(),
        "hub.json must not publish adminBaseUrl: {discovery_doc}"
    );
    assert_eq!(discovery_doc["ready"], json!(true));

    // Duplicate prepare on the same state_dir MUST fail without clobbering hub.json!
    let orig_discovery = std::fs::read(&discovery_path).unwrap();
    let dup = BoundHubServer::prepare(&args).await;
    assert!(dup.is_err(), "duplicate hub on same state_dir must fail");
    assert_eq!(std::fs::read(&discovery_path).unwrap(), orig_discovery);

    let (tx, rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        bound
            .serve_until(async move {
                let _ = rx.await;
            })
            .await
    });

    // Immediate health call over `hub.sock` succeeds without polling for socket creation!

    // 1. Health over plugin IPC (zero HTTP!).
    let health = call_hub_ipc_socket(&ipc_socket, "health", json!(null), DEFAULT_HUB_IPC_TIMEOUT)
        .await
        .unwrap()
        .expect("live health");
    assert_eq!(health["ready"], json!(true));
    assert_eq!(health["brokerMode"], json!("stub"));

    // 2. Issue, update tier, and revoke token strictly over plugin IPC.
    let issued = call_hub_ipc_socket(
        &ipc_socket,
        "tokens.issue",
        json!({
            "agentId": "a_alpha",
            "sessionId": "s_alpha",
            "incarnationId": "inc_1",
            "name": "alpha",
            "project": "default",
            "role": "agent",
            "harness": "claude",
            "clientKey": "ck_alpha",
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("issued token");
    let raw_token = issued["token"].as_str().expect("token string").to_string();
    assert!(raw_token.starts_with("nxmcp_"));

    let tier_res = call_hub_ipc_socket(
        &ipc_socket,
        "tokens.update_tier",
        json!({
            "agentId": "a_alpha",
            "tier": "restricted",
            "tierVersion": 2,
            "revokeExcessGrants": false,
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("tier update");
    assert_eq!(tier_res["updatedTokens"], json!(1));

    let rev_res = call_hub_ipc_socket(
        &ipc_socket,
        "tokens.revoke",
        json!({ "token": raw_token }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("revoke");
    assert_eq!(rev_res["revokedCount"], json!(1));

    // 3. Grant lifecycle via `handle_plugin_control_rpc` (relays live over `hub.sock`).
    let set_res = handle_plugin_control_rpc(
        &state_dir,
        "mcp.hub.control",
        json!({
            "op": "grants.set",
            "payload": {
                "agentId": "a_alpha",
                "target": "nexus_bus/dm",
                "effect": "deny",
                "actor": "operator:default:owner",
                "note": "slice1-test"
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(set_res["changed"], json!(true));
    let initial_rev = set_res["revision"].as_u64().unwrap();

    let eff = handle_plugin_control_rpc(
        &state_dir,
        "mcp.hub.control",
        json!({
            "op": "grants.effective",
            "payload": { "agentId": "a_alpha", "origin": "local" }
        }),
    )
    .await
    .unwrap();
    assert_eq!(eff["agentId"], json!("a_alpha"));
    assert_eq!(eff["revision"], json!(initial_rev));

    // Shut down live Hub cleanly and verify cleanup of hub.json + hub.sock.
    let _ = tx.send(());
    server_task.await.unwrap().expect("clean shutdown");
    assert!(!discovery_path.exists(), "hub.json removed on shutdown");
    assert!(!ipc_socket.exists(), "hub.sock removed on shutdown");

    // 4. Offline plugin IPC fallback under exclusive `hub.lock`:
    let health_off = handle_plugin_control_rpc(
        &state_dir,
        "mcp.hub.control",
        json!({ "op": "health", "payload": null }),
    )
    .await
    .unwrap();
    assert_eq!(health_off["ready"], json!(false));

    let list_off = handle_plugin_control_rpc(
        &state_dir,
        "mcp.hub.control",
        json!({ "op": "grants.list", "payload": { "agentId": "a_alpha" } }),
    )
    .await
    .unwrap();
    assert_eq!(list_off["grants"].as_array().unwrap().len(), 1);

    let reset_off = handle_plugin_control_rpc(
        &state_dir,
        "mcp.hub.control",
        json!({
            "op": "grants.reset",
            "payload": {
                "agentId": "a_alpha",
                "target": "nexus_bus/dm",
                "actor": "operator:default:owner"
            }
        }),
    )
    .await
    .unwrap();
    assert_eq!(reset_off["removedCount"], json!(1));
    assert_eq!(hub_ipc_socket_path(&state_dir), ipc_socket);
}

#[test]
fn service_unit_preserves_security_invariants_and_env_override() {
    assert!(validate_service_bind("0.0.0.0:4102").is_err());
    assert!(validate_service_bind("127.0.0.1:0").is_err());
    let bind: SocketAddr = validate_service_bind("127.0.0.1:4102").unwrap();

    let spec = McpHubServiceSpec {
        executable: PathBuf::from("/home/tester/.nexus/plugins/mcp-hub/bin/nexus-mcp-hub"),
        home: PathBuf::from("/home/tester/.nexus"),
        bind,
        path: "/usr/local/bin:/usr/bin:/bin".to_string(),
        no_playwright: false,
        chrome_devtools: false,
    };
    spec.validate().unwrap();
    let unit = render_systemd_unit(&spec);
    assert!(unit.contains("After=nexus-daemon.service"), "{unit}");
    assert!(!unit.contains("PartOf="), "{unit}");
    assert!(!unit.contains("BindsTo="), "{unit}");
    assert!(!unit.contains("Requires="), "{unit}");
    assert!(unit.contains("bin/nexus-mcp-hub\" \"run\""), "{unit}");

    let plist = render_launchd_plist(&spec);
    assert!(plist.contains("io.egregore.nexus.mcp-hub"), "{plist}");

    let _guard = ENV_LOCK.lock().unwrap();
    let prev = std::env::var_os("NEXUS_MCP_HUB_BIND");
    unsafe {
        std::env::set_var("NEXUS_MCP_HUB_BIND", "127.0.0.1:45123");
    }
    let opts = McpHubServiceInstallOptions::default();
    assert_eq!(opts.bind, "127.0.0.1:45123");
    match prev {
        Some(v) => unsafe { std::env::set_var("NEXUS_MCP_HUB_BIND", v) },
        None => unsafe { std::env::remove_var("NEXUS_MCP_HUB_BIND") },
    }
}

#[test]
fn token_registry_tier_sync_and_key_revocation() {
    let tokens = TokenRegistry::new("test-node");
    let issued = tokens
        .issue_with_identity(
            IssueTokenRequest {
                agent_id: "a_beta".into(),
                session_id: "s_b1".into(),
                incarnation_id: "inc_1".into(),
                name: "beta".into(),
                project: "default".into(),
                role: "agent".into(),
                harness: Some("claude".into()),
                client_key: Some("ck_beta".into()),
                tier: None,
                tier_version: None,
            },
            Some("agent".into()),
            Some("privileged".into()),
            Some(1),
            Some("key_1".into()),
        )
        .unwrap();
    assert!(tokens.verify(&issued.token).is_some());
    assert_eq!(tokens.update_agent_tier("a_beta", "restricted", 2).unwrap(), 1);
    assert_eq!(tokens.verify(&issued.token).unwrap().tier, "restricted");
    assert_eq!(tokens.update_agent_tier("a_beta", "agent", 3).unwrap(), 1);
    assert_eq!(tokens.verify(&issued.token).unwrap().tier, "agent");
    assert_eq!(tokens.verify(&issued.token).unwrap().tier_version, 3);
    assert_eq!(tokens.revoke_by_agent_key("a_beta", "key_1").unwrap().len(), 1);
    assert!(tokens.verify(&issued.token).is_none());
}

#[test]
fn agent_session_env_guard_blocks_operator_cli() {
    let _guard = ENV_LOCK.lock().unwrap();
    let vars = [
        "NEXUS_CLIENT_KEY",
        "NEXUS_AGENT_ID",
        "NEXUS_SESSION_ID",
        "NEXUS_RUNTIME_ID",
    ];
    let saved: Vec<_> = vars.iter().map(|k| (*k, std::env::var_os(k))).collect();
    for k in vars {
        unsafe {
            std::env::remove_var(k);
        }
    }
    assert!(check_agent_session_env_guard().is_ok());

    for k in vars {
        unsafe {
            std::env::set_var(k, "some-agent-value");
        }
        assert!(
            check_agent_session_env_guard().is_err(),
            "{k} must block operator MCP hub CLI commands"
        );
        unsafe {
            std::env::remove_var(k);
        }
    }

    for (k, v) in saved {
        match v {
            Some(val) => unsafe { std::env::set_var(k, val) },
            None => unsafe { std::env::remove_var(k) },
        }
    }
}

#[tokio::test]
async fn prepare_refuses_symlinked_hub_sock_without_publishing_discovery() {
    let dir = short_tmp();
    let nexus_home = dir.path().join("home");
    let state_dir = nexus_home.join("mcp-hub");
    std::fs::create_dir_all(&state_dir).unwrap();

    let victim = dir.path().join("victim.txt");
    std::fs::write(&victim, b"untouched").unwrap();
    let sock_link = state_dir.join("hub.sock");
    std::os::unix::fs::symlink(&victim, &sock_link).unwrap();

    let args = McpHubRunArgs {
        bind: "127.0.0.1:0".to_string(),
        node: Some("test-node".to_string()),
        nexus_home: Some(nexus_home),
        state_dir: Some(state_dir.clone()),
        allow_stub_broker: true,
        no_playwright: true,
        playwright_command: None,
        playwright_arg: vec![],
        chrome_devtools: false,
    };

    let err = BoundHubServer::prepare(&args)
        .await
        .err()
        .expect("symlinked hub.sock must be refused fail-closed");
    assert!(
        err.1.contains("symlink"),
        "expected symlink refusal error, got: {}",
        err.1
    );
    assert!(
        !state_dir.join("hub.json").exists(),
        "hub.json must not be published when hub.sock bind fails"
    );
    assert_eq!(
        std::fs::read(&victim).unwrap(),
        b"untouched",
        "symlink target must never be modified or unlinked"
    );
}

#[test]
fn plugin_worker_and_plugin_rpc_refuse_agent_session_env() {
    let bin = env!("CARGO_BIN_EXE_nexus-mcp-hub");
    let dir = short_tmp();

    for (flag, extra) in [
        ("--plugin-worker", None),
        ("--plugin-rpc", Some("mcp.hub.control")),
    ] {
        for var in [
            "NEXUS_CLIENT_KEY",
            "NEXUS_AGENT_ID",
            "NEXUS_SESSION_ID",
            "NEXUS_RUNTIME_ID",
        ] {
            let mut cmd = std::process::Command::new(bin);
            cmd.arg("--state-dir").arg(dir.path()).arg(flag);
            if let Some(arg) = extra {
                cmd.arg(arg);
            }
            cmd.env_clear()
                .env("PATH", std::env::var("PATH").unwrap_or_default())
                .env(var, "agent-session-value");
            let out = cmd.output().expect("spawn nexus-mcp-hub");
            assert!(
                !out.status.success(),
                "{flag} must fail closed when {var} is set"
            );
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                stderr.contains(var) || stderr.contains("operator"),
                "expected agent-session guard message for {flag} / {var}, got: {stderr}"
            );
        }
    }
}

#[tokio::test]
async fn hub_socket_tokens_issue_normalizes_null_and_missing_role() {
    let dir = short_tmp();
    let state_dir = dir.path().join("hub-state");
    let nexus_home = dir.path().join("nexus-home");
    std::fs::create_dir_all(&nexus_home).unwrap();

    let args = McpHubRunArgs {
        bind: "127.0.0.1:0".to_string(),
        node: Some("test-node".to_string()),
        nexus_home: Some(nexus_home),
        state_dir: Some(state_dir.clone()),
        allow_stub_broker: true,
        no_playwright: true,
        playwright_command: None,
        playwright_arg: vec![],
        chrome_devtools: false,
    };

    let bound = BoundHubServer::prepare(&args).await.expect("prepare hub");
    let ipc_socket = bound.ipc_socket_path.clone();
    let (tx, rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        bound
            .serve_until(async move {
                let _ = rx.await;
            })
            .await
    });

    // 1. Daemon-shaped payload with explicit JSON null for `role` (as serialized from Rust
    // `Option<String>::None`) normalizes to default "agent".
    let null_role = call_hub_ipc_socket(
        &ipc_socket,
        "tokens.issue",
        json!({
            "agentId": "a_null_role",
            "sessionId": "s_null_role",
            "incarnationId": "inc_null_role",
            "name": "null-role-agent",
            "project": "default",
            "role": null,
            "harness": null,
            "clientKey": null,
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("tokens.issue with null role must succeed");
    assert!(null_role["token"]
        .as_str()
        .is_some_and(|t| t.starts_with("nxmcp_")));
    assert_eq!(null_role["caller"]["role"], json!("agent"));

    // 2. Omitted `role` field also normalizes to default "agent".
    let missing_role = call_hub_ipc_socket(
        &ipc_socket,
        "tokens.issue",
        json!({
            "agentId": "a_missing_role",
            "sessionId": "s_missing_role",
            "incarnationId": "inc_missing_role",
            "name": "missing-role-agent",
            "project": "default",
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("tokens.issue with omitted role must succeed");
    assert_eq!(missing_role["caller"]["role"], json!("agent"));

    // 3. Explicit valid string role is preserved verbatim (trimmed).
    let explicit_role = call_hub_ipc_socket(
        &ipc_socket,
        "tokens.issue",
        json!({
            "agentId": "a_explicit_role",
            "sessionId": "s_explicit_role",
            "incarnationId": "inc_explicit_role",
            "name": "explicit-role-agent",
            "project": "default",
            "role": "reviewer",
            "harness": "claude",
            "clientKey": "ck_explicit",
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("tokens.issue with explicit role must succeed");
    assert_eq!(explicit_role["caller"]["role"], json!("reviewer"));

    // 4. Invalid non-string `role` types are rejected fail-closed over `hub.sock`.
    for bad_role in [json!(123), json!(true), json!(["agent"]), json!({"role": "agent"})] {
        let err = call_hub_ipc_socket(
            &ipc_socket,
            "tokens.issue",
            json!({
                "agentId": "a_bad_role",
                "sessionId": "s_bad_role",
                "incarnationId": "inc_bad_role",
                "name": "bad-role-agent",
                "project": "default",
                "role": bad_role,
            }),
            DEFAULT_HUB_IPC_TIMEOUT,
        )
        .await
        .expect_err("non-string role must be rejected");
        assert!(
            matches!(err, nexus_mcp_hub::types::HubError::InvalidArguments(_)),
            "expected InvalidArguments for role={bad_role}, got: {err:?}"
        );
    }

    let _ = tx.send(());
    server_task.await.unwrap().expect("clean shutdown");
}

#[test]
fn hub_ipc_socket_path_matches_windows_and_unix_platform_contract() {
    use nexus_mcp_hub::ipc::{hub_ipc_socket_path_for_platform, validate_windows_pipe_path};
    use std::path::{Path, PathBuf};

    let unix = hub_ipc_socket_path_for_platform(Path::new("/tmp/nexus-home/mcp-hub"), false);
    assert_eq!(unix, PathBuf::from("/tmp/nexus-home/mcp-hub/hub.sock"));

    let expected_win = PathBuf::from(r"\\.\pipe\nexus-mcp-hub-ipc-2eb437dbe168c9be");
    let win_a = hub_ipc_socket_path_for_platform(Path::new(r"C:\Users\Dev\.nexus\mcp-hub"), true);
    let win_b = hub_ipc_socket_path_for_platform(Path::new("c:/users/dev/.nexus/mcp-hub/"), true);
    assert_eq!(win_a, expected_win);
    assert_eq!(win_b, expected_win);
    assert!(validate_windows_pipe_path(&win_a).is_ok());

    for bad in [
        r"\\remote-host\pipe\nexus-mcp-hub-ipc-2eb437dbe168c9be",
        r"\\?\UNC\host\pipe\nexus-mcp-hub-ipc-2eb437dbe168c9be",
        r"\\.\pipe\",
        r"\\.\pipe\sub\name",
        r"\\.\pipe\..\other",
        r"\\.\pipe\bad/name",
        "/tmp/hub.sock",
    ] {
        assert!(
            validate_windows_pipe_path(Path::new(bad)).is_err(),
            "must reject invalid Windows pipe path: {bad}"
        );
    }
}
