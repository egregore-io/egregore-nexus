//! T-1923 Slice 1 tests for `nexus::daemon::mcp_hub_client` over plugin IPC (`hub.sock`).
//!
//! Exercise discovery through an enabled plugin and real local IPC on Unix and Windows.

#![cfg(any(unix, windows))]

use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::{Arc, Mutex};

#[cfg(unix)]
use nexus::daemon::mcp_hub_client::{
    is_live_hub_reachable_for_cutover, revoke_tokens_best_effort, HubTokenRevokeParams,
    IssuedHubTokenGuard,
};
use nexus::daemon::mcp_hub_client::{issue_launch_token_with_policy, HubTokenIssueParams};
use nexus_common::write_private_file_atomic;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
#[cfg(unix)]
use tokio::net::UnixListener;

#[cfg(unix)]
fn short_tmp() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("nhc-")
        .tempdir_in("/tmp")
        .expect("short tempdir")
}

fn register_fake_mcp_hub_plugin(nexus_home: &Path, state_dir_name: &str) -> PathBuf {
    let install_dir = nexus_home.join("plugins").join("hub-test");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let bin_path = bin_dir.join("nexus-mcp-hub");
    std::fs::write(&bin_path, b"#!/bin/sh\nexit 0\n").unwrap();
    let state_dir = nexus_home.join(state_dir_name);
    std::fs::create_dir_all(&state_dir).unwrap();

    let registry = json!({
        "schemaVersion": 1,
        "plugins": {
            "hub-test": {
                "id": "hub-test",
                "state": "enabled",
                "installDir": install_dir.display().to_string(),
                "stateDir": state_dir_name,
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "hub-test",
                    "package": "@egregore/nexus-mcp-hub",
                    "version": "0.3.0",
                    "binary": "bin/nexus-mcp-hub",
                    "stateDir": state_dir_name,
                    "capabilities": ["mcp.hub"],
                    "files": {}
                }
            }
        }
    });
    let reg_path = nexus_home.join("plugins").join("registry.json");
    write_private_file_atomic(&reg_path, &serde_json::to_string_pretty(&registry).unwrap()).unwrap();
    state_dir
}

#[cfg(unix)]
async fn spawn_fake_hub_ipc_socket<F>(socket_path: PathBuf, handler: F) -> tokio::task::JoinHandle<()>
where
    F: Fn(&str, Value) -> Result<Value, (&'static str, String)> + Send + Sync + 'static,
{
    let _ = std::fs::remove_file(&socket_path);
    let listener = UnixListener::bind(&socket_path).expect("bind fake hub.sock");
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let req: Value = match serde_json::from_str(&line) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    let id = req["id"].as_str().unwrap_or("").to_string();
                    let method = req["method"].as_str().unwrap_or("");
                    let params = req["params"].clone();
                    let resp = match h(method, params) {
                        Ok(res) => json!({ "id": id, "ok": true, "result": res }),
                        Err((code, msg)) => json!({
                            "id": id,
                            "ok": false,
                            "error": { "code": code, "message": msg }
                        }),
                    };
                    let mut out = serde_json::to_vec(&resp).unwrap();
                    out.push(b'\n');
                    let _ = w.write_all(&out).await;
                    let _ = w.flush().await;
                }
            });
        }
    })
}

fn sample_issue_params() -> HubTokenIssueParams {
    HubTokenIssueParams {
        agent_id: "a_vector".into(),
        session_id: "s_vector".into(),
        incarnation_id: "inc_1".into(),
        name: "vector".into(),
        project: "default".into(),
        role: Some("agent".into()),
        harness: Some("claude".into()),
        client_key: Some("ck_secret_123".into()),
        tier: Some("agent".into()),
        tier_version: Some(0),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn issue_health_and_revoke_strictly_over_plugin_ipc_socket() {
    let dir = short_tmp();
    let state_dir = register_fake_mcp_hub_plugin(dir.path(), "custom-hub-state");
    let sock_path = state_dir.join("hub.sock");
    let revoked_tokens: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let rev_clone = Arc::clone(&revoked_tokens);

    let srv = spawn_fake_hub_ipc_socket(sock_path.clone(), move |method, params| match method {
        "health" => Ok(json!({ "ready": true, "brokerMode": "live" })),
        "tokens.issue" => Ok(json!({
            "token": "nxmcp_live_tok_1",
            "mcpUrl": "http://127.0.0.1:4102/mcp",
            "brokerMode": "live",
            "suppressedServers": ["playwright"]
        })),
        "tokens.revoke" => {
            if let Some(t) = params.get("token").and_then(Value::as_str) {
                rev_clone.lock().unwrap().push(t.to_string());
            }
            Ok(json!({ "revokedCount": 1 }))
        }
        other => Err(("invalid_arguments", format!("unexpected {other}"))),
    })
    .await;

    let discovery = json!({
        "pid": std::process::id(),
        "mcpUrl": "http://127.0.0.1:4102/mcp",
        "ipcSocket": sock_path.display().to_string(),
        "brokerMode": "live",
        "suppressedServers": ["playwright"],
        "ready": true
    });
    write_private_file_atomic(
        &state_dir.join("hub.json"),
        &serde_json::to_string_pretty(&discovery).unwrap(),
    )
    .unwrap();

    assert!(is_live_hub_reachable_for_cutover(dir.path()).await);

    let cfg = issue_launch_token_with_policy(dir.path(), &sample_issue_params(), true, false)
        .await
        .expect("live token issue")
        .expect("Some launch config");
    assert_eq!(cfg.token, "nxmcp_live_tok_1");
    assert_eq!(cfg.hub_url, "http://127.0.0.1:4102/mcp");
    assert_eq!(cfg.suppressed_servers, vec!["playwright"]);

    // Drop guard revokes automatically via plugin IPC.
    {
        let guard = IssuedHubTokenGuard::arm(dir.path(), Some(&cfg));
        assert!(guard.is_armed());
    }
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(revoked_tokens.lock().unwrap().as_slice(), &["nxmcp_live_tok_1"]);

    let count = revoke_tokens_best_effort(
        dir.path(),
        &HubTokenRevokeParams {
            token: Some("nxmcp_other".into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(count, 1);

    srv.abort();
}

#[cfg(unix)]
use std::time::Duration;

#[cfg(unix)]
#[tokio::test]
async fn refuses_non_loopback_malformed_discovery_and_broker_mode_mismatch() {
    // 1. Malformed hub.json fails closed even when required == false.
    let dir_bad = short_tmp();
    let sd_bad = register_fake_mcp_hub_plugin(dir_bad.path(), "mcp-hub");
    write_private_file_atomic(&sd_bad.join("hub.json"), "{not json").unwrap();
    let err = issue_launch_token_with_policy(dir_bad.path(), &sample_issue_params(), false, false)
        .await
        .expect_err("malformed hub.json must fail closed");
    assert!(err.to_string().contains("malformed"));

    // 2. Non-loopback mcpUrl fails closed even when required == false.
    let dir_remote = short_tmp();
    let sd_remote = register_fake_mcp_hub_plugin(dir_remote.path(), "mcp-hub");
    write_private_file_atomic(
        &sd_remote.join("hub.json"),
        &json!({
            "mcpUrl": "http://192.0.2.5:4102/mcp",
            "brokerMode": "live",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    let err2 =
        issue_launch_token_with_policy(dir_remote.path(), &sample_issue_params(), false, false)
            .await
            .expect_err("non-loopback mcpUrl must fail closed");
    assert!(err2.to_string().contains("non-loopback"));

    // 3. ipcSocket outside plugin stateDir fails closed!
    let dir_escape = short_tmp();
    let sd_escape = register_fake_mcp_hub_plugin(dir_escape.path(), "mcp-hub");
    write_private_file_atomic(
        &sd_escape.join("hub.json"),
        &json!({
            "mcpUrl": "http://127.0.0.1:4102/mcp",
            "ipcSocket": "/tmp/evil-outside.sock",
            "brokerMode": "live",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    let err3 =
        issue_launch_token_with_policy(dir_escape.path(), &sample_issue_params(), false, false)
            .await
            .expect_err("ipcSocket outside state_dir must fail closed");
    assert!(err3.to_string().contains("outside plugin state_dir"));

    // 4. brokerMode mismatch (hub.json says live, tokens.issue says stub) fails closed!
    let dir_mismatch = short_tmp();
    let sd_mismatch = register_fake_mcp_hub_plugin(dir_mismatch.path(), "mcp-hub");
    let sock = sd_mismatch.join("hub.sock");
    let srv = spawn_fake_hub_ipc_socket(sock.clone(), |method, _| match method {
        "tokens.issue" => Ok(json!({
            "token": "nxmcp_stub_tok",
            "mcpUrl": "http://127.0.0.1:4102/mcp",
            "brokerMode": "stub",
        })),
        _ => Ok(json!({})),
    })
    .await;
    write_private_file_atomic(
        &sd_mismatch.join("hub.json"),
        &json!({
            "mcpUrl": "http://127.0.0.1:4102/mcp",
            "ipcSocket": sock.display().to_string(),
            "brokerMode": "live",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    let err4 =
        issue_launch_token_with_policy(dir_mismatch.path(), &sample_issue_params(), false, true)
            .await
            .expect_err("brokerMode mismatch must fail closed");
    assert!(err4.to_string().contains("mismatch"));
    srv.abort();
}

#[cfg(windows)]
#[tokio::test]
async fn only_registered_local_pipe_can_issue_a_launch_token() {
    use nexus::cli::plugin_registry::find_enabled_mcp_hub_plugin;
    use tokio::net::windows::named_pipe::ServerOptions;

    let home = tempfile::tempdir().unwrap();
    let state = register_fake_mcp_hub_plugin(home.path(), "mcp-hub");
    let expected = find_enabled_mcp_hub_plugin(home.path())
        .unwrap()
        .ipc_socket_path;
    let publish = |pipe: &str| {
        write_private_file_atomic(
            &state.join("hub.json"),
            &json!({
                "mcpUrl": "http://127.0.0.1:4102/mcp", "ipcSocket": pipe,
                "brokerMode": "live", "ready": true
            })
            .to_string(),
        )
        .unwrap();
    };
    let name = expected.to_str().unwrap();
    for wrong in [
        format!("{name}0"),
        name.replace(r"\\.\pipe", r"\\remote\pipe"),
        format!("{name} "),
        state.join("hub.sock").display().to_string(),
    ] {
        publish(&wrong);
        let err = issue_launch_token_with_policy(home.path(), &sample_issue_params(), true, false)
            .await
            .expect_err("must reject before connecting");
        assert!(err.to_string().contains("refusing MCP hub ipcSocket"));
    }

    publish(name);
    let server = ServerOptions::new()
        .first_pipe_instance(true)
        .reject_remote_clients(true)
        .create(&expected)
        .unwrap();
    let task = tokio::spawn(async move {
        server.connect().await.unwrap();
        let mut stream = BufReader::new(server);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let req: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(req["method"], "tokens.issue");
        let reply = json!({"id":req["id"], "ok":true, "result":{
            "brokerMode":"live", "token":"nxmcp_live_tok_1"
        }});
        stream
            .get_mut()
            .write_all(format!("{reply}\n").as_bytes())
            .await
            .unwrap();
        stream
    });
    let cfg = issue_launch_token_with_policy(home.path(), &sample_issue_params(), true, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cfg.token, "nxmcp_live_tok_1");
    drop(task.await.unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn sync_agent_auth_required_and_archive_revoke_fail_while_offline_then_reconcile_on_recovery() {
    use nexus::daemon::mcp_hub_client::{
        revoke_agent_tokens_required, sync_agent_auth_required,
    };

    let dir = short_tmp();
    let state_dir = register_fake_mcp_hub_plugin(dir.path(), "retry-hub-state");
    let sock_path = state_dir.join("hub.sock");
    let discovery = json!({
        "pid": std::process::id(),
        "mcpUrl": "http://127.0.0.1:4102/mcp",
        "ipcSocket": sock_path.display().to_string(),
        "brokerMode": "live",
        "ready": true
    });
    write_private_file_atomic(
        &state_dir.join("hub.json"),
        &serde_json::to_string_pretty(&discovery).unwrap(),
    )
    .unwrap();

    let revoked = vec!["key_old_1".to_string(), "key_old_2".to_string()];

    // 0. Disabled / no enabled mcp.hub plugin returns Ok(false) / Ok(()) without confirming reset.
    let no_hub_dir = short_tmp();
    assert_eq!(
        sync_agent_auth_required(no_hub_dir.path(), "agt_r", "agent", 2, &revoked, true)
            .await
            .expect("no enabled mcp.hub plugin returns Ok(false), never confirmed"),
        false
    );
    assert_eq!(
        sync_agent_auth_required(no_hub_dir.path(), "agt_r", "agent", 2, &revoked, false)
            .await
            .expect("no enabled mcp.hub plugin key-only sync returns Ok(false)"),
        false
    );
    revoke_agent_tokens_required(no_hub_dir.path(), "agt_r")
        .await
        .expect("no enabled mcp.hub plugin archive revoke returns Ok(())");

    // Enabled mcp.hub plugin with missing hub.json fails closed for downgrade, key-only rotation,
    // AND archive revoke (including retries), then reconciles cleanly on recovery.
    let absent_dir = short_tmp();
    let absent_state = register_fake_mcp_hub_plugin(absent_dir.path(), "absent-hub-state");
    for _attempt in 0..2 {
        assert!(
            sync_agent_auth_required(absent_dir.path(), "agt_r", "agent", 2, &revoked, true)
                .await
                .is_err(),
            "missing hub.json with enabled mcp.hub plugin must fail closed for pending reset"
        );
        assert!(
            sync_agent_auth_required(absent_dir.path(), "agt_r", "agent", 2, &revoked, false)
                .await
                .is_err(),
            "missing hub.json with enabled mcp.hub plugin must fail closed for key-only rotation"
        );
        assert!(
            revoke_agent_tokens_required(absent_dir.path(), "agt_r")
                .await
                .is_err(),
            "missing hub.json with enabled mcp.hub plugin must fail closed for archive revoke"
        );
    }
    let absent_sock = absent_state.join("hub.sock");
    let absent_seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let absent_seen_clone = Arc::clone(&absent_seen);
    let absent_srv = spawn_fake_hub_ipc_socket(absent_sock.clone(), move |method, params| {
        absent_seen_clone
            .lock()
            .unwrap()
            .push((method.to_string(), params));
        Ok(json!({ "ok": true, "grantsReset": true }))
    })
    .await;
    write_private_file_atomic(
        &absent_state.join("hub.json"),
        &serde_json::to_string_pretty(&json!({
            "pid": std::process::id(),
            "mcpUrl": "http://127.0.0.1:4103/mcp",
            "ipcSocket": absent_sock.display().to_string(),
            "brokerMode": "live",
            "ready": true
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        sync_agent_auth_required(absent_dir.path(), "agt_r", "agent", 2, &revoked, false)
            .await
            .expect("absent hub recovered key-only rotation must confirm"),
        true
    );
    assert_eq!(
        sync_agent_auth_required(absent_dir.path(), "agt_r", "agent", 2, &revoked, true)
            .await
            .expect("absent hub recovered with grantsReset=true must confirm"),
        true
    );
    revoke_agent_tokens_required(absent_dir.path(), "agt_r")
        .await
        .expect("absent hub recovered archive revoke must succeed");
    assert!(
        absent_seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, p)| m == "tokens.revoke" && p.get("keyId").is_none())
            .count()
            == 1,
        "recovered archive revoke must reach Hub exactly once"
    );
    absent_srv.abort();

    // 1. Hub socket unavailable: both initial sync and identical retry fail closed.
    assert!(sync_agent_auth_required(dir.path(), "agt_r", "agent", 2, &revoked, true)
        .await
        .is_err());
    assert!(sync_agent_auth_required(dir.path(), "agt_r", "agent", 2, &revoked, true)
        .await
        .is_err());
    assert!(revoke_agent_tokens_required(dir.path(), "agt_r")
        .await
        .is_err());

    // 2. Hub recovers with grantsReset: false -> requested reset still fails closed!
    let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen);
    let fail_reset = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let fail_reset_clone = Arc::clone(&fail_reset);
    let srv = spawn_fake_hub_ipc_socket(sock_path, move |method, params| {
        seen_clone.lock().unwrap().push((method.to_string(), params));
        let reset_ok = !fail_reset_clone.load(std::sync::atomic::Ordering::Relaxed);
        Ok(json!({ "ok": true, "grantsReset": reset_ok }))
    })
    .await;

    assert!(
        sync_agent_auth_required(dir.path(), "agt_r", "agent", 2, &revoked, true)
            .await
            .is_err(),
        "tokens.update_tier returning grantsReset=false must fail closed"
    );

    // 3. Ordinary sync (revokeExcessGrants: false) succeeds even when grantsReset is false.
    assert_eq!(
        sync_agent_auth_required(dir.path(), "agt_r", "agent", 2, &revoked, false)
            .await
            .expect("ordinary sync without reset must succeed"),
        true
    );

    // 4. Retry after reset succeeds: reconciles authoritative tier, reset, and full revoked set.
    fail_reset.store(false, std::sync::atomic::Ordering::Relaxed);
    seen.lock().unwrap().clear();
    assert_eq!(
        sync_agent_auth_required(dir.path(), "agt_r", "agent", 2, &revoked, true)
            .await
            .expect("retry after hub recovery must succeed"),
        true
    );
    revoke_agent_tokens_required(dir.path(), "agt_r")
        .await
        .expect("archive revoke after hub recovery must succeed");

    let recorded = seen.lock().unwrap().clone();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0].0, "tokens.update_tier");
    assert_eq!(recorded[0].1["agentId"], "agt_r");
    assert_eq!(recorded[0].1["tier"], "agent");
    assert_eq!(recorded[0].1["tierVersion"], 2);
    assert_eq!(recorded[0].1["revokeExcessGrants"], true);
    assert_eq!(recorded[1].0, "tokens.revoke");
    assert_eq!(recorded[1].1["keyId"], "key_old_1");
    assert_eq!(recorded[2].0, "tokens.revoke");
    assert_eq!(recorded[2].1["keyId"], "key_old_2");
    assert_eq!(recorded[3].0, "tokens.revoke");
    assert_eq!(recorded[3].1["agentId"], "agt_r");
    assert!(recorded[3].1.get("keyId").is_none());

    srv.abort();
}
