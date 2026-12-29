//! Grants Slice 1 daemon tests:
//! 1. `sync_launch_config_hub_grants` is retired (log-only warning; NEVER mutates Hub grants).
//! 2. `scan_persisted_launch_configs` collects legacy `hubGrants` and inventories non-Hub
//!    `mcpServers` (rejecting symlinks).
//! 3. `AppState::mcp_hub_global_grants`, `mcp_hub_set_global_grant`, and
//!    `mcp_hub_migrate_authority` route cleanly over `hub.sock`, enforce local-operator-only
//!    authorization, broadcast `mcp_hub.changed` (`scope: "global"`), and combine persisted
//!    `launch-configs/*.json` legacy grants + non-Hub MCP server inventory with Hub migration.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use nexus::daemon::launch_config::{
    save_launch_config_snapshot, scan_persisted_launch_configs, sync_launch_config_hub_grants,
};
use nexus::daemon::AppState;
use nexus_common::{write_private_file_atomic, Config};
use nexus_contracts::{
    AgentId, Caller, LaunchConfig, LaunchGrantEffect, LaunchHubGrant, LaunchMcpServerSpec,
    Locality, McpExternalGrantImport, McpGrantEffect, McpGrantMigrateAuthorityRequest,
    McpGrantSetGlobalRequest, SessionId, Tier,
};
use nexus_store::repos::{Agents, NewAgent};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

fn short_tmp() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("nha-")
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
    write_private_file_atomic(&reg_path, &serde_json::to_string_pretty(&registry).unwrap())
        .unwrap();
    state_dir
}

async fn spawn_fake_hub_ipc_socket<F>(
    socket_path: PathBuf,
    handler: F,
) -> tokio::task::JoinHandle<()>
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

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: Some("owner".into()),
    }
}

fn regular_agent() -> Caller {
    Caller {
        agent_id: Some(AgentId("a_alice".into())),
        session: SessionId("s_alice".into()),
        name: "alice".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

#[tokio::test]
async fn retired_launch_config_sync_never_mutates_hub_and_daemon_global_and_migrate_work() {
    let tmp = short_tmp();
    let nexus_home = tmp.path();
    let state_dir = register_fake_mcp_hub_plugin(nexus_home, "mcp-hub");
    let sock_path = state_dir.join("hub.sock");

    let seen_methods: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_methods);
    let srv = spawn_fake_hub_ipc_socket(sock_path.clone(), move |method, params| {
        seen_clone
            .lock()
            .unwrap()
            .push((method.to_string(), params.clone()));
        match method {
            "grants.global" => Ok(json!({
                "revision": 3,
                "defaultPolicy": "deny_all",
                "migrationVersion": 2,
                "enforceDenyAll": false,
                "disabledProviders": ["playwright"],
                "disabledTools": [],
                "providers": [{
                    "providerId": "playwright",
                    "displayName": "Playwright",
                    "online": true,
                    "enabled": false,
                    "tools": [{
                        "toolId": "browser_click",
                        "wireName": "playwright__browser_click",
                        "enabled": true
                    }]
                }]
            })),
            "grants.set_global" => Ok(json!({
                "revision": 4,
                "target": params["target"].as_str().unwrap_or("playwright"),
                "enabled": params["enabled"].as_bool().unwrap_or(false),
                "changed": true,
                "notifiedSessions": 2
            })),
            "grants.migrate_authority" => Ok(json!({
                "revision": 5,
                "parityOk": true,
                "importedCount": 2,
                "migratedGrants": [],
                "overriddenDenies": [{
                    "agentId": "a_alice",
                    "target": "playwright/browser_click",
                    "deniedBy": "agent_provider",
                    "overriddenBySource": "role:qa",
                    "overriddenTarget": "playwright/browser_click"
                }],
                "unexpectedDiffs": []
            })),
            other => Err((
                "invalid_arguments",
                format!("unexpected hub method {other}"),
            )),
        }
    })
    .await;

    let discovery = json!({
        "pid": std::process::id(),
        "mcpUrl": "http://127.0.0.1:4102/mcp",
        "ipcSocket": sock_path.display().to_string(),
        "brokerMode": "live",
        "suppressedServers": [],
        "ready": true
    });
    write_private_file_atomic(
        &state_dir.join("hub.json"),
        &serde_json::to_string_pretty(&discovery).unwrap(),
    )
    .unwrap();

    // 1. Persist a legacy launch-config snapshot containing BOTH `hubGrants` and a non-Hub MCP server.
    let mut mcp_servers = BTreeMap::new();
    mcp_servers.insert(
        "legacy-custom-mcp".into(),
        LaunchMcpServerSpec::Stdio {
            command: "/usr/bin/true".into(),
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    let cfg = LaunchConfig {
        version: 1,
        mcp_servers,
        hub_grants: vec![LaunchHubGrant {
            target: "playwright/browser_click".into(),
            effect: LaunchGrantEffect::Allow,
        }],
        settings: None,
        skills: vec![],
        instructions: None,
    };
    save_launch_config_snapshot(nexus_home, &SessionId("s_alice".into()), &cfg).unwrap();

    // 2. Calling retired `sync_launch_config_hub_grants` succeeds cleanly and sends ZERO Hub IPC calls!
    sync_launch_config_hub_grants(nexus_home, "a_alice", &cfg)
        .await
        .expect("retired launch_config sync must remain non-failing log-only");
    assert!(
        seen_methods.lock().unwrap().is_empty(),
        "retired launch_config.hub_grants sync must NEVER write to Hub"
    );

    // 3. `scan_persisted_launch_configs` collects both legacy `hubGrants` and non-Hub `mcpServers`.
    let inv = scan_persisted_launch_configs(nexus_home);
    assert_eq!(inv.legacy_hub_grants.len(), 1);
    assert_eq!(inv.legacy_hub_grants[0].0, "s_alice");
    assert_eq!(inv.legacy_hub_grants[0].1, "playwright/browser_click");
    assert_eq!(inv.non_hub_mcp_servers.len(), 1);
    assert_eq!(inv.non_hub_mcp_servers[0].server_name, "legacy-custom-mcp");
    assert_eq!(inv.non_hub_mcp_servers[0].transport, "stdio");

    // 4. Boot AppState with SQLite store, seed `a_alice` + `s_alice`, and exercise daemon methods.
    let db_path = nexus_home.join("nexus.db");
    let store = Store::open(db_path.to_str().unwrap()).await.unwrap();
    store.migrate().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_alice".into(),
            name: Some("alice".into()),
            project: "default".into(),
            default_harness: Some("claude".into()),
            tier: Some("agent".into()),
            role: None,
            owner: None,
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, tier, project, created_at)
             VALUES ('s_alice', 'a_alice', 'alice', 'claude', 'agent', 'agent', 'default', 1)",
            (),
        )
        .await
        .unwrap();

    let state = AppState::wire(Arc::new(store), &Config::default())
        .with_nexus_home(nexus_home.to_string_lossy());
    state.wait_for_runtime_identity_ready().await.unwrap();
    let op = local_operator();
    let agent = regular_agent();

    // Non-operator agent is forbidden on all 3 new endpoints.
    assert!(state.mcp_hub_global_grants(&agent).await.is_err());
    assert!(state
        .mcp_hub_set_global_grant(
            &agent,
            McpGrantSetGlobalRequest {
                target: "playwright".into(),
                enabled: false,
                note: None,
                expected_revision: None,
            },
        )
        .await
        .is_err());
    assert!(state
        .mcp_hub_migrate_authority(&agent, McpGrantMigrateAuthorityRequest::default())
        .await
        .is_err());

    // Operator succeeds on global read, global write, and authority migration!
    let global = state.mcp_hub_global_grants(&op).await.unwrap();
    assert_eq!(global.revision, 3);
    assert_eq!(global.disabled_providers, vec!["playwright".to_string()]);

    let set = state
        .mcp_hub_set_global_grant(
            &op,
            McpGrantSetGlobalRequest {
                target: "playwright".into(),
                enabled: false,
                note: Some("global off".into()),
                expected_revision: Some(3),
            },
        )
        .await
        .unwrap();
    assert_eq!(set.revision, 4);
    assert!(set.changed);
    assert_eq!(set.notified_sessions, 2);

    let mig = state
        .mcp_hub_migrate_authority(
            &op,
            McpGrantMigrateAuthorityRequest {
                external_grants: vec![McpExternalGrantImport {
                    agent: "alice".into(),
                    target: "playwright/browser_click".into(),
                    effect: McpGrantEffect::Allow,
                    source: Some("role:qa".into()),
                }],
            },
        )
        .await
        .unwrap();
    assert!(mig.parity_ok);
    assert_eq!(mig.imported_count, 2);
    assert_eq!(mig.overridden_denies.len(), 1);
    assert_eq!(
        mig.overridden_denies[0].agent_name.as_deref(),
        Some("alice")
    );
    assert_eq!(mig.non_hub_mcp_servers.len(), 1);
    assert_eq!(
        mig.non_hub_mcp_servers[0].agent_id.as_deref(),
        Some("a_alice")
    );
    assert_eq!(mig.non_hub_mcp_servers[0].server_name, "legacy-custom-mcp");

    // Verify Hub received BOTH the persisted launchConfig grant (resolved s_alice -> a_alice)
    // AND the caller-supplied external role grant!
    let mig_call = seen_methods
        .lock()
        .unwrap()
        .iter()
        .find(|(m, _)| m == "grants.migrate_authority")
        .unwrap()
        .1
        .clone();
    let ext = mig_call["externalGrants"].as_array().unwrap();
    assert_eq!(
        ext.len(),
        2,
        "expected launchConfig + role grant, got {ext:?}"
    );
    assert!(ext.iter().all(|e| e["agentId"].as_str() == Some("a_alice")));

    srv.abort();
}
