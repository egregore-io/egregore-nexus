//! Switching Matrix & Delivery Under Stress isolated real-binary gate runner.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use nexus::daemon::launch_config::save_launch_config_snapshot;
use nexus::daemon::AppState;
use nexus_common::{write_private_file_atomic, Config};
use nexus_contracts::{
    AgentId, Caller, LaunchConfig, LaunchGrantEffect, LaunchHubGrant, LaunchMcpServerSpec,
    Locality, McpExternalGrantImport, McpGrantEffect, McpGrantMigrateAuthorityRequest,
    McpGrantSetGlobalRequest, McpGrantSetRequest, SessionId, Tier,
};
use nexus_store::repos::{Agents, NewAgent};
use nexus_store::Store;
use serde_json::{json, Value};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("core dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn run_node_gate(script_rel: &str) -> String {
    let root = repo_root();
    let script = root.join(script_rel);
    let bin = env!("CARGO_BIN_EXE_nexus");
    let out = Command::new("node")
        .arg(&script)
        .current_dir(&root)
        .env("NEXUS_SOAK_BINARY", bin)
        .env("NEXUS_SKIP_HOST_SNAPSHOT", "1")
        .output()
        .unwrap_or_else(|e| panic!("failed to run node {}: {e}", script.display()));
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "{script_rel} FAILED (exit={:?}):\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}",
        out.status.code(),
    );
    println!("{script_rel} OUTPUT:\n{stdout}");
    stdout
}

#[test]
#[ignore = "requires explicit NEXUS_PROXY_REPO_DIR checkout pointing at nexus-proxy"]
fn isolated_switching_matrix_gate_passes_on_real_binary() {
    let out = run_node_gate("scripts/nexus-switching-matrix-gate.mjs");
    let parsed: Value = serde_json::from_str(&out).expect("valid JSON output from switching-matrix gate");
    assert_eq!(parsed["ok"], json!(true));
    assert_eq!(parsed["results"]["identityAndModeSwitch"], json!("pass"));
    assert_eq!(parsed["results"]["proxyHarnessAndModelSwitch"], json!("pass"));
    assert_eq!(
        parsed["results"]["proxyAccountSwitchAndConcurrentIsolation"],
        json!("pass")
    );
    assert_eq!(parsed["results"]["presenceBusAndDoctor"], json!("pass"));
    assert_eq!(parsed["results"]["loopbackRequestsObserved"], json!(7));
}

#[test]
fn isolated_delivery_under_stress_gate_passes_on_real_binary() {
    let out = run_node_gate("scripts/nexus-delivery-stress-gate.mjs");
    let parsed: Value = serde_json::from_str(&out).expect("valid JSON output from delivery-stress gate");
    assert_eq!(parsed["ok"], json!(true));
    assert_eq!(parsed["results"]["burstConcurrent"], json!("pass"));
    assert_eq!(parsed["results"]["exactlyOnceAcrossRestart"], json!("pass"));
    assert_eq!(parsed["results"]["strictFifoOrdering"], json!("pass"));
    assert_eq!(parsed["results"]["offlineWakeDrain"], json!("pass"));
    assert_eq!(parsed["results"]["dlqSurface"], json!("pass"));
}

#[cfg(unix)]
fn register_isolated_mcp_hub_plugin(nexus_home: &Path, state_dir_name: &str) -> (PathBuf, PathBuf) {
    let install_dir = nexus_home.join("plugins").join("hub-test");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    std::fs::write(bin_dir.join("nexus-mcp-hub"), b"#!/bin/sh\nexit 0\n").unwrap();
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
    write_private_file_atomic(
        &nexus_home.join("plugins").join("registry.json"),
        &serde_json::to_string_pretty(&registry).unwrap(),
    )
    .unwrap();
    (state_dir.clone(), state_dir.join("hub.sock"))
}

#[cfg(unix)]
async fn spawn_isolated_hub_control_socket<F>(
    socket_path: PathBuf,
    handler: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn(&str, Value) -> Result<Value, String> + Send + Sync + 'static,
{
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    let _ = std::fs::remove_file(&socket_path);
    let listener = UnixListener::bind(&socket_path).expect("bind isolated hub control socket");
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let h = handler.clone();
            tokio::spawn(async move {
                let (reader, mut writer) = stream.into_split();
                let mut line = String::new();
                let mut buf = BufReader::new(reader);
                if buf.read_line(&mut line).await.is_ok() && !line.trim().is_empty() {
                    let req: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
                    let id = req.get("id").cloned().unwrap_or(json!("1"));
                    let method = req
                        .get("method")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    let params = req.get("params").cloned().unwrap_or(json!({}));
                    let resp = match h(&method, params) {
                        Ok(result) => json!({ "id": id, "ok": true, "result": result }),
                        Err(msg) => json!({
                            "id": id,
                            "ok": false,
                            "error": { "code": "invalid_arguments", "message": msg }
                        }),
                    };
                    let mut out = serde_json::to_string(&resp).unwrap();
                    out.push('\n');
                    let _ = writer.write_all(out.as_bytes()).await;
                }
            });
        }
    })
}

#[cfg(unix)]
#[tokio::test]
async fn section4_real_daemon_mcp_grant_deny_precedence_and_direct_server_preservation() {
    let tmp = tempfile::Builder::new()
        .prefix("nx31g-")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp.path().join("n");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let (state_dir, sock) = register_isolated_mcp_hub_plugin(&nexus_home, "hub-state");

    let recorded_calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let calls_ref = recorded_calls.clone();
    let _hub = spawn_isolated_hub_control_socket(sock.clone(), move |method, params| {
        calls_ref
            .lock()
            .unwrap()
            .push((method.to_string(), params.clone()));
        match method {
            "grants.set_global" => Ok(json!({
                "revision": 2,
                "target": params["target"].as_str().unwrap_or("danger-mcp"),
                "enabled": params["enabled"].as_bool().unwrap_or(false),
                "changed": true,
                "notifiedSessions": 1,
            })),
            "grants.set" => Ok(json!({
                "revision": 3,
                "changed": true,
                "entry": {
                    "agentId": params["agentId"].as_str().unwrap_or("a_matrix_alpha"),
                    "target": params["target"].as_str().unwrap_or("blocked-mcp"),
                    "effect": params["effect"].as_str().unwrap_or("deny"),
                    "updatedBy": params["actor"].as_str().unwrap_or("operator"),
                    "updatedAt": 1_700_000_000_000i64,
                },
            })),
            "grants.global" => Ok(json!({
                "revision": 3,
                "defaultPolicy": "deny_all",
                "migrationVersion": 2,
                "enforceDenyAll": false,
                "disabledProviders": ["danger-mcp"],
                "disabledTools": [],
                "providers": [{
                    "providerId": "danger-mcp",
                    "displayName": "Danger MCP",
                    "online": true,
                    "enabled": false,
                    "tools": [{
                        "toolId": "exec",
                        "wireName": "danger-mcp__exec",
                        "enabled": true
                    }]
                }]
            })),
            "grants.migrate_authority" => Ok(json!({
                "revision": 4,
                "parityOk": true,
                "importedCount": 2,
                "migratedGrants": [],
                "overriddenDenies": [
                    {
                        "agentId": "a_matrix_alpha",
                        "target": "blocked-mcp",
                        "deniedBy": "agent_provider",
                        "overriddenBySource": "role:builder",
                        "overriddenTarget": "blocked-mcp"
                    },
                    {
                        "agentId": "a_matrix_alpha",
                        "target": "danger-mcp",
                        "deniedBy": "global_provider",
                        "overriddenBySource": "skill:ops",
                        "overriddenTarget": "danger-mcp"
                    }
                ],
                "unexpectedDiffs": []
            })),
            other => Err(format!("unexpected hub method: {other}")),
        }
    })
    .await;

    let discovery = json!({
        "pid": std::process::id(),
        "mcpUrl": "http://127.0.0.1:4102/mcp",
        "ipcSocket": sock.display().to_string(),
        "brokerMode": "live",
        "suppressedServers": [],
        "ready": true
    });
    write_private_file_atomic(
        &state_dir.join("hub.json"),
        &serde_json::to_string_pretty(&discovery).unwrap(),
    )
    .unwrap();

    let mut mcp_servers = BTreeMap::new();
    mcp_servers.insert(
        "direct-local".into(),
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
            target: "blocked-mcp".into(),
            effect: LaunchGrantEffect::Allow,
        }],
        settings: None,
        skills: vec![],
        instructions: None,
    };
    save_launch_config_snapshot(&nexus_home, &SessionId("s_matrix_alpha".into()), &cfg).unwrap();

    let db_path = nexus_home.join("nexus.db");
    let store = Store::open(db_path.to_str().unwrap()).await.unwrap();
    store.migrate().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_matrix_alpha".into(),
            name: Some("matrix-alpha".into()),
            project: "switching".into(),
            default_harness: Some("claude".into()),
            tier: Some("agent".into()),
            role: Some("builder".into()),
            owner: None,
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "INSERT INTO sessions (session_id, agent_id, name, agent, kind, tier, project, created_at)
             VALUES ('s_matrix_alpha', 'a_matrix_alpha', 'matrix-alpha', 'claude', 'agent', 'agent', 'switching', 1)",
            (),
        )
        .await
        .unwrap();

    let state = AppState::wire(Arc::new(store), &Config::default())
        .with_nexus_home(nexus_home.to_string_lossy());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let operator = Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "switching".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: Some("operator".into()),
    };
    let agent = Caller {
        agent_id: Some(AgentId("a_matrix_alpha".into())),
        session: SessionId("s_matrix_alpha".into()),
        name: "matrix-alpha".into(),
        project: "switching".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    };

    // 1. Non-operator agent is forbidden from mutating global or per-agent MCP grants.
    assert!(
        state
            .mcp_hub_set_global_grant(
                &agent,
                McpGrantSetGlobalRequest {
                    target: "danger-mcp".into(),
                    enabled: true,
                    note: None,
                    expected_revision: None,
                },
            )
            .await
            .is_err()
    );
    assert!(
        state
            .mcp_hub_set_grant(
                &agent,
                McpGrantSetRequest {
                    agent: "matrix-alpha".into(),
                    target: "blocked-mcp".into(),
                    note: None,
                    expected_revision: None,
                },
                McpGrantEffect::Allow,
            )
            .await
            .is_err()
    );

    // 2. Operator enforces global deny (`danger-mcp`) and per-agent explicit deny (`blocked-mcp`).
    let g_res = state
        .mcp_hub_set_global_grant(
            &operator,
            McpGrantSetGlobalRequest {
                target: "danger-mcp".into(),
                enabled: false,
                note: Some("switching global deny".into()),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    assert!(!g_res.enabled);
    let a_res = state
        .mcp_hub_set_grant(
            &operator,
            McpGrantSetRequest {
                agent: "matrix-alpha".into(),
                target: "blocked-mcp".into(),
                note: Some("switching per-agent deny".into()),
                expected_revision: None,
            },
            McpGrantEffect::Deny,
        )
        .await
        .unwrap();
    assert_eq!(a_res.entry.target, "blocked-mcp");
    assert_eq!(a_res.entry.effect, McpGrantEffect::Deny);

    let global = state.mcp_hub_global_grants(&operator).await.unwrap();
    assert_eq!(global.disabled_providers, vec!["danger-mcp".to_string()]);

    // 3. Authority migration with conflicting role/skill allows surfaces overridden denies AND
    //    preserves adopted direct non-Hub MCP server (`direct-local`).
    let mig = state
        .mcp_hub_migrate_authority(
            &operator,
            McpGrantMigrateAuthorityRequest {
                external_grants: vec![McpExternalGrantImport {
                    agent: "matrix-alpha".into(),
                    target: "danger-mcp".into(),
                    effect: McpGrantEffect::Allow,
                    source: Some("skill:ops".into()),
                }],
            },
        )
        .await
        .unwrap();
    assert!(mig.parity_ok);
    assert_eq!(mig.overridden_denies.len(), 2);
    assert_eq!(mig.non_hub_mcp_servers.len(), 1);
    assert_eq!(mig.non_hub_mcp_servers[0].server_name, "direct-local");
}
