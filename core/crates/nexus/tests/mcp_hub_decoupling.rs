//! T-1923 Slice 1 core decoupling verification:
//! 1. `AppState` MCP grant operations (`mcp_hub_set_grant`, `mcp_hub_list_grants`,
//!    `mcp_hub_effective_grants`, `mcp_hub_reset_grants`, `mcp_hub_grants_audit`) dispatch
//!    strictly over plugin IPC (`hub.sock`) with zero HTTP control API and zero `nexus-mcp-hub`
//!    crate dependency, while enforcing strict local operator authority.
//! 2. `handle_binding::mcp_hub_peer_identity` & `verify_handle_binding_with_mcp_hub_identity`
//!    verify the capability-discovered `mcp.hub` plugin's live `hub.lock` + SHA-256-verified
//!    binary path (or exact manifest-derived systemd unit) without hardcoding `"mcp-hub"`.
//! 3. `mcp-hub` is no longer a built-in core CLI subcommand (`is_builtin_subcommand("mcp-hub")`
//!    is `false`), so `nexus mcp-hub ...` routes via manifest-gated `external_subcommand`.

#![cfg(unix)]

use std::fs::OpenOptions;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nexus::cli::external_subcommand::is_builtin_subcommand;
use nexus::daemon::handle_binding::{
    mcp_hub_peer_identity, verify_handle_binding_with_mcp_hub_identity,
};
use nexus::daemon::AppState;
use nexus::operator_provenance::{PeerProvenance, ProcessProvenanceProbe, ProcessSnapshot};
use nexus_common::{write_private_file_atomic, Config};
use nexus_contracts::{
    codes, AgentId, Caller, Locality, McpGrantAuditRequest, McpGrantEffect,
    McpGrantEffectiveRequest, McpGrantListRequest, McpGrantResetRequest, McpGrantSetRequest,
    SessionId, Tier,
};
use nexus_store::repos::{Agents, NewAgent};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

fn short_tmp() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("t1923-")
        .tempdir_in("/tmp")
        .expect("short tempdir")
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("{:x}", h.finalize())
}

fn register_mcp_hub_plugin(
    nexus_home: &Path,
    plugin_id: &str,
    state_dir_name: &str,
) -> (PathBuf, PathBuf) {
    let install_dir = nexus_home.join("plugins").join(plugin_id);
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let bin_path = bin_dir.join("nexus-mcp-hub");
    let bin_bytes = b"#!/bin/sh\nexit 0\n";
    std::fs::write(&bin_path, bin_bytes).unwrap();
    std::fs::set_permissions(&bin_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    let digest = sha256_hex(bin_bytes);

    let state_dir = nexus_home.join(state_dir_name);
    std::fs::create_dir_all(&state_dir).unwrap();

    let registry = json!({
        "schemaVersion": 1,
        "plugins": {
            plugin_id: {
                "id": plugin_id,
                "state": "enabled",
                "installDir": install_dir.display().to_string(),
                "stateDir": state_dir_name,
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": {
                    "schemaVersion": 2,
                    "id": plugin_id,
                    "package": "@egregore/nexus-mcp-hub",
                    "version": "0.3.0",
                    "binary": "bin/nexus-mcp-hub",
                    "stateDir": state_dir_name,
                    "capabilities": ["mcp.hub"],
                    "files": {
                        "bin/nexus-mcp-hub": digest
                    }
                }
            }
        }
    });
    write_private_file_atomic(
        &nexus_home.join("plugins").join("registry.json"),
        &serde_json::to_string_pretty(&registry).unwrap(),
    )
    .unwrap();
    (state_dir, bin_path)
}

fn local_operator() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("s_op".into()),
        name: "owner".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

fn agent_caller() -> Caller {
    Caller {
        agent_id: Some(AgentId("a_vector".into())),
        session: SessionId("s_vector".into()),
        name: "vector".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Locality::Local,
        access: None,
        principal_id: None,
    }
}

#[tokio::test]
async fn app_state_mcp_grants_route_strictly_over_plugin_ipc_and_enforce_acl() {
    let dir = short_tmp();
    let (state_dir, _) = register_mcp_hub_plugin(dir.path(), "hub-ipc", "hub-ipc-state");
    let sock_path = state_dir.join("hub.sock");

    let listener = UnixListener::bind(&sock_path).unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let req: Value = serde_json::from_str(&line).unwrap();
                    let id = req["id"].as_str().unwrap().to_string();
                    let method = req["method"].as_str().unwrap();
                    let params = req["params"].clone();
                    let result = match method {
                        "grants.set" => json!({
                            "revision": 2,
                            "changed": true,
                            "entry": {
                                "agentId": params["agentId"],
                                "target": params["target"],
                                "effect": params["effect"],
                                "updatedAt": 1234,
                                "updatedBy": params["actor"],
                                "note": params["note"],
                            }
                        }),
                        "grants.list" => json!({
                            "revision": 2,
                            "defaultPolicy": "allow_local",
                            "updatedAt": 1234,
                            "grants": [{
                                "agentId": params["agentId"].as_str().unwrap_or("a_vector"),
                                "target": "playwright",
                                "effect": "deny",
                                "updatedAt": 1234,
                                "updatedBy": "operator:default:owner",
                                "note": "slice1"
                            }]
                        }),
                        "grants.effective" => json!({
                            "revision": 2,
                            "agentId": params["agentId"],
                            "origin": "local",
                            "defaultPolicy": "allow_local",
                            "overrides": [],
                            "providers": [{
                                "providerId": "memory",
                                "displayName": "PACT Memory",
                                "online": true,
                                "allowed": true,
                                "effect": "allow",
                                "reason": "default local allow",
                                "isOverride": false,
                                "source": "plugin",
                                "pluginId": "pact-memory",
                                "pluginDisplayName": "PACT Memory",
                                "tools": [{
                                    "toolId": "search",
                                    "wireName": "memory__search",
                                    "allowed": true,
                                    "effect": "allow",
                                    "reason": "default local allow",
                                    "isOverride": false
                                }]
                            }]
                        }),
                        "grants.reset" => json!({ "revision": 3, "removedCount": 1 }),
                        "grants.audit" => json!({
                            "revision": 3,
                            "entries": [{
                                "revision": 2,
                                "at": 1234,
                                "actor": "operator:default:owner",
                                "op": "grant",
                                "agentId": "a_vector",
                                "target": "playwright",
                                "effect": "deny",
                                "note": "slice1"
                            }]
                        }),
                        other => panic!("unexpected IPC method {other}"),
                    };
                    let resp = json!({ "id": id, "ok": true, "result": result });
                    let mut out = serde_json::to_vec(&resp).unwrap();
                    out.push(b'\n');
                    let _ = w.write_all(&out).await;
                    let _ = w.flush().await;
                }
            });
        }
    });

    let id_db = dir.path().join("nexus.db");
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_vector".into(),
            project: "default".into(),
            name: Some("vector".into()),
            default_harness: Some("claude".into()),
            role: Some("agent".into()),
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();

    let state =
        AppState::wire(store, &Config::default()).with_nexus_home(dir.path().display().to_string());

    // Non-operator agent caller MUST be refused with FORBIDDEN before touching IPC.
    let denied = state
        .mcp_hub_set_grant(
            &agent_caller(),
            McpGrantSetRequest {
                agent: "vector".into(),
                target: "playwright".into(),
                note: None,
                expected_revision: None,
            },
            McpGrantEffect::Deny,
        )
        .await
        .expect_err("agent caller must be refused");
    assert_eq!(denied.code, codes::FORBIDDEN);

    // Operator calls succeed strictly over plugin IPC (`hub.sock`), ZERO HTTP!
    let set_res = state
        .mcp_hub_set_grant(
            &local_operator(),
            McpGrantSetRequest {
                agent: "vector".into(),
                target: "playwright".into(),
                note: Some("slice1".into()),
                expected_revision: None,
            },
            McpGrantEffect::Deny,
        )
        .await
        .unwrap();
    assert_eq!(set_res.revision, 2);
    assert_eq!(set_res.entry.agent_id, "a_vector");
    assert_eq!(set_res.entry.agent_name.as_deref(), Some("vector"));

    let list_res = state
        .mcp_hub_list_grants(
            &local_operator(),
            McpGrantListRequest {
                agent: Some("vector".into()),
                provider: Some("playwright".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(list_res.grants.len(), 1);

    let eff_res = state
        .mcp_hub_effective_grants(
            &local_operator(),
            McpGrantEffectiveRequest {
                agent: "vector".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(eff_res.agent_id, "a_vector");
    assert_eq!(eff_res.providers.len(), 1);
    assert_eq!(eff_res.providers[0].provider_id, "memory");
    assert_eq!(eff_res.providers[0].source.as_deref(), Some("plugin"));
    assert_eq!(
        eff_res.providers[0].plugin_id.as_deref(),
        Some("pact-memory")
    );
    assert_eq!(
        eff_res.providers[0].plugin_display_name.as_deref(),
        Some("PACT Memory")
    );

    let reset_res = state
        .mcp_hub_reset_grants(
            &local_operator(),
            McpGrantResetRequest {
                agent: "vector".into(),
                target: Some("playwright".into()),
                expected_revision: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(reset_res.removed_count, 1);

    let audit_res = state
        .mcp_hub_grants_audit(&local_operator(), McpGrantAuditRequest { limit: Some(10) })
        .await
        .unwrap();
    assert_eq!(audit_res.entries.len(), 1);

    srv.abort();
}

struct FakeProbe {
    root_pid: u32,
    hub_pid: u32,
    hub_exe: PathBuf,
}

impl ProcessProvenanceProbe for FakeProbe {
    fn current_euid(&self) -> Option<u32> {
        Some(1000)
    }

    fn inspect_process(&self, pid: u32) -> Result<ProcessSnapshot, String> {
        if pid == self.root_pid || pid == self.hub_pid {
            Ok(ProcessSnapshot {
                pid,
                ppid: Some(1),
                comm: Some("nexus-mcp-hub".into()),
                cmdline: vec![self.hub_exe.display().to_string(), "run".into()],
                cgroup_text: None,
            })
        } else {
            Err("not found".into())
        }
    }

    fn process_exe(&self, pid: u32) -> Option<PathBuf> {
        (pid == self.hub_pid).then(|| self.hub_exe.clone())
    }
}

#[test]
fn handle_binding_verifies_capability_plugin_binary_and_cli_is_external() {
    // 1. `mcp-hub` is no longer a hardcoded built-in subcommand in core CLI!
    assert!(
        !is_builtin_subcommand("mcp-hub"),
        "mcp-hub must be routed via external_subcommand from the enabled plugin manifest"
    );

    // 2. Capability-discovered `mcp.hub` plugin identity requires live `hub.lock` + verified exe.
    let dir = short_tmp();
    let (state_dir, bin_path) = register_mcp_hub_plugin(dir.path(), "custom-hub", "custom-hub-dir");
    write_private_file_atomic(
        &state_dir.join("hub.json"),
        &json!({ "pid": 4242 }).to_string(),
    )
    .unwrap();

    // Without live flock on `hub.lock`, PID is None (fail closed against stale hub.json!).
    let unlocked = mcp_hub_peer_identity(dir.path()).expect("plugin registered");
    assert_eq!(unlocked.pid, None);
    assert_eq!(
        unlocked.systemd_unit.as_deref(),
        Some("nexus-custom-hub.service")
    );

    // Hold exclusive flock on `hub.lock` (simulating live plugin process).
    let lock_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(state_dir.join("hub.lock"))
        .unwrap();
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    assert_eq!(rc, 0);

    // From the SAME process, flock(LOCK_EX|LOCK_NB) on a second fd of the same inode returns
    // EWOULDBLOCK on Linux (OFD/BSD flock is per open-file-description!).
    let canon_bin = bin_path.canonicalize().unwrap();
    let locked = mcp_hub_peer_identity(dir.path()).expect("plugin registered");
    assert_eq!(locked.pid, Some(4242));
    assert_eq!(locked.expected_exe.as_deref(), Some(canon_bin.as_path()));

    let probe = FakeProbe {
        root_pid: 9001,
        hub_pid: 4242,
        hub_exe: canon_bin,
    };
    let hub_prov = PeerProvenance::UnixSocket {
        pid: Some(4242),
        uid: Some(1000),
    };
    verify_handle_binding_with_mcp_hub_identity(&hub_prov, Some(9001), None, Some(&locked), &probe)
        .expect("verified mcp.hub plugin binary must be admitted");

    // Wrong PID is refused!
    let rogue_prov = PeerProvenance::UnixSocket {
        pid: Some(7777),
        uid: Some(1000),
    };
    assert!(verify_handle_binding_with_mcp_hub_identity(
        &rogue_prov,
        Some(9001),
        None,
        Some(&locked),
        &probe,
    )
    .is_err());

    drop(lock_file);
}

#[tokio::test]
async fn hot_enable_disable_notifies_hub_and_populates_plugin_display_name() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use nexus::daemon::plugin_manager::PluginManager;
    use nexus::daemon::plugin_runtime::{PluginRuntime, PluginWorkerPool};
    use nexus_store::RetentionRegistry;

    let dir = short_tmp();
    let (state_dir, _) = register_mcp_hub_plugin(dir.path(), "hub-s2", "hub-s2-state");
    let sock_path = state_dir.join("hub.sock");

    let notify_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&notify_hits);
    let listener = UnixListener::bind(&sock_path).unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let hits = Arc::clone(&hits_clone);
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let req: Value = serde_json::from_str(&line).unwrap();
                    let id = req["id"].as_str().unwrap_or("").to_string();
                    if req["method"].as_str() == Some("tools.notify_changed") {
                        hits.fetch_add(1, Ordering::SeqCst);
                    }
                    let resp = json!({
                        "id": id,
                        "ok": true,
                        "result": { "ok": true, "notifiedSessions": 1 }
                    });
                    let mut out = serde_json::to_vec(&resp).unwrap();
                    out.push(b'\n');
                    let _ = w.write_all(&out).await;
                    let _ = w.flush().await;
                }
            });
        }
    });

    // Install a disabled `pact-mem` plugin declaring `mcp.tools` + `displayName: "PACT Memory"`.
    let install_dir = dir.path().join("plugins").join("pact-mem");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let tool_bin = bin_dir.join("pact-mem-worker");
    let script = r#"#!/usr/bin/python3
import json, sys
req = json.loads(sys.stdin.readline())
print(json.dumps({
    "jsonrpc": "2.0",
    "id": req["id"],
    "result": {
        "tools": [
            {"name": "memory__search", "description": "Search memory", "inputSchema": {"type": "object"}},
            {"name": "memory__get", "description": "Get memory", "inputSchema": {"type": "object"}}
        ]
    }
}), flush=True)
"#;
    std::fs::write(&tool_bin, script).unwrap();
    std::fs::set_permissions(&tool_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let digest = sha256_hex(script.as_bytes());

    let reg_path = dir.path().join("plugins").join("registry.json");
    let mut reg: Value = serde_json::from_slice(&std::fs::read(&reg_path).unwrap()).unwrap();
    reg["plugins"]["pact-mem"] = json!({
        "id": "pact-mem",
        "state": "disabled",
        "installDir": install_dir.display().to_string(),
        "stateDir": "pact-mem",
        "installedAt": 1,
        "updatedAt": 1,
        "manifest": {
            "schemaVersion": 2,
            "id": "pact-mem",
            "package": "@egregore/pact-memory",
            "version": "0.1.0",
            "displayName": "PACT Memory",
            "binary": "bin/pact-mem-worker",
            "stateDir": "pact-mem",
            "provides": [{
                "point": "mcp.tools",
                "rpc": "pact.mcp_tools",
                "transport": "oneshot",
                "order": 100,
                "timeoutMs": 3000,
                "failMode": "open",
                "toolPrefix": "memory__"
            }],
            "files": {
                "bin/pact-mem-worker": digest
            }
        }
    });
    write_private_file_atomic(&reg_path, &serde_json::to_string_pretty(&reg).unwrap()).unwrap();

    let pm = PluginManager::new(
        dir.path(),
        None,
        Arc::new(std::sync::RwLock::new(RetentionRegistry::default())),
    );
    let runtime = PluginRuntime::new(Arc::clone(&pm), PluginWorkerPool::new());
    let fake_nexus = dir.path().join("fake-nexus");
    std::fs::write(&fake_nexus, b"#!/bin/sh\nexit 0\n").unwrap();

    // Hot-enable -> notifies Hub over `hub.sock` AND exposes tools with `pluginDisplayName`.
    pm.enable_plugin("pact-mem", true, &fake_nexus)
        .await
        .expect("hot-enable pact-mem");
    for _ in 0..50 {
        if notify_hits.load(Ordering::SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        notify_hits.load(Ordering::SeqCst),
        1,
        "enabling mcp.tools plugin must notify live Hub over hub.sock"
    );

    let tools = runtime
        .list_granted_mcp_tools(None, true)
        .await
        .expect("list plugin tools");
    assert_eq!(tools.len(), 2);
    assert!(tools.iter().any(|t| t.name == "memory__search"));
    assert!(tools.iter().any(|t| t.name == "memory__get"));
    assert!(
        tools.iter().all(|t| t.plugin_id == "pact-mem"
            && t.plugin_display_name.as_deref() == Some("PACT Memory")),
        "plugin tools must carry pluginId and pluginDisplayName: {tools:?}"
    );

    // Hot-disable -> notifies Hub again AND tools disappear.
    pm.disable_plugin("pact-mem", &fake_nexus)
        .await
        .expect("hot-disable pact-mem");
    for _ in 0..50 {
        if notify_hits.load(Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        notify_hits.load(Ordering::SeqCst),
        2,
        "disabling mcp.tools plugin must notify live Hub over hub.sock"
    );
    let after = runtime
        .list_granted_mcp_tools(None, true)
        .await
        .expect("list after disable");
    assert!(
        after.is_empty(),
        "disabled plugin tools must disappear: {after:?}"
    );

    srv.abort();
}

#[tokio::test]
async fn memory_plugin_conditional_retirement_and_rollback() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use nexus::cli::plugin_registry::{
        is_memory_mcp_plugin_enabled_and_migrated, load_registry, PluginState,
    };
    use nexus::daemon::plugin_manager::PluginManager;
    use nexus::daemon::plugin_runtime::{PluginRuntime, PluginWorkerPool};
    use nexus_store::{PluginDbEngine, RetentionRegistry};

    let dir = tempfile::Builder::new()
        .prefix("t1923-s2-retire-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_path = dir.path().join("nexus.db");
    let db_engine = PluginDbEngine::open(&db_path).expect("open nexus.db");

    // Stage a `pact` memory plugin in `disabled` state (matching `.69` staged install):
    // `on-enable` checks a sentinel file so we can test both failed and succeeded migrations.
    let install_dir = dir.path().join("plugins").join("pact");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let fail_migrate_sentinel = dir.path().join("fail-migrate");
    std::fs::write(&fail_migrate_sentinel, b"1").unwrap();

    let tool_bin = bin_dir.join("pact-memory-mcp");
    let script = format!(
        r#"#!/usr/bin/python3
import json, os, sys
if len(sys.argv) > 1 and sys.argv[1] == "on-enable":
    if os.path.exists({sentinel:?}):
        sys.stderr.write("simulated migration failure\n")
        sys.exit(1)
    sys.exit(0)
req = json.loads(sys.stdin.readline())
print(json.dumps({{
    "jsonrpc": "2.0",
    "id": req["id"],
    "result": {{
        "tools": [
            {{"name": "memory__search", "description": "Search memory", "inputSchema": {{"type": "object"}}}},
            {{"name": "memory__get", "description": "Get memory", "inputSchema": {{"type": "object"}}}}
        ]
    }}
}}), flush=True)
"#,
        sentinel = fail_migrate_sentinel.display().to_string(),
    );
    std::fs::write(&tool_bin, &script).unwrap();
    std::fs::set_permissions(&tool_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let digest = sha256_hex(script.as_bytes());

    let reg_path = dir.path().join("plugins").join("registry.json");
    let reg = json!({
        "schemaVersion": 1,
        "plugins": {
            "pact": {
                "id": "pact",
                "state": "disabled",
                "installDir": install_dir.display().to_string(),
                "stateDir": "pact",
                "installedAt": 1,
                "updatedAt": 1,
                "manifest": {
                    "schemaVersion": 2,
                    "id": "pact",
                    "package": "@egregore/pact-memory",
                    "version": "0.1.0",
                    "displayName": "PACT Memory",
                    "binary": "bin/pact-memory-mcp",
                    "stateDir": "pact",
                    "storage": {
                        "prefix": "pact_",
                        "tables": {}
                    },
                    "lifecycle": {
                        "onEnable": ["on-enable"]
                    },
                    "provides": [{
                        "point": "mcp.tools",
                        "rpc": "pact.mcp_tools",
                        "transport": "oneshot",
                        "order": 200,
                        "timeoutMs": 3000,
                        "failMode": "closed",
                        "toolPrefix": "memory__"
                    }],
                    "files": {
                        "bin/pact-memory-mcp": digest
                    }
                }
            }
        }
    });
    write_private_file_atomic(&reg_path, &serde_json::to_string_pretty(&reg).unwrap()).unwrap();

    let pm = PluginManager::new(
        dir.path(),
        Some(Arc::clone(&db_engine)),
        Arc::new(std::sync::RwLock::new(RetentionRegistry::default())),
    );
    let runtime = PluginRuntime::new(Arc::clone(&pm), PluginWorkerPool::new());
    let legacy_running = Arc::new(AtomicBool::new(true));
    let retire_calls = Arc::new(AtomicUsize::new(0));
    let fail_retire = Arc::new(AtomicBool::new(true));
    {
        let legacy_running = Arc::clone(&legacy_running);
        let retire_calls = Arc::clone(&retire_calls);
        let fail_retire = Arc::clone(&fail_retire);
        pm.set_legacy_memory_retirer(move |_home| {
            retire_calls.fetch_add(1, Ordering::SeqCst);
            if fail_retire.load(Ordering::SeqCst) {
                return Err("simulated systemctl stop failure".into());
            }
            legacy_running.store(false, Ordering::SeqCst);
            Ok(true)
        });
    }
    let fake_nexus = dir.path().join("fake-nexus");
    std::fs::write(&fake_nexus, b"#!/bin/sh\nexit 0\n").unwrap();

    // 1. Disabled memory plugin -> legacy service MUST be kept (not retired), helper returns false!
    assert!(
        !is_memory_mcp_plugin_enabled_and_migrated(dir.path()),
        "disabled memory plugin must not mark legacy service eligible for retirement"
    );
    pm.boot_reconcile()
        .await
        .expect("boot reconcile with disabled plugin");
    assert_eq!(retire_calls.load(Ordering::SeqCst), 0);
    assert!(legacy_running.load(Ordering::SeqCst));

    // 2. Failed onEnable data migration -> legacy service untouched and still sole provider!
    let err = pm
        .enable_plugin("pact", true, &fake_nexus)
        .await
        .unwrap_err();
    assert!(
        err.message.contains("simulated migration failure"),
        "{err:?}"
    );
    assert_eq!(retire_calls.load(Ordering::SeqCst), 0);
    assert!(legacy_running.load(Ordering::SeqCst));
    assert!(!pm.is_enabled("pact"));
    assert!(!is_memory_mcp_plugin_enabled_and_migrated(dir.path()));

    // 3. Migration succeeds, but legacy service retirement fails -> activation MUST roll back
    // cleanly so two memory providers never coexist!
    std::fs::remove_file(&fail_migrate_sentinel).unwrap();
    let err = pm
        .enable_plugin("pact", true, &fake_nexus)
        .await
        .unwrap_err();
    assert!(
        err.message.contains("rolled back")
            && err.message.contains("simulated systemctl stop failure"),
        "expected rollback error on retirement failure, got: {err:?}"
    );
    assert_eq!(retire_calls.load(Ordering::SeqCst), 1);
    assert!(legacy_running.load(Ordering::SeqCst));
    assert!(
        !pm.is_enabled("pact"),
        "rolled-back plugin must not remain active"
    );
    assert_eq!(
        load_registry(dir.path()).unwrap().plugins["pact"].state,
        PluginState::Disabled,
        "registry state must roll back to Disabled when retirement fails"
    );
    assert!(!is_memory_mcp_plugin_enabled_and_migrated(dir.path()));

    // 4. Retry enable when retirement succeeds -> atomic activation + migration marker + legacy
    // service retired in the same step!
    fail_retire.store(false, Ordering::SeqCst);
    pm.enable_plugin("pact", true, &fake_nexus)
        .await
        .expect("atomic enable + migrate + retire legacy service");
    assert_eq!(retire_calls.load(Ordering::SeqCst), 2);
    assert!(
        !legacy_running.load(Ordering::SeqCst),
        "legacy memory service must be retired in the same step as enabling & migrating the plugin"
    );
    assert!(pm.is_enabled("pact"));
    assert!(
        is_memory_mcp_plugin_enabled_and_migrated(dir.path()),
        "enabled + migrated memory plugin must now be reported as superseding the legacy service"
    );
    let tools = runtime
        .list_granted_mcp_tools(None, true)
        .await
        .expect("list plugin tools after handoff");
    assert_eq!(tools.len(), 2);
    assert!(tools.iter().any(|t| t.name == "memory__search"));
    assert!(tools.iter().any(|t| t.name == "memory__get"));
}

#[tokio::test]
async fn plugin_mcp_ipc_blocks_direct_agent_and_forwards_grants_and_startup_migration_to_hub() {
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    use nexus::daemon::daemon_ipc;
    use nexus_contracts::{
        DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
        DAEMON_IPC_PROTOCOL_VERSION,
    };

    let dir = short_tmp();
    let (state_dir, _bin_path) = register_mcp_hub_plugin(dir.path(), "mcp-hub", "mcp-hub");
    let sock_path = state_dir.join("hub.sock");

    // Record every JSON-RPC method sent to `hub.sock` so we prove:
    // 1. `plugin.mcp.grant` / `revoke` / `grants` forward strictly to `hub.sock` (`grants.set` /
    //    `grants.reset` / `grants.list`), zero separate core grant table.
    // 2. `migrate_mcp_hub_grants_to_deny_all_log_only()` sends `grants.migrate_deny_all` with the
    //    union of core `agents` IDs and any active plugin's exported `agent_id` directory view.
    let recorded_hub_calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = UnixListener::bind(&sock_path).unwrap();
    let recorded_srv = Arc::clone(&recorded_hub_calls);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let recorded_conn = Arc::clone(&recorded_srv);
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let req: Value = serde_json::from_str(&line).unwrap();
                    let id = req["id"].as_str().unwrap_or("").to_string();
                    let method = req["method"].as_str().unwrap_or("").to_string();
                    let params = req["params"].clone();
                    let is_noop = params.get("target").and_then(Value::as_str) == Some("noop");
                    recorded_conn.lock().unwrap().push((method.clone(), params));
                    let result = match method.as_str() {
                        "grants.set" => json!({
                            "revision": 1,
                            "changed": !is_noop,
                            "entry": {
                                "agentId": "a_vector",
                                "target": if is_noop { "noop" } else { "memory" },
                                "effect": "allow",
                                "updatedAt": 1,
                                "updatedBy": "operator:plugin.mcp.grant"
                            }
                        }),
                        "grants.reset" => json!({
                            "revision": 2,
                            "removedCount": if is_noop { 0 } else { 1 }
                        }),
                        "grants.list" => json!({
                            "revision": 2,
                            "defaultPolicy": "deny_all",
                            "migrationVersion": 1,
                            "enforceDenyAll": false,
                            "grants": []
                        }),
                        "grants.migrate_deny_all" => json!({
                            "migrated": true,
                            "revision": 3,
                            "migrationVersion": 1,
                            "defaultPolicy": "deny_all",
                            "enforceDenyAll": false,
                            "grantedAgentIds": ["a_core_1"]
                        }),
                        _ => json!({ "ok": true }),
                    };
                    let resp = json!({ "id": id, "ok": true, "result": result });
                    w.write_all(format!("{resp}\n").as_bytes()).await.unwrap();
                }
            });
        }
    });
    let _ = state_dir;

    let id_db = dir.path().join("nexus.db");
    let daemon_store = DaemonStore::open(id_db.to_str().unwrap()).await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_core_1".into(),
            project: "egregore".into(),
            name: Some("vector".into()),
            default_harness: Some("agy".into()),
            role: Some("builder".into()),
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    let publisher = nexus::daemon::gateway_stream_socket::GatewayStreamPublisher::new(16);
    let mut stream_rx = publisher.subscribe();
    let state = AppState::wire_with_registry_and_gateway_stream(
        store,
        &Config::default(),
        nexus_agent::AdapterRegistry::new(),
        Some(publisher),
    )
    .with_nexus_home(dir.path().display().to_string());

    let agent_caller = DaemonIpcCaller {
        name: Some("vector".into()),
        project: "egregore".into(),
        session_id: Some("s_vector".into()),
        agent_id: Some("a_core_1".into()),
        runtime_id: Some("s_vector".into()),
        client_key: Some("ck_vector".into()),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("agent:a_core_1".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    let op_caller = DaemonIpcCaller {
        name: Some("owner".into()),
        project: "egregore".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some("local:operator".into()),
        tier: Tier::Admin,
        device_authority: None,
    };
    let make_req = |method: &str, params: Value, caller: DaemonIpcCaller| DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: "req-s3".into(),
        token: "tok".into(),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    };

    // 1. Direct agent calls on `plugin.mcp.list_tools` and `plugin.mcp.call_tool` MUST be refused!
    let list_agent = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req("plugin.mcp.list_tools", json!({}), agent_caller.clone()),
    )
    .await;
    assert_eq!(
        list_agent.error.unwrap().code,
        nexus_contracts::codes::FORBIDDEN
    );

    let call_agent = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req(
            "plugin.mcp.call_tool",
            json!({ "tool": "memory__search", "arguments": {} }),
            agent_caller,
        ),
    )
    .await;
    assert_eq!(
        call_agent.error.unwrap().code,
        nexus_contracts::codes::FORBIDDEN
    );

    // 2. Operator `plugin.mcp.grant` / `revoke` / `grants` forward directly to `hub.sock`
    // and push `mcp_hub.changed` ONLY when state actually changed (no-op pushes nothing).
    let grant_res = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req(
            "plugin.mcp.grant",
            json!({ "principal": "a_vector", "toolPattern": "memory__*", "effect": "allow" }),
            op_caller.clone(),
        ),
    )
    .await;
    assert!(grant_res.error.is_none(), "{grant_res:?}");

    let grant_noop = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req(
            "plugin.mcp.grant",
            json!({ "principal": "a_vector", "toolPattern": "noop", "effect": "allow" }),
            op_caller.clone(),
        ),
    )
    .await;
    assert!(grant_noop.error.is_none(), "{grant_noop:?}");

    let revoke_res = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req(
            "plugin.mcp.revoke",
            json!({ "principal": "a_vector", "toolPattern": "memory__search" }),
            op_caller.clone(),
        ),
    )
    .await;
    assert!(revoke_res.error.is_none(), "{revoke_res:?}");

    let revoke_noop = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req(
            "plugin.mcp.revoke",
            json!({ "principal": "a_vector", "toolPattern": "noop" }),
            op_caller.clone(),
        ),
    )
    .await;
    assert!(revoke_noop.error.is_none(), "{revoke_noop:?}");

    let grants_list = daemon_ipc::handle_request(
        &state,
        "tok",
        make_req("plugin.mcp.grants", json!({}), op_caller),
    )
    .await;
    assert!(grants_list.error.is_none(), "{grants_list:?}");

    // 3. Startup migration sends `grants.migrate_deny_all` with core agent IDs over `hub.sock`.
    state.migrate_mcp_hub_grants_to_deny_all_log_only().await;

    // 4. Verify pushed `GatewayStreamFrame::McpHubChanged` frames: strictly 3 real changes
    // (grant, revoke, migrate) and ZERO frames for no-op grant/revoke or list.
    let mut pushed_ops = Vec::new();
    while let Ok(frame) = stream_rx.try_recv() {
        if let nexus::daemon::gateway_stream_socket::GatewayStreamFrame::McpHubChanged {
            scope,
            op,
            ..
        } = frame
        {
            assert_eq!(scope, "grants");
            pushed_ops.push(op);
        }
    }
    assert_eq!(
        pushed_ops,
        vec![
            "plugin.mcp.grant".to_string(),
            "plugin.mcp.revoke".to_string(),
            "grants.migrate_deny_all".to_string(),
        ],
        "expected mcp_hub.changed push frames strictly for real changes, never no-ops"
    );

    let calls = recorded_hub_calls.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|(m, p)| m == "grants.set" && p["target"] == json!("memory")),
        "plugin.mcp.grant must translate memory__* -> memory and forward to Hub: {calls:?}"
    );
    assert!(
        calls.iter().any(|(m, p)| m == "grants.reset" && p["target"] == json!("memory/search")),
        "plugin.mcp.revoke must translate memory__search -> memory/search and forward to Hub: {calls:?}"
    );
    assert!(
        calls.iter().any(|(m, _)| m == "grants.list"),
        "plugin.mcp.grants must forward to Hub grants.list: {calls:?}"
    );
    assert!(
        calls.iter().any(|(m, p)| {
            m == "grants.migrate_deny_all"
                && p["identityIds"]
                    .as_array()
                    .is_some_and(|arr| arr.contains(&json!("a_core_1")))
        }),
        "startup migration must send grants.migrate_deny_all with core agent IDs: {calls:?}"
    );

    srv.abort();
}
