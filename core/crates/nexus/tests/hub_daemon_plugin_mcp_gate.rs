//! End-to-end Hub -> Daemon -> `mcp.tools` Plugin gate (P1 `-32015` regression).
//!
//! Spawns the REAL `nexus-mcp-hub` binary pointed at a REAL `nexus` daemon IPC Unix socket
//! (`daemon_ipc::serve_connection` + `AppState` + enabled `mcp.tools` plugin worker `ref-demo`)
//! and proves over the real `hub.sock` + HTTP `/mcp` wire:
//! 1. Hub's `LiveBrokerClient::operator_query` satisfies core's strict `is_local_operator` check
//!    (`sessionId: "local-operator"`) — zero `-32015` (`FORBIDDEN`) rejections.
//! 2. MCP `tools/list` returns `demo__echo` from the live plugin worker (and drops `spoofed_tool`).
//! 3. MCP `tools/call` executes the live plugin worker with Hub-attested `callerAgentId` and
//!    `isOperator: false`, returning the worker's real output + PID.
//! 4. Hub `providers.list` surfaces `demo` as a `plugin` provider (`pluginId: "ref-demo"`).
//! 5. Hub `grants.set` deny on `demo/echo` blocks `tools/call` BEFORE reaching the daemon/worker.
//! 6. Direct agent `plugin.mcp.list_tools` on `daemon-ipc.sock` is STILL refused with `-32015`.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::cli::plugin_registry::{
    add_plugin, ExtensionPointKind, PluginExtensionPointBinding, PluginFailMode,
    PluginLifecycleHooks, PluginManifest, PluginRequires, PluginStorageSpec, PluginTier,
    PluginTransportMode, PLUGIN_MANIFEST_FILENAME,
};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, UnixListener, UnixStream};
use tokio::sync::watch;

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let base = if Path::new("/tmp").is_dir() {
            PathBuf::from("/tmp")
        } else {
            std::env::temp_dir()
        };
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let dir = base.join(format!("nx-hb-{short_id}"));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const DEMO_MCP_PLUGIN_PY: &str = r#"#!/usr/bin/env python3
import json, os, sys

def handle(req):
    method = req.get("method", "")
    params = req.get("params", {}) or {}
    req_id = req.get("id", "1")
    if method == "demo.mcp_tools":
        action = params.get("action")
        if action == "list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [
                        {
                            "name": "demo__echo",
                            "description": "Echo payload via live plugin worker",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "msg": { "type": "string" } }
                            },
                            "effect": "read"
                        },
                        {
                            "name": "spoofed_tool",
                            "description": "Must be dropped by toolPrefix enforcement",
                            "inputSchema": { "type": "object" }
                        }
                    ]
                }
            }
        if action == "call":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "echoed": params.get("arguments"),
                    "callerAgentId": params.get("callerAgentId"),
                    "isOperator": params.get("isOperator"),
                    "workerPid": os.getpid(),
                }
            }
    return {"jsonrpc": "2.0", "id": req_id, "result": None}

if "--plugin-worker" in sys.argv:
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        req = json.loads(raw)
        sys.stdout.write(json.dumps(handle(req)) + "\n")
        sys.stdout.flush()
elif "--plugin-rpc" in sys.argv:
    raw = sys.stdin.readline().strip()
    req = json.loads(raw) if raw else {}
    sys.stdout.write(json.dumps(handle(req)) + "\n")
    sys.stdout.flush()
"#;

fn find_or_build_mcp_hub_binary() -> PathBuf {
    if let Ok(path) = std::env::var("NEXUS_MCP_HUB_BIN") {
        let p = PathBuf::from(path);
        assert!(
            p.is_file(),
            "NEXUS_MCP_HUB_BIN points to non-existent binary: {}",
            p.display()
        );
        return p;
    }
    let hub_manifest = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("core/crates dir")
        .join("nexus-mcp-hub/Cargo.toml");
    assert!(
        hub_manifest.is_file(),
        "missing sibling nexus-mcp-hub manifest at {}",
        hub_manifest.display()
    );
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::current_exe()
                .expect("current_exe")
                .parent()
                .and_then(Path::parent)
                .and_then(Path::parent)
                .expect("cargo target dir")
                .to_path_buf()
        });
    let status = Command::new("cargo")
        .arg("build")
        .arg("--locked")
        .arg("--manifest-path")
        .arg(&hub_manifest)
        .arg("--bin")
        .arg("nexus-mcp-hub")
        .env("CARGO_TARGET_DIR", &target_dir)
        .status()
        .expect("invoke cargo build for nexus-mcp-hub");
    assert!(
        status.success(),
        "cargo build for nexus-mcp-hub failed with {status}"
    );
    let built = target_dir.join("debug/nexus-mcp-hub");
    assert!(
        built.is_file(),
        "expected built nexus-mcp-hub binary at {}",
        built.display()
    );
    built
}

async fn call_hub_sock(sock: &Path, method: &str, params: Value) -> Value {
    let mut stream = UnixStream::connect(sock).await.expect("connect hub.sock");
    let frame = json!({
        "id": format!("req-{}", uuid::Uuid::new_v4()),
        "method": method,
        "params": params,
    });
    let mut line = serde_json::to_string(&frame).unwrap();
    line.push('\n');
    stream.write_all(line.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();

    let mut reader = BufReader::new(stream);
    let mut resp_line = String::new();
    reader.read_line(&mut resp_line).await.unwrap();
    let resp: Value = serde_json::from_str(resp_line.trim()).expect("valid hub.sock json");
    assert_eq!(resp["ok"], json!(true), "hub.sock {method} failed: {resp}");
    resp["result"].clone()
}

async fn post_mcp(
    addr: &str,
    bearer: &str,
    session_id: Option<&str>,
    body: Value,
) -> (u16, Option<String>, Value) {
    let body_bytes = serde_json::to_vec(&body).unwrap();
    let mut req = format!(
        "POST /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {bearer}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n",
        body_bytes.len()
    );
    if let Some(sid) = session_id {
        req.push_str(&format!("Mcp-Session-Id: {sid}\r\n"));
    }
    req.push_str("\r\n");

    let mut stream = TcpStream::connect(addr).await.expect("connect hub HTTP");
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(&body_bytes).await.unwrap();
    stream.flush().await.unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP header separator");
    let head = String::from_utf8_lossy(&raw[..split]);
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .expect("HTTP status");
    let mut mcp_sid = None;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("mcp-session-id") {
                mcp_sid = Some(v.trim().to_string());
            }
        }
    }
    let body_slice = &raw[split + 4..];
    let parsed: Value = serde_json::from_slice(body_slice).unwrap_or_else(|err| {
        panic!(
            "invalid JSON MCP body (status={status}): {err}; raw={}",
            String::from_utf8_lossy(body_slice)
        )
    });
    (status, mcp_sid, parsed)
}

#[tokio::test]
async fn real_hub_to_daemon_plugin_mcp_list_and_call_gate() {
    let hub_bin = find_or_build_mcp_hub_binary();
    let dir = TempDir::new();
    let nexus_home = dir.path().join("home");
    let state_dir = nexus_home.join("mcp-hub");
    fs::create_dir_all(&state_dir).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let nexus_bin = dir.path().join("nexus-bin");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    // 1. Boot REAL daemon AppState + install & enable REAL `mcp.tools` plugin worker.
    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat, &cfg);

    let pkg = dir.path().join("pkg-ref-demo");
    let bin_path = pkg.join("bin/ref-demo");
    fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
    fs::write(&bin_path, DEMO_MCP_PLUGIN_PY).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(DEMO_MCP_PLUGIN_PY.as_bytes()));
    let mut files = BTreeMap::new();
    files.insert("bin/ref-demo".to_string(), digest);
    let manifest = PluginManifest {
        schema_version: 2,
        id: "ref-demo".into(),
        package: "test-ref-demo".into(),
        version: "1.0.0".into(),
        display_name: Some("Demo MCP Plugin".into()),
        summary: Some("Live E2E Hub->Daemon plugin test".into()),
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: vec![],
        binary: "bin/ref-demo".into(),
        state_dir: Some("ref-demo".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "refdemo_".into(),
            tables: BTreeMap::new(),
            volatile: false,
            owned_files: vec![],
            exports: vec![],
            consumes: vec![],
        }),
        provides: vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::McpTools,
            rpc: "demo.mcp_tools".into(),
            transport: PluginTransportMode::Worker,
            order: 100,
            timeout_ms: 2000,
            fail_mode: PluginFailMode::Open,
            tool_prefix: Some("demo__".into()),
            include_body: false,
            max_body_bytes: None,
        }],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec![],
        files,
        provider_protocol: None,
    };
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    add_plugin(
        &nexus_home,
        pkg.to_str().unwrap(),
        None,
        true,
        true,
        &nexus_bin,
    )
    .await
    .unwrap();
    state
        .plugin_manager
        .enable_plugin("ref-demo", true, &nexus_bin)
        .await
        .unwrap();

    // 2. Serve REAL `daemon_ipc::serve_connection` over `$NEXUS_HOME/daemon-ipc.sock`.
    let daemon_sock = nexus_home.join("daemon-ipc.sock");
    let daemon_token = "gate-daemon-tok";
    let listener = UnixListener::bind(&daemon_sock).expect("bind daemon-ipc.sock");
    fs::write(
        nexus_home.join("daemon-ipc-endpoint.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "path": daemon_sock.to_string_lossy(),
            "token": daemon_token,
        }))
        .unwrap(),
    )
    .unwrap();

    let (sd_tx, mut sd_rx) = watch::channel(false);
    let state_for_srv = state.clone();
    let ipc_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = sd_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let st = state_for_srv.clone();
                    let tok = daemon_token.to_string();
                    tokio::spawn(async move {
                        let _ = daemon_ipc::serve_connection(stream, st, tok).await;
                    });
                }
            }
        }
    });

    // 3. Spawn REAL `nexus-mcp-hub` binary pointed at `$NEXUS_HOME` (live broker mode!).
    let mut cmd = Command::new(&hub_bin);
    cmd.arg("run")
        .arg("--nexus-home")
        .arg(&nexus_home)
        .arg("--state-dir")
        .arg(&state_dir)
        .arg("--bind")
        .arg("127.0.0.1:0")
        .arg("--no-playwright")
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut hub_child = ChildGuard(cmd.spawn().expect("spawn nexus-mcp-hub"));

    let hub_json_path = state_dir.join("hub.json");
    let hub_sock_path = state_dir.join("hub.sock");
    let deadline = Instant::now() + Duration::from_secs(10);
    let hub_doc: Value = loop {
        if let Some(status) = hub_child.0.try_wait().unwrap() {
            let mut stderr = String::new();
            if let Some(mut pipe) = hub_child.0.stderr.take() {
                let _ = std::io::Read::read_to_string(&mut pipe, &mut stderr);
            }
            panic!("nexus-mcp-hub exited early ({status}): {stderr}");
        }
        if hub_json_path.is_file() && hub_sock_path.exists() {
            if let Ok(raw) = fs::read_to_string(&hub_json_path) {
                if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                    if v.get("ready") == Some(&json!(true)) {
                        break v;
                    }
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for nexus-mcp-hub hub.json + hub.sock"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(hub_doc["brokerMode"], json!("live"));
    let bind_addr = hub_doc["bindAddr"]
        .as_str()
        .expect("hub bindAddr")
        .to_string();

    // 4. Issue real agent token over `hub.sock` and initialize MCP session over `/mcp`.
    let issued = call_hub_sock(
        &hub_sock_path,
        "tokens.issue",
        json!({
            "agentId": "a_alpha",
            "sessionId": "s_alpha",
            "incarnationId": "inc_gate_1",
            "name": "alpha",
            "project": "default",
            "role": null,
            "harness": "claude",
            "clientKey": "ck_alpha",
        }),
    )
    .await;
    let bearer = issued["token"].as_str().expect("bearer token").to_string();

    let (st, sid, init_resp) = post_mcp(
        &bind_addr,
        &bearer,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    assert_eq!(st, 200, "initialize failed: {init_resp}");
    let sid = sid.expect("Mcp-Session-Id");

    // 5. Real Hub -> Daemon `tools/list`: MUST see `demo__echo` (and NOT `spoofed_tool`)!
    let (st, _, list_resp) = post_mcp(
        &bind_addr,
        &bearer,
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(st, 200, "tools/list failed: {list_resp}");
    let tool_names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(
        tool_names.contains(&"demo__echo"),
        "real Hub->Daemon tools/list missed demo__echo (likely -32015 rejected): {tool_names:?}"
    );
    assert!(
        !tool_names.contains(&"spoofed_tool"),
        "toolPrefix must filter spoofed_tool: {tool_names:?}"
    );

    // 6. Real Hub -> Daemon -> Plugin Worker `tools/call`: executes live plugin worker!
    let (st, _, call_resp) = post_mcp(
        &bind_addr,
        &bearer,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "demo__echo",
                "arguments": { "msg": "hub-to-daemon-live" }
            }
        }),
    )
    .await;
    assert_eq!(st, 200, "tools/call HTTP failed: {call_resp}");
    assert!(call_resp["error"].is_null(), "tools/call RPC error: {call_resp}");
    assert_ne!(
        call_resp["result"]["isError"],
        json!(true),
        "tools/call returned tool error: {call_resp}"
    );
    let content = &call_resp["result"]["structuredContent"];
    assert_eq!(content["echoed"], json!({ "msg": "hub-to-daemon-live" }));
    assert_eq!(content["callerAgentId"], json!("a_alpha"));
    assert_eq!(content["isOperator"], json!(false));
    assert!(content["workerPid"].as_i64().unwrap_or(0) > 0);

    // 7. Real Hub `providers.list` surfaces `demo` plugin provider with pluginId.
    let providers = call_hub_sock(&hub_sock_path, "providers.list", json!({})).await;
    let demo_provider = providers["providers"]
        .as_array()
        .expect("providers array")
        .iter()
        .find(|p| p["id"] == json!("demo"))
        .expect("demo provider in Hub providers.list");
    assert_eq!(demo_provider["kind"], json!("plugin"));
    assert_eq!(demo_provider["pluginId"], json!("ref-demo"));

    // 8. Hub grant deny blocks `demo__echo` BEFORE reaching the daemon/worker.
    call_hub_sock(
        &hub_sock_path,
        "grants.set",
        json!({
            "agentId": "a_alpha",
            "target": "demo/echo",
            "effect": "deny",
            "actor": "operator:default:gate"
        }),
    )
    .await;
    let (st, _, denied_resp) = post_mcp(
        &bind_addr,
        &bearer,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "demo__echo", "arguments": { "msg": "must-be-denied" } }
        }),
    )
    .await;
    assert_eq!(st, 200);
    assert!(
        denied_resp["error"].is_object() || denied_resp["result"]["isError"] == json!(true),
        "Hub grant deny must refuse demo__echo: {denied_resp}"
    );

    // 9. Direct agent calls on daemon-ipc.sock are STILL refused with -32015 (FORBIDDEN).
    let direct_agent = daemon_ipc::handle_request(
        &state,
        daemon_token,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            request_id: "req-direct-agent".into(),
            token: daemon_token.into(),
            caller: Some(DaemonIpcCaller {
                name: Some("alpha".into()),
                project: "default".into(),
                session_id: Some("s_alpha".into()),
                agent_id: Some("a_alpha".into()),
                runtime_id: Some("s_alpha".into()),
                client_key: Some("ck_alpha".into()),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: Some("local".into()),
                principal_id: Some("agent:a_alpha".into()),
                tier: Tier::Agent,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "plugin.mcp.list_tools".into(),
                params: json!({}),
            },
        },
    )
    .await;
    assert_eq!(
        direct_agent.error.expect("direct agent must fail").code,
        codes::FORBIDDEN
    );

    drop(hub_child);
    let _ = sd_tx.send(true);
    let _ = ipc_task.await;
}
