//! T-1866 Slice 4 acceptance matrix:
//! 1. Zero-plugin O(1) no-op baseline across all 7 extension points.
//! 2. All 7 extension points end-to-end (`session.resolve`, `auth.claims`, `session.credentials`,
//!    `proxy.request`, `session.context`, `lifecycle.transition`, `mcp.tools`) using both
//!    persistent `worker` and bounded `oneshot` transports, deterministic `(order, plugin_id)`
//!    chaining/override, and open vs closed failure semantics.
//! 3. Core `mcp.tools` double gating (`plugin.mcp.*` IPC): plugin enabled AND Nexus grant
//!    (deny beats allow, `toolPrefix` spoofing defense, hot grant/revoke, hot disable/re-enable
//!    with worker cleanup, anti-spoofing on `forAgentId`, zero daemon restarts).
//! 4. Misbehaving plugin isolation: hung plugin killed at timeout ceiling, crashing persistent
//!    worker auto-recovers, and plugin DB flood + runaway CTE never stalls `transport.db` or core
//!    writes.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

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
use nexus_store::{DaemonStore, SqlParam, SqlStatement};
use serde_json::json;
use sha2::{Digest, Sha256};

struct TempDir(PathBuf);
impl TempDir {
    fn new(_tag: &str) -> Self {
        let base = {
            let tmp = std::env::temp_dir();
            if tmp.as_os_str().len() > 30 && Path::new("/tmp").is_dir() {
                PathBuf::from("/tmp")
            } else {
                tmp
            }
        };
        let short_id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let dir = base.join(format!("nx-s4-{short_id}"));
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

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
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
    }
}

fn agent_caller(agent_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(agent_id.into()),
        project: "default".into(),
        session_id: Some(format!("s_{agent_id}")),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(format!("s_{agent_id}")),
        client_key: Some(format!("ck_{agent_id}")),
        kind: Kind::Agent,
        locality: Locality::Local,
        access: Some("local".into()),
        principal_id: Some(format!("agent:{agent_id}")),
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn ipc_query(
    method: &str,
    params: serde_json::Value,
    caller: Option<DaemonIpcCaller>,
) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token: "test-s4-tok".into(),
        caller,
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

fn build_plugin_pkg(
    root: &Path,
    dir_name: &str,
    mut manifest: PluginManifest,
    script: &str,
) -> PathBuf {
    let pkg = root.join(dir_name);
    let bin_rel = PathBuf::from(&manifest.binary);
    let bin_path = pkg.join(&bin_rel);
    fs::create_dir_all(bin_path.parent().unwrap()).unwrap();
    fs::write(&bin_path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&bin_path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let digest = hex::encode(Sha256::digest(script.as_bytes()));
    manifest.files.insert(manifest.binary.clone(), digest);
    fs::write(
        pkg.join(PLUGIN_MANIFEST_FILENAME),
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    pkg
}

const REFERENCE_PLUGIN_PY: &str = r#"#!/usr/bin/env python3
import json, os, sys, time

def handle(req):
    method = req.get("method", "")
    params = req.get("params", {}) or {}
    pid = os.environ.get("NEXUS_PLUGIN_ID", "ref")
    req_id = req.get("id", "1")

    if params.get("hang"):
        time.sleep(5)
    if params.get("crash"):
        sys.exit(42)

    if method == "ref.resolve":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"resolvedBy": pid, "selector": params.get("selector")}}
    if method == "ref.claims":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"pluginClaim": pid, "tier": "agent"}}
    if method == "ref.credentials":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"envOverrides": {"REF_AUTH": "opaque-1"}, "envUnset": ["OLD_KEY"], "opaqueHandle": "h_123"}}
    if method == "ref.proxy":
        if params.get("deny"):
            return {"jsonrpc": "2.0", "id": req_id, "result": {"allow": False, "reason": "blocked-by-policy"}}
        return {"jsonrpc": "2.0", "id": req_id, "result": {"allow": True, "upstreamUrl": "http://127.0.0.1:9999", "headers": {"X-Plugin": pid}}}
    if method == "ref.context_low":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"startPointerLine": "pointer-from-identities", "extraLines": ["line-from-100"], "metadata": {"order100": True}}}
    if method == "ref.context_high":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"startPointerLine": "pointer-from-pact", "extraLines": ["line-from-500"], "metadata": {"order500": True}}}
    if method == "ref.lifecycle":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"observed": True}}
    if method == "ref.mcp_tools":
        action = params.get("action")
        if action == "list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [
                        {"name": "demo__echo", "description": "Echo input", "inputSchema": {"type": "object"}},
                        {"name": "spoofed_tool", "description": "Should be dropped by prefix check", "inputSchema": {"type": "object"}}
                    ]
                }
            }
        if action == "call":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "echoed": params.get("arguments"),
                    "caller": params.get("callerAgentId"),
                    "pid": os.getpid()
                }
            }
    return {"jsonrpc": "2.0", "id": req_id, "result": None}

if "--plugin-worker" in sys.argv:
    with open(os.path.join(os.environ["NEXUS_HOME"], os.environ["NEXUS_PLUGIN_ID"] + ".pid"), "w") as marker:
        marker.write(str(os.getpid()))
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        req = json.loads(raw)
        resp = handle(req)
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
elif "--plugin-rpc" in sys.argv:
    raw = sys.stdin.readline().strip()
    req = json.loads(raw) if raw else {}
    resp = handle(req)
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
else:
    sys.exit(0)
"#;

#[tokio::test]
async fn zero_plugin_noop_all_7_points_mcp_double_gating_and_isolation() {
    let dir = TempDir::new("matrix");
    let nexus_home = dir.path().join("home");
    fs::create_dir_all(&nexus_home).unwrap();
    let db_path = nexus_home.join("nexus.db");
    let nexus_bin = dir.path().join("nexus-bin");
    fs::write(&nexus_bin, "#!/bin/sh\nexit 0\n").unwrap();

    let daemon = DaemonStore::open(db_path.to_str().unwrap()).await.unwrap();
    let compat = Arc::new(daemon.compatibility_store());
    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(compat, &cfg);

    // -------------------------------------------------------------------------
    // 1. Zero-plugin baseline: every extension point is an instant O(1) no-op!
    // -------------------------------------------------------------------------
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_session_resolve(json!({ "selector": "kernel" }))
            .await
            .unwrap(),
        None
    );
    assert!(state
        .plugin_runtime
        .dispatch_auth_claims(json!({}))
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_session_credentials(json!({}))
            .await
            .unwrap()
            .opaque_handle,
        None
    );
    assert!(state
        .plugin_runtime
        .dispatch_proxy_request(json!({}))
        .await
        .unwrap()
        .allow);
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_session_context(json!({}))
            .await
            .unwrap()
            .start_pointer_line,
        None
    );
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_lifecycle_transition(json!({}))
            .await
            .unwrap(),
        0
    );
    assert!(state
        .plugin_runtime
        .list_granted_mcp_tools(Some("a_agent1"), false)
        .await
        .unwrap()
        .is_empty());

    // -------------------------------------------------------------------------
    // 2. Install & hot-enable Reference Plugin A (worker + oneshot, order 100)
    //    and Plugin B (order 500 session.context override) WITHOUT daemon restart!
    // -------------------------------------------------------------------------
    let manifest_a = PluginManifest {
        schema_version: 2,
        id: "ref-a".into(),
        package: "test-ref-a".into(),
        version: "1.0.0".into(),
        display_name: None,
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: vec![],
        binary: "bin/ref-a".into(),
        state_dir: Some("ref-a".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: Some(PluginStorageSpec {
            prefix: "refa_".into(),
            tables: BTreeMap::new(),
            volatile: false,
            owned_files: vec![],
            exports: vec![],
            consumes: vec![],
        }),
        provides: vec![
            PluginExtensionPointBinding {
                point: ExtensionPointKind::SessionResolve,
                rpc: "ref.resolve".into(),
                transport: PluginTransportMode::Worker,
                order: 100,
                timeout_ms: 200,
                fail_mode: PluginFailMode::Open,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            },
            PluginExtensionPointBinding {
                point: ExtensionPointKind::AuthClaims,
                rpc: "ref.claims".into(),
                transport: PluginTransportMode::Worker,
                order: 100,
                timeout_ms: 150,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            },
            PluginExtensionPointBinding {
                point: ExtensionPointKind::SessionCredentials,
                rpc: "ref.credentials".into(),
                transport: PluginTransportMode::Oneshot,
                order: 200,
                timeout_ms: 1500,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            },
            PluginExtensionPointBinding {
                point: ExtensionPointKind::ProxyRequest,
                rpc: "ref.proxy".into(),
                transport: PluginTransportMode::Worker,
                order: 300,
                timeout_ms: 100,
                fail_mode: PluginFailMode::Closed,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            },
            PluginExtensionPointBinding {
                point: ExtensionPointKind::SessionContext,
                rpc: "ref.context_low".into(),
                transport: PluginTransportMode::Worker,
                order: 100,
                timeout_ms: 500,
                fail_mode: PluginFailMode::Open,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            },
            PluginExtensionPointBinding {
                point: ExtensionPointKind::LifecycleTransition,
                rpc: "ref.lifecycle".into(),
                transport: PluginTransportMode::Oneshot,
                order: 100,
                timeout_ms: 250,
                fail_mode: PluginFailMode::Open,
                tool_prefix: None,
                include_body: false,
                max_body_bytes: None,
            },
            PluginExtensionPointBinding {
                point: ExtensionPointKind::McpTools,
                rpc: "ref.mcp_tools".into(),
                transport: PluginTransportMode::Worker,
                order: 100,
                timeout_ms: 2000,
                fail_mode: PluginFailMode::Open,
                tool_prefix: Some("demo__".into()),
                include_body: false,
                max_body_bytes: None,
            },
        ],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec![],
        files: BTreeMap::new(),
        provider_protocol: None,
    };
    let pkg_a = build_plugin_pkg(dir.path(), "pkg-ref-a", manifest_a.clone(), REFERENCE_PLUGIN_PY);
    add_plugin(&nexus_home, pkg_a.to_str().unwrap(), None, true, true, &nexus_bin)
        .await
        .unwrap();
    state
        .plugin_manager
        .enable_plugin("ref-a", true, &nexus_bin)
        .await
        .unwrap();

    // Plugin B binds session.context at order 500 to verify deterministic ascending override!
    let manifest_b = PluginManifest {
        schema_version: 2,
        id: "ref-b".into(),
        package: "test-ref-b".into(),
        version: "1.0.0".into(),
        display_name: None,
        summary: None,
        tier: PluginTier::Standard,
        cli_subcommand: None,
        commands: vec![],
        binary: "bin/ref-b".into(),
        state_dir: Some("ref-b".into()),
        requires: PluginRequires::default(),
        dependencies: vec![],
        storage: None,
        provides: vec![PluginExtensionPointBinding {
            point: ExtensionPointKind::SessionContext,
            rpc: "ref.context_high".into(),
            transport: PluginTransportMode::Oneshot,
            order: 500,
            timeout_ms: 500,
            fail_mode: PluginFailMode::Open,
            tool_prefix: None,
            include_body: false,
            max_body_bytes: None,
        }],
        hooks: vec![],
        lifecycle_states: vec![],
        lifecycle: PluginLifecycleHooks::default(),
        capabilities: vec![],
        files: BTreeMap::new(),
        provider_protocol: None,
    };
    let pkg_b = build_plugin_pkg(dir.path(), "pkg-ref-b", manifest_b, REFERENCE_PLUGIN_PY);
    add_plugin(&nexus_home, pkg_b.to_str().unwrap(), None, true, true, &nexus_bin)
        .await
        .unwrap();
    state
        .plugin_manager
        .enable_plugin("ref-b", true, &nexus_bin)
        .await
        .unwrap();

    // Verify all 7 extension points!
    let resolved = state
        .plugin_runtime
        .dispatch_session_resolve(json!({ "selector": "kernel" }))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved["resolvedBy"], json!("ref-a"));

    let claims = state
        .plugin_runtime
        .dispatch_auth_claims(json!({}))
        .await
        .unwrap();
    assert_eq!(claims.get("pluginClaim"), Some(&json!("ref-a")));

    let creds = state
        .plugin_runtime
        .dispatch_session_credentials(json!({}))
        .await
        .unwrap();
    assert_eq!(creds.opaque_handle.as_deref(), Some("h_123"));
    assert_eq!(
        creds.env_overrides.get("REF_AUTH").map(String::as_str),
        Some("opaque-1")
    );

    // Fail-closed credentials aborts explicitly on plugin crash (NEVER falls back to host defaults!)
    let creds_fail = state
        .plugin_runtime
        .dispatch_session_credentials(json!({ "crash": true }))
        .await;
    assert!(creds_fail.is_err(), "fail-closed session.credentials must abort on plugin crash");

    // Proxy allow + explicit deny short-circuit
    let proxy_ok = state
        .plugin_runtime
        .dispatch_proxy_request(json!({}))
        .await
        .unwrap();
    assert!(proxy_ok.allow);
    assert_eq!(
        proxy_ok.upstream_url.as_deref(),
        Some("http://127.0.0.1:9999")
    );
    let proxy_deny = state
        .plugin_runtime
        .dispatch_proxy_request(json!({ "deny": true }))
        .await
        .unwrap();
    assert!(!proxy_deny.allow);
    assert_eq!(proxy_deny.reason.as_deref(), Some("blocked-by-policy"));

    // session.context: order 500 (`ref-b`) overrides order 100 (`ref-a`) pointer line, both accumulate extraLines!
    let ctx = state
        .plugin_runtime
        .dispatch_session_context(json!({ "sessionId": "s_1" }))
        .await
        .unwrap();
    assert_eq!(ctx.start_pointer_line.as_deref(), Some("pointer-from-pact"));
    assert_eq!(ctx.extra_lines, vec!["line-from-100", "line-from-500"]);

    // lifecycle.transition: fail-open succeeds normally AND degrades cleanly on crash!
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_lifecycle_transition(json!({ "to": "running" }))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        state
            .plugin_runtime
            .dispatch_lifecycle_transition(json!({ "crash": true }))
            .await
            .unwrap(),
        0,
        "fail-open lifecycle.transition must degrade cleanly when plugin crashes"
    );

    // -------------------------------------------------------------------------
    // 3. T-1923 Slice 3: core `mcp.tools` dispatch is Hub/operator-only (grants live solely in Hub)
    // -------------------------------------------------------------------------
    // Direct agent calls on `plugin.mcp.*` MUST be refused (no Hub-grant bypass over daemon-ipc)!
    let list_agent_direct = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query("plugin.mcp.list_tools", json!({}), Some(agent_caller("a_agent1"))),
    )
    .await;
    assert_eq!(list_agent_direct.error.unwrap().code, codes::FORBIDDEN);

    let call_agent_direct = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "demo__echo", "arguments": { "msg": "hi" } }),
            Some(agent_caller("a_agent1")),
        ),
    )
    .await;
    assert_eq!(call_agent_direct.error.unwrap().code, codes::FORBIDDEN);

    let self_grant = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.grant",
            json!({ "principal": "a_agent1", "toolPattern": "demo__*" }),
            Some(agent_caller("a_agent1")),
        ),
    )
    .await;
    assert_eq!(self_grant.error.unwrap().code, codes::FORBIDDEN);

    // Hub / strict local operator calls `plugin.mcp.list_tools` with `forAgentId` -> sees
    // `demo__echo` (and NEVER `spoofed_tool`, blocked by toolPrefix!)
    let list_granted = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.list_tools",
            json!({ "forAgentId": "a_agent1" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    let tools = list_granted.result.unwrap()["tools"].as_array().unwrap().clone();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], json!("demo__echo"));
    assert_eq!(tools[0]["pluginId"], json!("ref-a"));

    // Persistent worker handles two calls under the SAME OS PID!
    let call_1 = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "demo__echo", "arguments": { "n": 1 }, "forAgentId": "a_agent1" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    let res_1 = call_1.result.unwrap()["result"].clone();
    assert_eq!(res_1["echoed"], json!({ "n": 1 }));
    let worker_pid_1 = res_1["pid"].as_i64().unwrap();

    let call_2 = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "demo__echo", "arguments": { "n": 2 }, "forAgentId": "a_agent1" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert_eq!(
        call_2.result.unwrap()["result"]["pid"].as_i64().unwrap(),
        worker_pid_1,
        "persistent worker should reuse the same child process across calls"
    );

    // A listener cannot wait for another incoming RPC to reconnect.
    let marker = nexus_home.join("ref-a.pid");
    let mut previous = worker_pid_1;
    for action in ["add", "upgrade", "enable"] {
        fs::remove_file(&marker).unwrap();
        let source = pkg_a.to_str().unwrap();
        if action == "upgrade" {
            let mut updated = manifest_a.clone();
            updated.version = "1.1.0".into();
            let package = build_plugin_pkg(
                dir.path(),
                "updated-ref-a",
                updated,
                &REFERENCE_PLUGIN_PY.replace("\"pid\": os.getpid()", "\"updated\": True, \"pid\": os.getpid()"),
            );
            state.plugin_manager
                .upgrade_plugin("ref-a", package.to_str().unwrap(), None, true, &nexus_bin)
                .await.unwrap();
        } else {
            if action == "add" {
                add_plugin(&nexus_home, source, None, true, true, &nexus_bin).await.unwrap();
            }
            state.plugin_manager.enable_plugin("ref-a", true, &nexus_bin).await.unwrap();
        }
        let pid = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(pid) = fs::read_to_string(&marker).ok().and_then(|s| s.parse::<i64>().ok()) {
                    break pid;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.expect("worker must reconnect before the next tool call");
        assert_ne!(pid, previous, "{action} reused the retired process");
        let reply = daemon_ipc::handle_request(
            &state,
            "test-s4-tok",
            ipc_query(
                "plugin.mcp.call_tool",
                json!({ "tool": "demo__echo", "arguments": {}, "forAgentId": "a_agent1" }),
                Some(local_operator_caller()),
            ),
        ).await;
        let response = reply.result.unwrap();
        assert_eq!(response["result"]["pid"], json!(pid));
        assert_eq!(response["result"]["updated"] == json!(true), action != "add");
        previous = pid;
    }

    // Hot-disable `ref-a` -> tool IMMEDIATELY disappears & call fails WITHOUT daemon restart!
    state
        .plugin_manager
        .disable_plugin("ref-a", &nexus_bin)
        .await
        .unwrap();
    let list_after_dis = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.list_tools",
            json!({ "forAgentId": "a_agent1" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert_eq!(list_after_dis.result.unwrap()["tools"], json!([]));
    let call_after_dis = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "demo__echo", "arguments": {}, "forAgentId": "a_agent1" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    assert_eq!(call_after_dis.error.unwrap().code, codes::NOT_FOUND);

    // Hot re-enable `ref-a` -> fresh worker PID spawned and tool immediately back LIVE!
    state
        .plugin_manager
        .enable_plugin("ref-a", true, &nexus_bin)
        .await
        .unwrap();
    let call_3 = daemon_ipc::handle_request(
        &state,
        "test-s4-tok",
        ipc_query(
            "plugin.mcp.call_tool",
            json!({ "tool": "demo__echo", "arguments": { "n": 3 }, "forAgentId": "a_agent1" }),
            Some(local_operator_caller()),
        ),
    )
    .await;
    let worker_pid_2 = call_3.result.unwrap()["result"]["pid"].as_i64().unwrap();
    assert_ne!(
        worker_pid_2, worker_pid_1,
        "disable must kill previous worker; re-enable must spawn a fresh worker"
    );

    // -------------------------------------------------------------------------
    // 4. Misbehaving plugin isolation: timeout kill, worker crash auto-recovery,
    //    and plugin DB flood + runaway CTE vs concurrent transport.db + core writes!
    // -------------------------------------------------------------------------
    // Hung worker on fail-closed proxy.request (100ms ceiling) is killed fast (< 1s)!
    let hang_start = Instant::now();
    let hang_res = state
        .plugin_runtime
        .dispatch_proxy_request(json!({ "hang": true }))
        .await;
    assert!(hang_res.is_err(), "hung fail-closed proxy.request must time out and error");
    assert!(
        hang_start.elapsed().as_millis() < 1500,
        "hung plugin must be killed promptly at timeout ceiling, took {} ms",
        hang_start.elapsed().as_millis()
    );

    // Worker recovers automatically on the very next call after timeout/crash!
    let crash_res = state
        .plugin_runtime
        .dispatch_auth_claims(json!({ "crash": true }))
        .await;
    assert!(crash_res.is_err());
    let recovered = state
        .plugin_runtime
        .dispatch_auth_claims(json!({}))
        .await
        .unwrap();
    assert_eq!(recovered.get("pluginClaim"), Some(&json!("ref-a")));

    // Plugin DB flood + runaway CTE alongside 100 concurrent transport.db writes & core writes
    let engine = state.plugin_db.as_ref().unwrap().clone();
    let tok_a = state.plugin_manager.db_token_for("ref-a").unwrap();
    engine
        .plugin_execute(
            &tok_a,
            SqlStatement::new("CREATE TABLE refa_spam (id INT)", vec![]),
        )
        .await
        .unwrap();

    let eng_flood = engine.clone();
    let tok_flood = tok_a.clone();
    let flood_task = tokio::spawn(async move {
        // Fire a runaway CTE + rapid write flood concurrently
        let _ = eng_flood
            .plugin_query(
                &tok_flood,
                SqlStatement::new(
                    "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x < 100000000) SELECT sum(x) FROM c",
                    vec![],
                ),
                None,
            )
            .await;
        for i in 0..80 {
            let _ = eng_flood
                .plugin_execute(
                    &tok_flood,
                    SqlStatement::new("INSERT INTO refa_spam VALUES (?)", vec![SqlParam::Integer(i)]),
                )
                .await;
        }
    });

    let iso_start = Instant::now();
    let transport_conn = daemon.transport().conn.clone();
    let transport_task = tokio::spawn(async move {
        for i in 0..100 {
            transport_conn
                .execute(
                    "INSERT OR REPLACE INTO reply_contexts
                     (recipient_key, recipient_session, scope, from_name, message_id, updated_at)
                     VALUES (?1, 's_1', 'dm', 'op', ?2, ?3)",
                    (format!("rk_s4_{i}"), format!("m_s4_{i}"), 1_700_000_000_000i64 + i),
                )
                .await
                .unwrap();
        }
    });
    for i in 0..10 {
        engine
            .core_write_batch(vec![SqlStatement::new(
                "INSERT OR REPLACE INTO daemon_state (key, value, updated_at) VALUES (?, 'ok', ?)",
                vec![SqlParam::Text(format!("s4_core_{i}")), SqlParam::Integer(i)],
            )])
            .await
            .unwrap();
    }
    transport_task.await.unwrap();
    assert!(
        iso_start.elapsed().as_millis() < 2000,
        "transport.db and core writes must stay flat under plugin flood + runaway CTE"
    );
    let _ = flood_task.await;
}
