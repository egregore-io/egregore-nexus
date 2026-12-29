//! T-1923 Slice 2 tests: One MCP server — plugins register tools into the Hub with
//! `pluginId` / `pluginDisplayName`, Hub grants govern plugin tools on both `tools/list` and
//! `tools/call`, and `tools.notify_changed` over `hub.sock` broadcasts
//! `notifications/tools/list_changed` to live MCP sessions.

#![cfg(unix)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::watch;
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::grants::{GrantEffect, SetGrantRequest};
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::ipc::{call_hub_ipc_socket, serve_hub_ipc_socket, DEFAULT_HUB_IPC_TIMEOUT};
use nexus_mcp_hub::tokens::IssueTokenRequest;
use nexus_mcp_hub::types::{
    CallerOrigin, HubError, PluginRegisteredTool, PluginToolsBridge, ProviderKind,
    ToolCallOutcome, ToolEffect, ToolSpec, VerifiedCaller, DEFAULT_TOOL_TIMEOUT_MS,
};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

struct FakePactMemoryPluginBridge {
    calls: Arc<Mutex<Vec<(String, String)>>>,
}

impl FakePactMemoryPluginBridge {
    fn new() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn tools() -> Vec<PluginRegisteredTool> {
        let make = |id: &str, desc: &str| PluginRegisteredTool {
            plugin_id: "pact-memory".into(),
            plugin_display_name: Some("PACT Memory".into()),
            tool: ToolSpec {
                id: id.into(),
                wire_name: format!("memory__{id}"),
                provider_id: "memory".into(),
                title: None,
                description: desc.into(),
                input_schema: json!({
                    "type": "object",
                    "properties": { "query": { "type": "string" } }
                }),
                output_schema: None,
                effect: ToolEffect::Read,
                annotations: None,
                resource_scope: Some(format!("mcp:memory/{id}")),
                timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            },
        };
        vec![
            make("search", "Search PACT memory"),
            make("get", "Fetch a PACT memory record"),
        ]
    }
}

#[async_trait]
impl PluginToolsBridge for FakePactMemoryPluginBridge {
    async fn list_granted_plugin_tools(
        &self,
        _caller: &VerifiedCaller,
    ) -> Result<Vec<ToolSpec>, HubError> {
        Ok(Self::tools().into_iter().map(|e| e.tool).collect())
    }

    async fn call_granted_plugin_tool(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: Value,
    ) -> Result<ToolCallOutcome, HubError> {
        self.calls
            .lock()
            .unwrap()
            .push((caller.agent_id.clone(), wire_name.to_string()));
        Ok(ToolCallOutcome::ok_json(json!({
            "callerAgentId": caller.agent_id,
            "tool": wire_name,
            "arguments": arguments,
        })))
    }

    async fn list_all_plugin_tools_catalog(&self) -> Result<Vec<PluginRegisteredTool>, HubError> {
        Ok(Self::tools())
    }
}

async fn send_mcp(
    hub: &Arc<McpHub>,
    bearer: &str,
    session_id: Option<&str>,
    body: Value,
) -> (StatusCode, Option<String>, Value) {
    let mut b = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header("authorization", format!("Bearer {bearer}"))
        .header("content-type", "application/json");
    if let Some(sid) = session_id {
        b = b.header(MCP_SESSION_HEADER, sid);
    }
    let req = b
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let resp = hub.router().oneshot(req).await.unwrap();
    let status = resp.status();
    let new_sid = resp
        .headers()
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, new_sid, json)
}

#[tokio::test]
async fn plugin_tools_expose_plugin_metadata_and_enforce_hub_grants() {
    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    let hub = McpHub::with_components(
        "desk",
        "admin-secret",
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");

    let bridge = Arc::new(FakePactMemoryPluginBridge::new());
    let calls = Arc::clone(&bridge.calls);
    hub.set_plugin_tools_bridge(Some(bridge));

    // 1. `/providers` summary includes plugin-registered tools with `kind: Plugin` + metadata.
    let summaries = hub.provider_summaries().await;
    let mem = summaries
        .iter()
        .find(|p| p.id == "memory")
        .expect("plugin-registered memory provider must appear in provider_summaries");
    assert_eq!(mem.kind, ProviderKind::Plugin);
    assert_eq!(mem.plugin_id.as_deref(), Some("pact-memory"));
    assert_eq!(mem.plugin_display_name.as_deref(), Some("PACT Memory"));
    assert_eq!(mem.display_name, "PACT Memory");
    assert!(mem.online);
    assert_eq!(mem.tool_count, 2);

    // 2. `effective_grants_for` includes plugin-grouped entry with `source: "plugin"`.
    let eff = hub
        .effective_grants_for("a_vector", CallerOrigin::Local)
        .await
        .expect("effective grants");
    let mem_eff = eff
        .providers
        .iter()
        .find(|p| p.provider_id == "memory")
        .expect("memory plugin must appear in effective_grants_for");
    assert_eq!(mem_eff.source.as_deref(), Some("plugin"));
    assert_eq!(mem_eff.plugin_id.as_deref(), Some("pact-memory"));
    assert_eq!(mem_eff.plugin_display_name.as_deref(), Some("PACT Memory"));
    assert_eq!(mem_eff.tools.len(), 2);
    assert!(mem_eff.tools.iter().all(|t| t.allowed));

    // Issue a local agent token and initialize an MCP session.
    let issued = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_vector".into(),
            session_id: "s_vector".into(),
            incarnation_id: "inc_1".into(),
            name: "vector".into(),
            project: "default".into(),
            role: "agent".into(),
            harness: Some("claude".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let token = issued.token.clone();

    let (st, sid, _) = send_mcp(
        &hub,
        &token,
        None,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "1.0" }
            }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let sid = sid.expect("mcp-session-id");

    // 3. Initially both `memory__search` and `memory__get` are visible & callable.
    let (st, _, list1) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names1: Vec<&str> = list1["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names1.contains(&"memory__search"), "{names1:?}");
    assert!(names1.contains(&"memory__get"), "{names1:?}");

    let (st, _, call1) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "hub" } }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(call1["error"].is_null(), "{call1}");
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert_eq!(calls.lock().unwrap()[0], ("a_vector".into(), "memory__search".into()));

    // 4. Deny `memory/search` in Hub grants -> hidden in `tools/list` AND blocked BEFORE bridge!
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_vector".into(),
            target: "memory/search".into(),
            effect: GrantEffect::Deny,
            actor: "operator:owner".into(),
                origin_scope: None,
            note: Some("slice2-test".into()),
            expected_revision: None,
        })
        .unwrap();

    let (_, _, list2) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
    )
    .await;
    let names2: Vec<&str> = list2["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!names2.contains(&"memory__search"), "denied plugin tool must be hidden");
    assert!(names2.contains(&"memory__get"), "sibling plugin tool remains visible");

    let (_, _, denied_call) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "blocked" } }
        }),
    )
    .await;
    assert!(
        !denied_call["error"].is_null(),
        "denied plugin tool call must fail closed: {denied_call}"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        1,
        "denied call must never reach plugin bridge"
    );

    // Sibling `memory__get` still executes cleanly.
    let (_, _, ok_call) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "memory__get", "arguments": { "query": "ok" } }
        }),
    )
    .await;
    assert!(ok_call["error"].is_null(), "{ok_call}");
    assert_eq!(calls.lock().unwrap().len(), 2);

    // 5. `tools.notify_changed` over `hub.sock` broadcasts `notifications/tools/list_changed`.
    let tmp = tempfile::Builder::new().prefix("s2-").tempdir_in("/tmp").unwrap();
    let sock = tmp.path().join("hub.sock");
    let (sd_tx, sd_rx) = watch::channel(false);
    let hub_for_ipc = Arc::clone(&hub);
    let sock_for_srv = sock.clone();
    let ipc_task = tokio::spawn(async move {
        let _ = serve_hub_ipc_socket(hub_for_ipc, sock_for_srv, sd_rx).await;
    });
    for _ in 0..50 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mut sub = hub
        .sessions()
        .subscribe(&sid, &issued.caller)
        .expect("subscribe to open MCP session");

    let res = call_hub_ipc_socket(&sock, "tools.notify_changed", json!({}), DEFAULT_HUB_IPC_TIMEOUT)
        .await
        .unwrap()
        .expect("tools.notify_changed response");
    assert_eq!(res["ok"], json!(true));
    assert_eq!(res["notifiedSessions"], json!(1));

    let msg = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .expect("timely SSE notification")
        .expect("notification payload");
    assert_eq!(msg["method"], json!("notifications/tools/list_changed"));

    let _ = sd_tx.send(true);
    let _ = ipc_task.await;
}

struct ToggleableMemoryPluginBridge {
    enabled: Arc<AtomicBool>,
    calls: Arc<Mutex<Vec<(String, String)>>>,
}

#[async_trait]
impl PluginToolsBridge for ToggleableMemoryPluginBridge {
    async fn list_granted_plugin_tools(
        &self,
        _caller: &VerifiedCaller,
    ) -> Result<Vec<ToolSpec>, HubError> {
        if !self.enabled.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        Ok(FakePactMemoryPluginBridge::tools()
            .into_iter()
            .map(|e| e.tool)
            .collect())
    }

    async fn call_granted_plugin_tool(
        &self,
        caller: &VerifiedCaller,
        wire_name: &str,
        arguments: Value,
    ) -> Result<ToolCallOutcome, HubError> {
        self.calls
            .lock()
            .unwrap()
            .push((caller.agent_id.clone(), wire_name.to_string()));
        Ok(ToolCallOutcome::ok_json(json!({
            "source": "plugin",
            "callerAgentId": caller.agent_id,
            "tool": wire_name,
            "arguments": arguments,
        })))
    }

    async fn list_all_plugin_tools_catalog(&self) -> Result<Vec<PluginRegisteredTool>, HubError> {
        if !self.enabled.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        Ok(FakePactMemoryPluginBridge::tools())
    }
}

#[tokio::test]
async fn disabled_memory_plugin_keeps_legacy_dynamic_provider_and_atomic_handoff_prevents_duplicates()
{
    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    let hub = McpHub::with_components(
        "test-node",
        "admin-secret",
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");

    let plugin_enabled = Arc::new(AtomicBool::new(false));
    let plugin_calls = Arc::new(Mutex::new(Vec::new()));
    hub.set_plugin_tools_bridge(Some(Arc::new(ToggleableMemoryPluginBridge {
        enabled: Arc::clone(&plugin_enabled),
        calls: Arc::clone(&plugin_calls),
    })));

    // Register legacy standalone `memory` dynamic provider (`nexus-pact-memory-mcp.service`).
    let reg = hub
        .register_dynamic_provider(nexus_mcp_hub::dynamic::RegisterDynamicProviderRequest {
            provider_id: "memory".into(),
            display_name: "Legacy PACT Memory Service".into(),
            version: Some("0.1.0".into()),
            lease_ttl_sec: Some(60),
            invoke: nexus_mcp_hub::dynamic::DynamicInvokeTransport::Pull,
            tools: vec![
                nexus_mcp_hub::dynamic::DynamicToolDecl {
                    id: "search".into(),
                    title: None,
                    description: "Legacy memory search".into(),
                    input_schema: json!({ "type": "object" }),
                    output_schema: None,
                    effect: ToolEffect::Read,
                    annotations: None,
                    resource_scope: Some("mcp:memory/search".into()),
                    timeout_ms: Some(2000),
                },
                nexus_mcp_hub::dynamic::DynamicToolDecl {
                    id: "get".into(),
                    title: None,
                    description: "Legacy memory get".into(),
                    input_schema: json!({ "type": "object" }),
                    output_schema: None,
                    effect: ToolEffect::Read,
                    annotations: None,
                    resource_scope: Some("mcp:memory/get".into()),
                    timeout_ms: Some(2000),
                },
            ],
            if_vacant: false,
        })
        .expect("register legacy dynamic memory provider");

    let issued = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_vector".into(),
            session_id: "s_vector".into(),
            incarnation_id: "inc_1".into(),
            name: "vector".into(),
            project: "egregore".into(),
            role: "builder".into(),
            harness: Some("agy".into()),
            client_key: Some("ck_vector".into()),
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let token = issued.token.clone();

    let (st, sid_opt, _) = send_mcp(
        &hub,
        &token,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let sid = sid_opt.expect("mcp-session-id");

    // Phase 1: memory plugin is DISABLED -> legacy dynamic service stays active and tools are listed!
    let (st, _, list_disabled) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names_disabled: Vec<&str> = list_disabled["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert_eq!(
        names_disabled
            .iter()
            .filter(|&&n| n == "memory__search")
            .count(),
        1,
        "legacy memory__search must be listed when plugin is disabled: {names_disabled:?}"
    );
    assert_eq!(
        names_disabled.iter().filter(|&&n| n == "memory__get").count(),
        1,
        "legacy memory__get must be listed when plugin is disabled: {names_disabled:?}"
    );
    let summaries_disabled = hub.provider_summaries().await;
    let mem_disabled: Vec<_> = summaries_disabled
        .iter()
        .filter(|p| p.id == "memory")
        .collect();
    assert_eq!(mem_disabled.len(), 1);
    assert_eq!(mem_disabled[0].kind, ProviderKind::Dynamic);
    assert_eq!(mem_disabled[0].plugin_id, None);
    let eff_disabled = hub
        .effective_grants_for("a_vector", CallerOrigin::Local)
        .await
        .unwrap();
    let eff_mem_disabled: Vec<_> = eff_disabled
        .providers
        .iter()
        .filter(|p| p.provider_id == "memory")
        .collect();
    assert_eq!(eff_mem_disabled.len(), 1);
    assert_eq!(eff_mem_disabled[0].source.as_deref(), Some("dynamic"));

    // Phase 2: handoff window — plugin becomes enabled while legacy dynamic service has not
    // finished stopping yet. Hub MUST immediately serve ONLY the plugin (zero gap, never two).
    plugin_enabled.store(true, Ordering::SeqCst);

    let (st, _, list_handoff) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names_handoff: Vec<&str> = list_handoff["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert_eq!(
        names_handoff
            .iter()
            .filter(|&&n| n == "memory__search")
            .count(),
        1,
        "must never expose duplicate memory__search during handoff: {names_handoff:?}"
    );
    assert_eq!(
        names_handoff.iter().filter(|&&n| n == "memory__get").count(),
        1,
        "must never expose duplicate memory__get during handoff: {names_handoff:?}"
    );
    let summaries_handoff = hub.provider_summaries().await;
    let mem_handoff: Vec<_> = summaries_handoff
        .iter()
        .filter(|p| p.id == "memory")
        .collect();
    assert_eq!(
        mem_handoff.len(),
        1,
        "must never expose two memory providers: {mem_handoff:?}"
    );
    assert_eq!(mem_handoff[0].kind, ProviderKind::Plugin);
    assert_eq!(mem_handoff[0].plugin_id.as_deref(), Some("pact-memory"));

    let eff_handoff = hub
        .effective_grants_for("a_vector", CallerOrigin::Local)
        .await
        .unwrap();
    let eff_mem_handoff: Vec<_> = eff_handoff
        .providers
        .iter()
        .filter(|p| p.provider_id == "memory")
        .collect();
    assert_eq!(eff_mem_handoff.len(), 1);
    assert_eq!(eff_mem_handoff[0].source.as_deref(), Some("plugin"));
    assert_eq!(eff_mem_handoff[0].plugin_id.as_deref(), Some("pact-memory"));

    // Calling memory__search during handoff routes directly to the plugin, never blocking on legacy.
    let (st, _, call_resp) = send_mcp(
        &hub,
        &token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "handoff" } }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(call_resp["error"].is_null(), "{call_resp}");
    assert_eq!(plugin_calls.lock().unwrap().len(), 1);

    // Phase 3: `tools.notify_changed` retires the superseded dynamic provider immediately and
    // broadcasts `notifications/tools/list_changed`; stray legacy re-registration returns 409.
    let tmp = tempfile::Builder::new().prefix("s2h-").tempdir_in("/tmp").unwrap();
    let sock = tmp.path().join("hub.sock");
    let (sd_tx, sd_rx) = watch::channel(false);
    let hub_for_ipc = Arc::clone(&hub);
    let sock_for_srv = sock.clone();
    let ipc_task = tokio::spawn(async move {
        let _ = serve_hub_ipc_socket(hub_for_ipc, sock_for_srv, sd_rx).await;
    });
    for _ in 0..50 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mut sub = hub
        .sessions()
        .subscribe(&sid, &issued.caller)
        .expect("subscribe");
    let notify = call_hub_ipc_socket(
        &sock,
        "tools.notify_changed",
        json!({ "supersededProviderIds": ["memory"] }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .expect("tools.notify_changed");
    assert_eq!(notify["ok"], json!(true));
    assert_eq!(notify["retiredDynamicProviders"], json!(["memory"]));
    assert!(
        hub.get_dynamic_provider("memory").is_none(),
        "superseded legacy dynamic provider must be unregistered on handoff"
    );
    let _ = reg.registration_id;
    let msg = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .expect("timely SSE")
        .expect("payload");
    assert_eq!(msg["method"], json!("notifications/tools/list_changed"));

    // A stray restarting legacy service attempting POST /providers/register for "memory" is refused!
    let app = nexus_mcp_hub::http::build_router(Arc::clone(&hub));
    let req = Request::builder()
        .method(Method::POST)
        .uri("/providers/register")
        .header("content-type", "application/json")
        .header("authorization", "Bearer admin-secret")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "providerId": "memory",
                "displayName": "Stray Legacy Service",
                "tools": [{
                    "id": "search",
                    "description": "Stray",
                    "inputSchema": { "type": "object" },
                    "effect": "read"
                }]
            }))
            .unwrap(),
        ))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::CONFLICT,
        "Hub must refuse dynamic re-registration for provider already owned by enabled plugin"
    );

    let _ = sd_tx.send(true);
    let _ = ipc_task.await;
}

/// Regression gate for P1 `-32015`: `LiveBrokerClient::operator_query` MUST include
/// `caller.sessionId == "local-operator"` (and `runtimeId == "local-operator"`) so core's
/// strict local-operator check admits `plugin.mcp.list_tools` and `plugin.mcp.call_tool`.
#[tokio::test]
async fn live_broker_operator_query_passes_strict_local_operator_for_plugin_tools() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    let tmp = tempfile::Builder::new()
        .prefix("hb-op-")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp.path().join("home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let sock_path = nexus_home.join("daemon-ipc.sock");
    let expected_token = "tok-strict-op-check";
    std::fs::write(
        nexus_home.join("daemon-ipc-endpoint.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "path": sock_path.to_string_lossy(),
            "token": expected_token,
        }))
        .unwrap(),
    )
    .unwrap();

    let listener = UnixListener::bind(&sock_path).expect("bind daemon-ipc.sock");
    let seen_calls: Arc<Mutex<Vec<(String, Value, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = Arc::clone(&seen_calls);
    let (sd_tx, mut sd_rx) = watch::channel(false);

    let srv = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = sd_rx.changed() => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { break };
                    let seen_inner = Arc::clone(&seen_clone);
                    tokio::spawn(async move {
                        let mut len_buf = [0u8; 4];
                        if stream.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut body = vec![0u8; len];
                        if stream.read_exact(&mut body).await.is_err() {
                            return;
                        }
                        let req: Value = serde_json::from_slice(&body).unwrap();
                        assert_eq!(req["token"].as_str(), Some(expected_token));
                        let req_id = req["requestId"].as_str().unwrap_or("r").to_string();
                        let method = req["call"]["method"].as_str().unwrap_or("").to_string();
                        let params = req["call"]["params"].clone();
                        let caller = req["caller"].clone();

                        // Mirror `daemon_ipc.rs:is_local_operator` + `plugin_mcp.rs:is_strict_local_operator`!
                        let strict_local_op = caller.get("deviceAuthority").is_none_or(Value::is_null)
                            && caller.get("sessionId").and_then(Value::as_str) == Some("local-operator")
                            && matches!(
                                caller.get("runtimeId").and_then(Value::as_str),
                                None | Some("local-operator")
                            )
                            && caller.get("clientKey").is_none_or(Value::is_null)
                            && caller.get("agentId").is_none_or(Value::is_null)
                            && caller.get("kind").and_then(Value::as_str) == Some("human")
                            && caller.get("locality").and_then(Value::as_str) == Some("local")
                            && caller.get("tier").and_then(Value::as_str) == Some("admin");

                        seen_inner.lock().unwrap().push((method.clone(), caller, params.clone()));

                        let resp = if !strict_local_op {
                            json!({
                                "version": 1,
                                "requestId": req_id,
                                "error": {
                                    "code": -32015,
                                    "message": "plugin.mcp.* requires MCP Hub or local operator authority"
                                }
                            })
                        } else if method == "plugin.mcp.list_tools" {
                            json!({
                                "version": 1,
                                "requestId": req_id,
                                "result": {
                                    "tools": [{
                                        "name": "demo__echo",
                                        "description": "Echo via plugin",
                                        "inputSchema": { "type": "object" },
                                        "pluginId": "ref-demo",
                                        "pluginDisplayName": "Ref Demo",
                                        "effect": "read"
                                    }]
                                }
                            })
                        } else if method == "plugin.mcp.call_tool" {
                            json!({
                                "version": 1,
                                "requestId": req_id,
                                "result": {
                                    "result": {
                                        "echoed": params["arguments"],
                                        "attestedAgent": params["forAgentId"]
                                    }
                                }
                            })
                        } else {
                            json!({
                                "version": 1,
                                "requestId": req_id,
                                "error": { "code": -32601, "message": "unknown method" }
                            })
                        };

                        let bytes = serde_json::to_vec(&resp).unwrap();
                        let _ = stream.write_all(&(bytes.len() as u32).to_be_bytes()).await;
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.flush().await;
                    });
                }
            }
        }
    });

    let live = Arc::new(nexus_mcp_hub::live_broker::LiveBrokerClient::new(
        nexus_home.clone(),
    ));
    let hub = McpHub::with_components(
        "test-node",
        "admin-secret",
        Arc::clone(&live) as Arc<dyn BrokerClient>,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");
    hub.set_plugin_tools_bridge(Some(live as Arc<dyn PluginToolsBridge>));

    let issued = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_alpha".into(),
            session_id: "s_alpha".into(),
            incarnation_id: "inc_1".into(),
            name: "alpha".into(),
            project: "default".into(),
            role: "agent".into(),
            harness: Some("claude".into()),
            client_key: Some("ck_alpha".into()),
            tier: None,
            tier_version: None,
        })
        .unwrap();

    let (st, sid, _) = send_mcp(
        &hub,
        &issued.token,
        None,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let sid = sid.expect("session id");

    // 1. tools/list over /mcp -> plugin.mcp.list_tools succeeds (no -32015) and returns demo__echo.
    let (st, _, list_resp) = send_mcp(
        &hub,
        &issued.token,
        Some(&sid),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(
        names.contains(&"demo__echo"),
        "expected demo__echo from plugin.mcp.list_tools, got: {names:?}"
    );

    // 2. tools/call over /mcp -> plugin.mcp.call_tool succeeds with Hub-attested forAgentId.
    let (st, _, call_resp) = send_mcp(
        &hub,
        &issued.token,
        Some(&sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "demo__echo", "arguments": { "ping": "pong" } }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(call_resp["error"].is_null(), "unexpected error: {call_resp}");
    assert_eq!(
        call_resp["result"]["structuredContent"]["echoed"],
        json!({ "ping": "pong" })
    );
    assert_eq!(
        call_resp["result"]["structuredContent"]["attestedAgent"],
        json!("a_alpha")
    );

    // 3. provider_summaries() surfaces the plugin provider cleanly.
    let summaries = hub.provider_summaries().await;
    let demo = summaries
        .iter()
        .find(|p| p.id == "demo")
        .expect("demo plugin provider");
    assert_eq!(demo.kind, ProviderKind::Plugin);
    assert_eq!(demo.plugin_id.as_deref(), Some("ref-demo"));

    // Every daemon IPC call carried canonical local-operator sessionId/runtimeId.
    let recorded = seen_calls.lock().unwrap().clone();
    assert!(recorded.len() >= 3, "expected >=3 daemon IPC calls: {recorded:?}");
    for (method, caller, _) in &recorded {
        assert_eq!(
            caller["sessionId"],
            json!("local-operator"),
            "{method} missing local-operator sessionId: {caller}"
        );
        assert_eq!(
            caller["runtimeId"],
            json!("local-operator"),
            "{method} missing local-operator runtimeId: {caller}"
        );
    }

    let _ = sd_tx.send(true);
    let _ = srv.await;
}

#[test]
fn build_cli_caller_json_never_spoofs_operator_or_serializes_key_file() {
    use nexus_mcp_hub::live_broker::build_cli_caller_json;

    // 1. No agent env -> human local-operator caller.
    let op = build_cli_caller_json(|_| None).expect("operator caller");
    assert_eq!(op["sessionId"], json!("local-operator"));
    assert_eq!(op["kind"], json!("human"));
    assert_eq!(op["tier"], json!("admin"));

    // 2. Agent with NEXUS_CLIENT_KEY and spoofed NEXUS_TIER=admin -> sends agent credential and
    //    tier hint "agent" (daemon verifies authoritative tier), never local-operator.
    let agent = build_cli_caller_json(|k| match k {
        "NEXUS_CLIENT_KEY" => Some("ck_admin_test".into()),
        "NEXUS_AGENT_ID" => Some("a_admin".into()),
        "NEXUS_SESSION_ID" => Some("s_admin".into()),
        "NEXUS_NAME" => Some("alpha".into()),
        "NEXUS_PROJECT" => Some("nexus".into()),
        "NEXUS_TIER" => Some("admin".into()),
        _ => None,
    })
    .expect("agent caller");
    assert_eq!(agent["kind"], json!("agent"));
    assert_eq!(agent["tier"], json!("agent"));
    assert_eq!(agent["clientKey"], json!("ck_admin_test"));
    assert_eq!(agent["agentId"], json!("a_admin"));
    assert_eq!(agent["sessionId"], json!("s_admin"));
    assert_eq!(agent["name"], json!("alpha"));
    assert_eq!(agent["project"], json!("nexus"));
    assert_ne!(agent["sessionId"], json!("local-operator"));

    // 3. NEXUS_SESSION_KEY_FILE alone (without NEXUS_CLIENT_KEY) MUST fail closed and never be
    //    serialized as caller data.
    let tmp = tempfile::Builder::new()
        .prefix("hb-key-")
        .tempdir_in("/tmp")
        .unwrap();
    let seed = [0x42u8; 32];
    let seed_hex = hex::encode(seed);
    let key_file = tmp.path().join("session.key");
    std::fs::write(&key_file, format!("{seed_hex}\n")).unwrap();
    let key_file_str = key_file.to_string_lossy().to_string();
    let err = build_cli_caller_json(|k| match k {
        "NEXUS_SESSION_KEY_FILE" => Some(key_file_str.clone()),
        "NEXUS_TIER" => Some("admin".into()),
        _ => None,
    })
    .expect_err("key file alone must never become clientKey");
    assert!(err.to_string().contains("NEXUS_CLIENT_KEY"));

    // 4. Agent env without credential fails closed.
    let err = build_cli_caller_json(|k| match k {
        "NEXUS_AGENT_ID" => Some("a_missing_key".into()),
        "NEXUS_TIER" => Some("admin".into()),
        _ => None,
    })
    .expect_err("missing credential must fail closed");
    assert!(err.to_string().contains("NEXUS_CLIENT_KEY"));
}

#[tokio::test]
async fn command_with_caller_and_key_file_signs_detached_ed25519_proof_without_leaking_seed() {
    use ed25519_dalek::{Signature, SigningKey, Verifier};
    use nexus_mcp_hub::live_broker::{build_cli_caller_json, LiveBrokerClient};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    let tmp = tempfile::Builder::new()
        .prefix("hb-proof-")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp.path().join("home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let sock_path = nexus_home.join("daemon-ipc.sock");
    let expected_token = "tok-proof-check";
    let expected_boot_id = "boot-proof-123";
    std::fs::write(
        nexus_home.join("daemon-ipc-endpoint.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "path": sock_path.to_string_lossy(),
            "token": expected_token,
            "daemonBootId": expected_boot_id,
        }))
        .unwrap(),
    )
    .unwrap();

    let seed = [0x24u8; 32];
    let seed_hex = hex::encode(seed);
    let verifying_key = SigningKey::from_bytes(&seed).verifying_key();
    let key_file = tmp.path().join("s_admin.key");
    std::fs::write(&key_file, format!("{seed_hex}\n")).unwrap();

    let listener = UnixListener::bind(&sock_path).expect("bind daemon-ipc.sock");
    let captured: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let cap_clone = Arc::clone(&captured);
    let srv = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = u32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.unwrap();
        let req: Value = serde_json::from_slice(&body).unwrap();
        *cap_clone.lock().unwrap() = Some(req.clone());
        let resp = serde_json::to_vec(&json!({
            "version": 1,
            "requestId": req["requestId"],
            "result": { "ok": true }
        }))
        .unwrap();
        stream.write_all(&(resp.len() as u32).to_be_bytes()).await.unwrap();
        stream.write_all(&resp).await.unwrap();
    });

    let caller = build_cli_caller_json(|k| match k {
        "NEXUS_CLIENT_KEY" => Some("ck_admin_proof".into()),
        "NEXUS_AGENT_ID" => Some("a_admin".into()),
        "NEXUS_SESSION_ID" => Some("s_admin".into()),
        "NEXUS_NAME" => Some("alpha".into()),
        "NEXUS_TIER" => Some("admin".into()),
        _ => None,
    })
    .unwrap();
    let res = LiveBrokerClient::command_with_caller_and_key_file(
        &nexus_home,
        caller,
        Some(&key_file),
        "mcp_hub.list",
        json!({}),
    )
    .await
    .expect("signed proof call succeeds");
    assert_eq!(res["ok"], json!(true));
    srv.await.unwrap();

    let req = captured.lock().unwrap().clone().expect("captured request");
    let raw = serde_json::to_string(&req).unwrap();
    assert!(!raw.contains(&seed_hex), "private seed leaked on the wire!");
    assert_eq!(req["caller"]["clientKey"], json!("ck_admin_proof"));
    assert_eq!(req["caller"]["kind"], json!("agent"));
    assert_eq!(req["caller"]["tier"], json!("agent"));
    assert_eq!(req["token"], json!(expected_token));
    assert_eq!(req["call"]["mode"], json!("command"));
    assert_eq!(req["call"]["kind"], json!("mcp_hub.list"));
    assert_eq!(req["call"]["commandId"], req["requestId"]);

    let proof = req.get("keyProof").expect("missing detached keyProof");
    let sig_b64 = proof["signature"].as_str().expect("signature str");
    let ts_ms = proof["tsMs"].as_i64().expect("tsMs i64");
    let request_id = req["requestId"].as_str().expect("requestId str");

    // Verify with exact domain prefix from daemon/session_key_proof.rs.
    let sig_bytes = decode_b64url_nopad(sig_b64);
    let sig = Signature::from_slice(&sig_bytes).expect("64-byte ed25519 signature");
    let mut payload = Vec::new();
    payload.extend_from_slice(b"nexus-session-proof-v1\0");
    payload.extend_from_slice(request_id.as_bytes());
    payload.push(0);
    payload.extend_from_slice(expected_boot_id.as_bytes());
    payload.push(0);
    payload.extend_from_slice(b"ck_admin_proof");
    payload.push(0);
    payload.extend_from_slice(ts_ms.to_string().as_bytes());
    verifying_key
        .verify(&payload, &sig)
        .expect("daemon verifying key must accept keyProof");

    // Malformed key file fails closed.
    let bad_key = tmp.path().join("bad.key");
    std::fs::write(&bad_key, "not-a-hex-seed\n").unwrap();
    let caller2 = build_cli_caller_json(|k| match k {
        "NEXUS_CLIENT_KEY" => Some("ck_admin_proof".into()),
        _ => None,
    })
    .unwrap();
    assert!(
        LiveBrokerClient::command_with_caller_and_key_file(
            &nexus_home,
            caller2,
            Some(&bad_key),
            "mcp_hub.list",
            json!({}),
        )
        .await
        .is_err(),
        "malformed key file must fail closed"
    );
}

#[tokio::test]
async fn cli_grant_subcommands_emit_signed_mcp_hub_daemon_commands() {
    use ed25519_dalek::{Signature, SigningKey, Verifier};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    let tmp = tempfile::Builder::new()
        .prefix("hb-cli-cmd-")
        .tempdir_in("/tmp")
        .unwrap();
    let nexus_home = tmp.path().join("home");
    std::fs::create_dir_all(&nexus_home).unwrap();
    let sock_path = nexus_home.join("daemon-ipc.sock");
    let expected_token = "tok-cli-cmds";
    let expected_boot_id = "boot-cli-cmds";
    std::fs::write(
        nexus_home.join("daemon-ipc-endpoint.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "path": sock_path.to_string_lossy(),
            "token": expected_token,
            "daemonBootId": expected_boot_id,
        }))
        .unwrap(),
    )
    .unwrap();

    let seed = [0x57u8; 32];
    let seed_hex = hex::encode(seed);
    let verifying_key = SigningKey::from_bytes(&seed).verifying_key();
    let key_file = tmp.path().join("s_admin.key");
    std::fs::write(&key_file, format!("{seed_hex}\n")).unwrap();

    let listener = UnixListener::bind(&sock_path).expect("bind daemon-ipc.sock");
    let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    let srv = tokio::spawn(async move {
        for _ in 0..6 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let len = u32::from_be_bytes(len_buf) as usize;
            let mut body = vec![0u8; len];
            stream.read_exact(&mut body).await.unwrap();
            let req: Value = serde_json::from_slice(&body).unwrap();
            cap_clone.lock().unwrap().push(req.clone());
            let resp = serde_json::to_vec(&json!({
                "version": 1,
                "requestId": req["requestId"],
                "result": { "ok": true }
            }))
            .unwrap();
            stream
                .write_all(&(resp.len() as u32).to_be_bytes())
                .await
                .unwrap();
            stream.write_all(&resp).await.unwrap();
        }
    });

    let bin = env!("CARGO_BIN_EXE_nexus-mcp-hub");
    let cases: Vec<(&[&str], &str, Value)> = vec![
        (
            &["grant", "beta", "demo/read"],
            "mcp_hub.grant",
            json!({ "agent": "beta", "target": "demo/read" }),
        ),
        (
            &["revoke", "beta", "demo/write", "--note", "policy"],
            "mcp_hub.revoke",
            json!({ "agent": "beta", "target": "demo/write", "note": "policy" }),
        ),
        (
            &["reset", "beta"],
            "mcp_hub.reset",
            json!({ "agent": "beta" }),
        ),
        (&["list"], "mcp_hub.list", json!({})),
        (
            &["effective", "beta"],
            "mcp_hub.effective",
            json!({ "agent": "beta" }),
        ),
        (
            &["audit", "--limit", "5"],
            "mcp_hub.audit",
            json!({ "limit": 5 }),
        ),
    ];

    for (args, _, _) in &cases {
        let output = tokio::process::Command::new(bin)
            .arg("--json")
            .arg("--nexus-home")
            .arg(&nexus_home)
            .args(*args)
            .env("NEXUS_CLIENT_KEY", "ck_admin_cli")
            .env("NEXUS_SESSION_KEY_FILE", &key_file)
            .env("NEXUS_AGENT_ID", "a_admin_cli")
            .env("NEXUS_SESSION_ID", "s_admin_cli")
            .env("NEXUS_NAME", "alpha")
            .env("NEXUS_TIER", "admin")
            .output()
            .await
            .expect("spawn nexus-mcp-hub");
        assert!(
            output.status.success(),
            "args={args:?} failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    srv.await.unwrap();
    let reqs = captured.lock().unwrap().clone();
    assert_eq!(reqs.len(), cases.len());
    for (req, (_, expected_kind, expected_params)) in reqs.iter().zip(cases.iter()) {
        let raw = serde_json::to_string(req).unwrap();
        assert!(!raw.contains(&seed_hex), "private seed leaked on wire");
        assert!(!raw.contains("mcp.grants."), "obsolete mcp.grants.* emitted");
        assert_eq!(req["call"]["mode"], json!("command"));
        assert_eq!(req["call"]["kind"], json!(expected_kind));
        assert_eq!(req["call"]["params"], *expected_params);
        assert_eq!(req["caller"]["clientKey"], json!("ck_admin_cli"));
        assert_eq!(req["caller"]["kind"], json!("agent"));
        assert_eq!(req["caller"]["tier"], json!("agent"));
        let proof = req.get("keyProof").expect("keyProof required");
        let sig_bytes = decode_b64url_nopad(proof["signature"].as_str().unwrap());
        let sig = Signature::from_slice(&sig_bytes).unwrap();
        let ts_ms = proof["tsMs"].as_i64().unwrap();
        let request_id = req["requestId"].as_str().unwrap();
        let mut payload = Vec::new();
        payload.extend_from_slice(b"nexus-session-proof-v1\0");
        payload.extend_from_slice(request_id.as_bytes());
        payload.push(0);
        payload.extend_from_slice(expected_boot_id.as_bytes());
        payload.push(0);
        payload.extend_from_slice(b"ck_admin_cli");
        payload.push(0);
        payload.extend_from_slice(ts_ms.to_string().as_bytes());
        verifying_key
            .verify(&payload, &sig)
            .expect("valid Ed25519 signature");
    }
}

fn decode_b64url_nopad(input: &str) -> Vec<u8> {
    let val = |b: u8| -> u32 {
        match b {
            b'A'..=b'Z' => u32::from(b - b'A'),
            b'a'..=b'z' => u32::from(b - b'a' + 26),
            b'0'..=b'9' => u32::from(b - b'0' + 52),
            b'-' => 62,
            b'_' => 63,
            _ => panic!("invalid base64url char"),
        }
    };
    let mut out = Vec::new();
    for chunk in input.as_bytes().chunks(4) {
        let a = val(chunk[0]);
        let b = val(chunk[1]);
        out.push(((a << 2) | (b >> 4)) as u8);
        if chunk.len() > 2 {
            let c = val(chunk[2]);
            out.push((((b & 0x0f) << 4) | (c >> 2)) as u8);
            if chunk.len() > 3 {
                let d = val(chunk[3]);
                out.push((((c & 0x03) << 6) | d) as u8);
            }
        }
    }
    out
}
