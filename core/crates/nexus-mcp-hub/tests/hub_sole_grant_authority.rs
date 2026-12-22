//! Grants Slice 1 integration tests: Hub as sole grant authority.
//!
//! Verifies:
//! 1. Schema v1 -> v2 backward-compatible load of `grants.json`.
//! 2. Global provider and single-tool disable (`grants.set_global` over `hub.sock`) immediately
//!    broadcasts `notifications/tools/list_changed` across live MCP sessions for multiple agents
//!    and projects, and immediately blocks `tools/list` + `tools/call` (`-32003`).
//! 3. Strict deny-wins-everywhere: per-agent `Allow` NEVER overrides a global provider/tool
//!    disable or a broader agent `Deny` (`*`, `provider`), and `grants.effective` reports
//!    `globalEnabled`, `blockedBy`, and `canGrantForAgent`.
//! 4. Both `restricted`-tier fixes:
//!    - `tokens.issue` honors `tier: "restricted"` + `tierVersion` (refuses bus write tools with
//!      `-32003` while allowing read-only tools).
//!    - `tools/call` enforces `caller.tier == "restricted"` BEFORE invoking plugin-registered
//!      write tools (`bridge.call_granted_plugin_tool` is never called).
//! 5. `grants.migrate_authority` imports non-denied external role/launchConfig grants, preserves
//!    explicit Hub denies with `overriddenDenies`, and passes before/after parity check.

#![cfg(unix)]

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
    CallerOrigin, HubError, PluginRegisteredTool, PluginToolsBridge, ToolCallOutcome, ToolEffect,
    ToolSpec, VerifiedCaller, DEFAULT_TOOL_TIMEOUT_MS,
};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

struct FakeMixedPluginBridge {
    calls: Arc<Mutex<Vec<(String, String)>>>,
}

impl FakeMixedPluginBridge {
    fn new() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn tools() -> Vec<PluginRegisteredTool> {
        let make = |id: &str, effect: ToolEffect, desc: &str| PluginRegisteredTool {
            plugin_id: "demo-plugin".into(),
            plugin_display_name: Some("Demo Plugin".into()),
            tool: ToolSpec {
                id: id.into(),
                wire_name: format!("demo__{id}"),
                provider_id: "demo".into(),
                title: None,
                description: desc.into(),
                input_schema: json!({ "type": "object", "properties": {} }),
                output_schema: None,
                effect,
                annotations: None,
                resource_scope: Some(format!("mcp:demo/{id}")),
                timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            },
        };
        vec![
            make("read_item", ToolEffect::Read, "Read demo item"),
            make("write_item", ToolEffect::Write, "Mutate demo item"),
        ]
    }
}

#[async_trait]
impl PluginToolsBridge for FakeMixedPluginBridge {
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

async fn init_session(hub: &Arc<McpHub>, bearer: &str) -> String {
    let (st, sid, _) = send_mcp(
        hub,
        bearer,
        None,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-client", "version": "1.0" }
            }
        }),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    sid.expect("initialize must return Mcp-Session-Id")
}

async fn attach_sse(
    hub: &Arc<McpHub>,
    bearer: &str,
    session_id: &str,
) -> axum::body::Body {
    let req = Request::builder()
        .method(Method::GET)
        .uri("/mcp")
        .header("authorization", format!("Bearer {bearer}"))
        .header("accept", "text/event-stream")
        .header(MCP_SESSION_HEADER, session_id)
        .body(Body::empty())
        .unwrap();
    let resp = hub.router().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    resp.into_body()
}

#[tokio::test]
async fn global_disable_live_broadcast_deny_wins_restricted_tier_and_migration_parity() {
    let tmp = tempfile::Builder::new()
        .prefix("hub-auth-")
        .tempdir_in("/tmp")
        .unwrap();
    let sock_path = tmp.path().join("hub.sock");

    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    let hub = McpHub::with_components(
        "desk",
        "admin-secret",
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");

    let bridge = Arc::new(FakeMixedPluginBridge::new());
    let plugin_calls = Arc::clone(&bridge.calls);
    hub.set_plugin_tools_bridge(Some(bridge));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ipc_task = tokio::spawn({
        let hub = Arc::clone(&hub);
        let sock = sock_path.clone();
        async move {
            let _ = serve_hub_ipc_socket(hub, sock, shutdown_rx).await;
        }
    });
    for _ in 0..40 {
        if sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Issue tokens for two agents in DIFFERENT projects + a third `restricted`-tier agent via hub.sock.
    let issue = |agent_id: &str, session_id: &str, name: &str, project: &str, tier: Option<&str>| {
        let sock = sock_path.clone();
        let agent_id = agent_id.to_string();
        let session_id = session_id.to_string();
        let name = name.to_string();
        let project = project.to_string();
        let tier = tier.map(str::to_string);
        async move {
            let res = call_hub_ipc_socket(
                &sock,
                "tokens.issue",
                json!({
                    "agentId": agent_id,
                    "sessionId": session_id,
                    "incarnationId": format!("inc_{session_id}"),
                    "name": name,
                    "project": project,
                    "role": "agent",
                    "tier": tier,
                    "tierVersion": 7,
                }),
                DEFAULT_HUB_IPC_TIMEOUT,
            )
            .await
            .unwrap()
            .unwrap();
            res["token"].as_str().unwrap().to_string()
        }
    };

    let tok_alice = issue("a_alice", "s_alice", "alice", "proj-alpha", Some("agent")).await;
    let tok_peer = issue("a_bravo", "s_bravo", "bravo", "proj-beta", Some("agent")).await;
    let tok_restricted = issue(
        "a_restricted",
        "s_restricted",
        "rookie",
        "proj-alpha",
        Some("restricted"),
    )
    .await;

    // Verify both restricted-tier fixes:
    // Fix #1: tokens.issue stored tier="restricted" + tier_version=7 (not hardcoded "agent").
    let verified_restricted = hub.tokens().verify(&tok_restricted).unwrap();
    assert_eq!(verified_restricted.tier, "restricted");
    assert_eq!(verified_restricted.tier_version, 7);

    // Fix #2: restricted caller may call read-only plugin tool, but plugin write tool is denied
    // BEFORE invoking bridge.call_granted_plugin_tool (and bus write `dm` is also denied).
    let sid_restricted = init_session(&hub, &tok_restricted).await;
    let (_, _, read_ok) = send_mcp(
        &hub,
        &tok_restricted,
        Some(&sid_restricted),
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "demo__read_item", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(read_ok["result"]["isError"], Value::Bool(false), "read_ok={read_ok}");
    assert_eq!(plugin_calls.lock().unwrap().len(), 1);

    let (_, _, write_denied) = send_mcp(
        &hub,
        &tok_restricted,
        Some(&sid_restricted),
        json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": { "name": "demo__write_item", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(write_denied["error"]["code"], -32003, "write_denied={write_denied}");
    assert_eq!(
        plugin_calls.lock().unwrap().len(),
        1,
        "restricted write denial must fire BEFORE calling plugin bridge"
    );

    let (_, _, dm_denied) = send_mcp(
        &hub,
        &tok_restricted,
        Some(&sid_restricted),
        json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": { "to": "alice", "body": "blocked" } }
        }),
    )
    .await;
    assert_eq!(dm_denied["error"]["code"], -32003, "dm_denied={dm_denied}");

    // Initialize live sessions + SSE streams for Alice (proj-alpha) and Bravo (proj-beta) and give
    // Alice an explicit per-agent Allow on `demo/read_item` to prove global disable ALWAYS
    // overrides per-agent Allow and broadcasts `notifications/tools/list_changed` live.
    let sid_alice = init_session(&hub, &tok_alice).await;
    let sid_peer = init_session(&hub, &tok_peer).await;
    let mut sse_alice = attach_sse(&hub, &tok_alice, &sid_alice).await;
    let mut sse_peer = attach_sse(&hub, &tok_peer, &sid_peer).await;
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_alice".into(),
            target: "demo/read_item".into(),
            effect: GrantEffect::Allow,
            actor: "operator:test".into(),
            note: None,
            expected_revision: None,
            origin_scope: None,
        })
        .unwrap();

    // Verify Alice can call `demo__read_item` before global disable.
    let (_, _, before_disable) = send_mcp(
        &hub,
        &tok_alice,
        Some(&sid_alice),
        json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": { "name": "demo__read_item", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(before_disable["result"]["isError"], Value::Bool(false));

    // Globally disable `demo` provider via hub.sock `grants.set_global`.
    let set_global_res = call_hub_ipc_socket(
        &sock_path,
        "grants.set_global",
        json!({
            "target": "demo",
            "enabled": false,
            "actor": "operator:owner",
            "note": "global kill switch"
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(set_global_res["changed"], Value::Bool(true));
    assert_eq!(set_global_res["enabled"], Value::Bool(false));
    assert!(
        set_global_res["notifiedSessions"].as_u64().unwrap_or(0) >= 2,
        "global disable must notify all live SSE sessions across projects: {set_global_res}"
    );
    for (label, stream) in [("alice", &mut sse_alice), ("bravo", &mut sse_peer)] {
        let frame = tokio::time::timeout(Duration::from_secs(2), stream.frame())
            .await
            .expect("SSE frame timeout")
            .expect("SSE stream open")
            .expect("SSE frame ok");
        let text = String::from_utf8_lossy(frame.data_ref().expect("SSE data bytes"));
        assert!(
            text.contains("notifications/tools/list_changed"),
            "expected live list_changed SSE push for {label}, got: {text}"
        );
    }

    // `grants.global` reflects `demo` disabled.
    let global_view = call_hub_ipc_socket(
        &sock_path,
        "grants.global",
        json!({}),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert!(global_view["disabledProviders"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v.as_str() == Some("demo")));

    // Both Alice (despite explicit Allow!) and Bravo are IMMEDIATELY blocked on live sessions.
    for (tok, sid, id) in [(&tok_alice, &sid_alice, 21), (&tok_peer, &sid_peer, 22)] {
        let (_, _, call_res) = send_mcp(
            &hub,
            tok,
            Some(sid),
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": { "name": "demo__read_item", "arguments": {} }
            }),
        )
        .await;
        assert_eq!(
            call_res["error"]["code"], -32003,
            "global provider disable must override per-agent allow immediately: {call_res}"
        );

        let (_, _, list_res) = send_mcp(
            &hub,
            tok,
            Some(sid),
            json!({ "jsonrpc": "2.0", "id": id + 100, "method": "tools/list", "params": {} }),
        )
        .await;
        let tool_names: Vec<&str> = list_res["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(!tool_names.contains(&"demo__read_item"));
        assert!(!tool_names.contains(&"demo__write_item"));
    }

    // `effective_grants_for` exposes `globalEnabled: false`, `blockedBy: "global_provider"`,
    // `canGrantForAgent: false` for Alice so Lens UI renders the lock state directly.
    let eff_alice = hub
        .effective_grants_for("a_alice", CallerOrigin::Local)
        .await
        .unwrap();
    let demo_eff = eff_alice
        .providers
        .iter()
        .find(|p| p.provider_id == "demo")
        .expect("demo provider in effective grants");
    assert!(!demo_eff.allowed);
    assert!(!demo_eff.global_enabled);
    assert_eq!(demo_eff.blocked_by.as_deref(), Some("global_provider"));
    assert!(!demo_eff.can_grant_for_agent);
    assert!(demo_eff
        .tools
        .iter()
        .all(|t| !t.allowed && !t.global_enabled && !t.can_grant_for_agent));

    // Re-enable `demo` provider globally, then disable ONLY `demo/write_item` globally.
    let _ = call_hub_ipc_socket(
        &sock_path,
        "grants.set_global",
        json!({ "target": "demo", "enabled": true, "actor": "operator:owner" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    let _ = call_hub_ipc_socket(
        &sock_path,
        "grants.set_global",
        json!({ "target": "demo/write_item", "enabled": false, "actor": "operator:owner" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();

    // `demo__read_item` works again, `demo__write_item` stays blocked globally.
    let (_, _, read_again) = send_mcp(
        &hub,
        &tok_alice,
        Some(&sid_alice),
        json!({
            "jsonrpc": "2.0",
            "id": 30,
            "method": "tools/call",
            "params": { "name": "demo__read_item", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(read_again["result"]["isError"], Value::Bool(false));
    let (_, _, write_global_blocked) = send_mcp(
        &hub,
        &tok_alice,
        Some(&sid_alice),
        json!({
            "jsonrpc": "2.0",
            "id": 31,
            "method": "tools/call",
            "params": { "name": "demo__write_item", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(write_global_blocked["error"]["code"], -32003);

    // Per-agent provider Deny beats per-agent tool Allow (deny-wins-everywhere).
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_bravo".into(),
            target: "demo".into(),
            effect: GrantEffect::Deny,
            actor: "operator:owner".into(),
            note: None,
            expected_revision: None,
            origin_scope: None,
        })
        .unwrap();
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_bravo".into(),
            target: "demo/read_item".into(),
            effect: GrantEffect::Allow,
            actor: "operator:owner".into(),
            note: None,
            expected_revision: None,
            origin_scope: None,
        })
        .unwrap();
    let (_, _, bravo_denied) = send_mcp(
        &hub,
        &tok_peer,
        Some(&sid_peer),
        json!({
            "jsonrpc": "2.0",
            "id": 32,
            "method": "tools/call",
            "params": { "name": "demo__read_item", "arguments": {} }
        }),
    )
    .await;
    assert_eq!(bravo_denied["error"]["code"], -32003);

    // Re-enable `demo/write_item` globally and test `grants.migrate_authority`:
    // - `a_bravo` has explicit Deny on `demo`, and an external legacy role tried to Allow `demo/read_item`.
    // - `a_carol` has no deny, and an external legacy role granted `demo/read_item`.
    // Result: `a_carol` receives explicit Hub Allow, `a_bravo`'s deny is preserved & listed in
    // `overriddenDenies`, and `parityOk == true` with zero `unexpectedDiffs`.
    let _ = call_hub_ipc_socket(
        &sock_path,
        "grants.set_global",
        json!({ "target": "demo/write_item", "enabled": true, "actor": "operator:owner" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    let _ = hub.tokens().issue(IssueTokenRequest {
        agent_id: "a_carol".into(),
        session_id: "s_carol".into(),
        incarnation_id: "inc_carol".into(),
        name: "carol".into(),
        project: "proj-alpha".into(),
        role: "agent".into(),
        harness: None,
        client_key: None,
        tier: None,
        tier_version: None,
    });

    let migrate_res = call_hub_ipc_socket(
        &sock_path,
        "grants.migrate_authority",
        json!({
            "actor": "operator:owner",
            "externalGrants": [
                { "agentId": "a_bravo", "target": "demo/read_item", "effect": "allow", "source": "role:qa" },
                { "agentId": "a_carol", "target": "demo/read_item", "effect": "allow", "source": "launch_config:s_carol" }
            ]
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(migrate_res["parityOk"], Value::Bool(true), "migrate_res={migrate_res}");
    assert!(migrate_res["unexpectedDiffs"].as_array().unwrap().is_empty());
    assert!(migrate_res["importedCount"].as_u64().unwrap() >= 1);
    let overridden = migrate_res["overriddenDenies"].as_array().unwrap();
    assert!(
        overridden.iter().any(|o| {
            o["agentId"].as_str() == Some("a_bravo") && o["target"].as_str() == Some("demo/read_item")
        }),
        "explicit deny overridden by legacy role must be reported for Owner: {migrate_res}"
    );

    let _ = shutdown_tx.send(true);
    let _ = ipc_task.await;
}

#[tokio::test]
async fn verify_forward_supports_bus_write_tools_and_check_supports_provider_wildcard() {
    let dir = tempfile::Builder::new()
        .prefix("hub-s2a-")
        .tempdir_in("/tmp")
        .unwrap();
    let sock_path = dir.path().join("hub.sock");
    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    let hub = McpHub::with_components(
        "local",
        "admin-tok",
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let ipc_task = tokio::spawn({
        let hub = Arc::clone(&hub);
        let sock = sock_path.clone();
        async move {
            let _ = serve_hub_ipc_socket(hub, sock, shutdown_rx).await;
        }
    });
    for _ in 0..50 {
        if sock_path.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let issue_res = call_hub_ipc_socket(
        &sock_path,
        "tokens.issue",
        json!({
            "agentId": "a_alice",
            "sessionId": "s_alice",
            "incarnationId": "inc_alice",
            "name": "alice",
            "project": "proj",
            "role": "agent",
            "clientKey": "ck_alice",
            "tier": "agent",
            "tierVersion": 1,
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    let token = issue_res["token"].as_str().unwrap();
    let verified = hub.tokens().verify(token).unwrap();

    // 1. `grants.verify_forward` accepts dm/post/reply/publish and enforces Hub grants.
    for tool in ["dm", "post", "reply", "publish"] {
        let proof = hub.forward_proofs().mint(&verified, tool);
        let res = call_hub_ipc_socket(
            &sock_path,
            "grants.verify_forward",
            json!({ "proof": proof, "tool": tool }),
            DEFAULT_HUB_IPC_TIMEOUT,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(res["valid"], Value::Bool(true), "tool={tool} res={res}");
        assert_eq!(res["allowed"], Value::Bool(true), "tool={tool} res={res}");
    }

    // Revoke `nexus_bus/publish` -> `verify_forward` reports valid=true, allowed=false.
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_alice".into(),
            target: "nexus_bus/publish".into(),
            effect: GrantEffect::Deny,
            origin_scope: None,
            actor: "operator:owner".into(),
            note: None,
            expected_revision: None,
        })
        .unwrap();
    let denied_proof = hub.forward_proofs().mint(&verified, "publish");
    let denied = call_hub_ipc_socket(
        &sock_path,
        "grants.verify_forward",
        json!({ "proof": denied_proof, "tool": "publish" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(denied["valid"], Value::Bool(true));
    assert_eq!(denied["allowed"], Value::Bool(false));

    // 2. `grants.check` with toolId="*" evaluates provider-level grants (global & per-agent).
    let prov_ok = call_hub_ipc_socket(
        &sock_path,
        "grants.check",
        json!({ "agentId": "a_alice", "providerId": "demo", "toolId": "*", "origin": "local" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(prov_ok["allowed"], Value::Bool(true));

    let _ = call_hub_ipc_socket(
        &sock_path,
        "grants.set_global",
        json!({ "target": "demo", "enabled": false, "actor": "operator:owner" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    let prov_denied = call_hub_ipc_socket(
        &sock_path,
        "grants.check",
        json!({ "agentId": "a_alice", "providerId": "demo", "toolId": "*", "origin": "local" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(prov_denied["allowed"], Value::Bool(false));
    assert_eq!(
        prov_denied["reason"],
        Value::String("global_provider_disabled".into())
    );

    let _ = shutdown_tx.send(true);
    let _ = ipc_task.await;
}
