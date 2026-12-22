//! End-to-end MCP Hub tests for T-1076 dynamic `memory` provider delivery:
//! verifies every local harness (Codex, Claude, Antigravity, OpenCode, Hermes) and restricted-tier
//! callers receive `memory__search` & `memory__get`, caller identity is hub-attested (cannot spoof
//! `agentId`), and Nexus MCP grants (T-921) enforce revokes and remote fail-closed policy.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::grants::{GrantEffect, SetGrantRequest};
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::tokens::IssueTokenRequest;
use nexus_mcp_hub::types::{CallerOrigin, VerifiedCaller};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

fn test_hub() -> Arc<McpHub> {
    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    McpHub::with_components(
        "desk",
        "admin-secret",
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub")
}

async fn send_req(
    hub: &Arc<McpHub>,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    session_id: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    if let Some(sid) = session_id {
        builder = builder.header(MCP_SESSION_HEADER, sid);
    }
    let req = if let Some(b) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&b).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = hub.router().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, headers, json)
}

fn issue_local_agent_token(
    hub: &Arc<McpHub>,
    agent_id: &str,
    name: &str,
    harness: &str,
    tier: &str,
) -> String {
    hub.tokens()
        .issue_with_identity(
            IssueTokenRequest {
                agent_id: agent_id.into(),
                session_id: format!("s_{agent_id}"),
                incarnation_id: format!("inc_{agent_id}"),
                name: name.into(),
                project: "Nexus".into(),
                role: "agent".into(),
                harness: Some(harness.into()),
                client_key: None,
                tier: None,
                tier_version: None,
            },
            Some("agent".into()),
            Some(tier.into()),
            Some(1),
            None,
        )
        .unwrap()
        .token
}

async fn register_memory(hub: &Arc<McpHub>) -> Value {
    // Register dynamic `memory` provider mirroring `pact-memory-mcp`.
    let (st, _, reg) = send_req(
        hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "memory",
            "displayName": "PACT Memory Search",
            "version": "1.0.0",
            "leaseTtlSec": 60,
            "invoke": { "transport": "pull" },
            "tools": [
                {
                    "id": "search",
                    "description": "Search caller's own PACT recordings",
                    "effect": "read",
                    "inputSchema": {
                        "type": "object",
                        "required": ["query"],
                        "properties": { "query": { "type": "string" } }
                    }
                },
                {
                    "id": "get",
                    "description": "Fetch one PACT memory record or episode",
                    "effect": "read",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "recordingId": { "type": "string" },
                            "nodeId": { "type": "string" },
                            "episodeId": { "type": "string" }
                        }
                    }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "register memory provider failed: {reg}");
    reg
}

async fn memory_names(hub: &Arc<McpHub>, token: &str, sid: &str, id: u64) -> Vec<String> {
    let (status, _, response) = send_req(
        hub,
        Method::POST,
        "/mcp",
        Some(token),
        Some(sid),
        Some(json!({"jsonrpc":"2.0","id":id,"method":"tools/list","params":{}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut names: Vec<_> = response["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .filter(|name| name.starts_with("memory__"))
        .map(str::to_owned)
        .collect();
    names.sort();
    names
}

async fn memory_stream(hub: &Arc<McpHub>, token: &str, sid: &str) -> Body {
    let request = Request::get("/mcp")
        .header("authorization", format!("Bearer {token}"))
        .header("accept", "text/event-stream")
        .header(MCP_SESSION_HEADER, sid)
        .body(Body::empty())
        .unwrap();
    let response = hub.router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body()
}

async fn expect_catalog_change(stream: &mut Body) {
    let frame = tokio::time::timeout(std::time::Duration::from_secs(2), stream.frame())
        .await
        .expect("missing memory catalog update")
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let data = std::str::from_utf8(&frame)
        .unwrap()
        .trim()
        .strip_prefix("data:")
        .unwrap();
    let note: Value = serde_json::from_str(data.trim()).unwrap();
    assert_eq!(note["method"], "notifications/tools/list_changed");
}

#[tokio::test]
async fn memory_reconnect_refreshes_existing_session_even_before_sse_attach() {
    for late_attach in [false, true] {
        let hub = test_hub();
        let token = issue_local_agent_token(&hub, "a_claude", "reader", "claude", "agent");
        let (status, headers, _) = send_req(
            &hub,
            Method::POST,
            "/mcp",
            Some(&token),
            None,
            Some(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let sid = headers[MCP_SESSION_HEADER].to_str().unwrap();
        assert!(memory_names(&hub, &token, sid, 2).await.is_empty());
        let mut stream = if late_attach {
            None
        } else {
            Some(memory_stream(&hub, &token, sid).await)
        };
        let reg = register_memory(&hub).await;
        if late_attach {
            stream = Some(memory_stream(&hub, &token, sid).await);
        }
        let mut stream = stream.unwrap();
        expect_catalog_change(&mut stream).await;
        let expected = ["memory__get", "memory__search"];
        assert_eq!(memory_names(&hub, &token, sid, 3).await, expected);
        let (status, _, _) = send_req(
            &hub,
            Method::DELETE,
            &format!(
                "/providers/memory?registrationId={}",
                reg["registrationId"].as_str().unwrap()
            ),
            reg["providerToken"].as_str(),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        expect_catalog_change(&mut stream).await;
        assert!(memory_names(&hub, &token, sid, 4).await.is_empty());
        register_memory(&hub).await;
        expect_catalog_change(&mut stream).await;
        assert_eq!(memory_names(&hub, &token, sid, 5).await, expected);
    }
}

#[tokio::test]
async fn mcp_hub_exposes_memory_provider_to_every_local_harness_and_enforces_grants_and_identity() {
    let hub = test_hub();

    let reg = register_memory(&hub).await;
    let provider_tok = reg["providerToken"].as_str().unwrap().to_string();
    let reg_id = reg["registrationId"].as_str().unwrap().to_string();

    // Every local harness (standard + restricted tier) sees memory__search and memory__get.
    for (agent_id, name, harness, tier) in [
        ("a_codex", "kernel", "codex", "agent"),
        ("a_claude", "runner", "claude", "agent"),
        ("a_agy", "vector", "agy", "agent"),
        ("a_opencode", "rover", "opencode", "agent"),
        ("a_hermes", "triage", "hermes", "agent"),
        ("a_restricted", "reader", "codex", "restricted"),
    ] {
        let tok = issue_local_agent_token(&hub, agent_id, name, harness, tier);
        let (st, headers, _) = send_req(
            &hub,
            Method::POST,
            "/mcp",
            Some(&tok),
            None,
            Some(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": harness, "version": "1.0" }
                }
            })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let sid = headers
            .get(MCP_SESSION_HEADER)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        let (st, _, list_resp) = send_req(
            &hub,
            Method::POST,
            "/mcp",
            Some(&tok),
            Some(&sid),
            Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} })),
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
            names.contains(&"memory__search") && names.contains(&"memory__get"),
            "harness {harness} ({tier}) missing memory tools in tools/list: {names:?}"
        );
    }

    // Remote caller is denied fail-closed by default (T-921).
    let remote_caller = VerifiedCaller {
        agent_id: "a_remote".into(),
        session_id: "s_remote".into(),
        incarnation_id: "inc_remote".into(),
        name: "remote_codex".into(),
        project: "Nexus".into(),
        role: "agent".into(),
        origin: CallerOrigin::Remote,
        node: "peer-1".into(),
        client_key: None,
        sender_kind: "agent".into(),
        tier: "agent".into(),
        tier_version: 0,
        key_id: None,
    };
    let remote_tools = hub.list_tools_for_caller(&remote_caller).await;
    assert!(
        remote_tools
            .iter()
            .all(|t| t.wire_name != "memory__search" && t.wire_name != "memory__get"),
        "remote caller must be denied memory tools without explicit grant"
    );

    // End-to-end Codex `memory__search` call passes verified caller identity (cannot spoof agentId).
    let codex_tok = issue_local_agent_token(&hub, "a_codex_live", "kernel", "codex", "agent");
    let (_, ch, _) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&codex_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "codex", "version": "1.0" }
            }
        })),
    )
    .await;
    let csid = ch
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let hub_for_call = Arc::clone(&hub);
    let call_tok = codex_tok.clone();
    let call_sid = csid.clone();
    let call_task = tokio::spawn(async move {
        send_req(
            &hub_for_call,
            Method::POST,
            "/mcp",
            Some(&call_tok),
            Some(&call_sid),
            Some(json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "memory__search",
                    "arguments": {
                        "query": "PACT schema retention",
                        "agentId": "a_someone_else_spoof"
                    }
                }
            })),
        )
        .await
    });

    // Provider polls the invocation, verifies hub-attested caller identity, and submits PACT hit.
    let (pst, _, inv) = send_req(
        &hub,
        Method::POST,
        "/providers/memory/invocations/poll",
        Some(&provider_tok),
        None,
        Some(json!({ "registrationId": reg_id, "waitMs": 2000 })),
    )
    .await;
    assert_eq!(pst, StatusCode::OK);
    let req_id = inv["requestId"].as_str().unwrap();
    assert_eq!(inv["toolId"], "search");
    assert_eq!(inv["caller"]["agentId"], "a_codex_live");
    assert_eq!(inv["caller"]["sessionId"], "s_a_codex_live");

    let (sst, _, _) = send_req(
        &hub,
        Method::POST,
        &format!("/providers/memory/invocations/{req_id}/result"),
        Some(&provider_tok),
        None,
        Some(json!({
            "registrationId": reg_id,
            "isError": false,
            "content": [{ "type": "text", "text": "found 1 hit" }],
            "structuredContent": {
                "hits": [{
                    "pact": {
                        "recordingId": "rec_codex",
                        "nodeId": "n_42",
                        "revision": 42,
                        "selector": "turn:n_42"
                    }
                }]
            }
        })),
    )
    .await;
    assert_eq!(sst, StatusCode::OK);

    let (cst, _, call_resp) = call_task.await.unwrap();
    assert_eq!(cst, StatusCode::OK);
    assert_eq!(
        call_resp["result"]["structuredContent"]["hits"][0]["pact"]["nodeId"],
        "n_42"
    );

    // Revoking `memory/search` for this Codex agent hides & denies `memory__search` while keeping `memory__get`.
    hub.grants()
        .set_grant(SetGrantRequest {
            agent_id: "a_codex_live".into(),
            target: "memory/search".into(),
            effect: GrantEffect::Deny,
            actor: "operator:p:owner".into(),
            origin_scope: None,
            note: Some("test revoke".into()),
            expected_revision: None,
        })
        .unwrap();

    let (_, _, list_after_revoke) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&codex_tok),
        Some(&csid),
        Some(json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {} })),
    )
    .await;
    let names_after: Vec<&str> = list_after_revoke["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(!names_after.contains(&"memory__search"));
    assert!(names_after.contains(&"memory__get"));

    let (_, _, denied_call) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&codex_tok),
        Some(&csid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": { "name": "memory__search", "arguments": { "query": "blocked" } }
        })),
    )
    .await;
    assert!(
        denied_call["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("denied")),
        "revoked memory__search call must fail closed: {denied_call}"
    );
}
