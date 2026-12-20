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
            },
            Some("agent".into()),
            Some(tier.into()),
            Some(1),
            None,
        )
        .unwrap()
        .token
}

#[tokio::test]
async fn mcp_hub_exposes_memory_provider_to_every_local_harness_and_enforces_grants_and_identity() {
    let hub = test_hub();

    // Register dynamic `memory` provider mirroring `pact-memory-mcp`.
    let (st, _, reg) = send_req(
        &hub,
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
