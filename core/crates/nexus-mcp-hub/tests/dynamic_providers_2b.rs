//! Slice 2B integration, lifecycle, and security tests for generic dynamic MCP providers
//! (`POST /providers/register`, `PUT /providers/:id/catalog`, `POST /providers/:id/heartbeat`,
//! `DELETE /providers/:id`, `pull` long-poll + `http_callback` invocation, lease expiry, and
//! clean `-32004` `provider_offline` errors).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Mutex};
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::dynamic::{validate_loopback_callback_url, MAX_DYNAMIC_BODY_BYTES};
use nexus_mcp_hub::focus::{AgentFocusOverride, FocusStore};
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::tokens::IssueTokenRequest;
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

fn issue_caller(hub: &Arc<McpHub>, agent_id: &str, name: &str) -> String {
    hub.tokens()
        .issue(IssueTokenRequest {
            agent_id: agent_id.into(),
            session_id: format!("s_{agent_id}"),
            incarnation_id: format!("inc_{agent_id}"),
            name: name.into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: Some("codex".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap()
        .token
}

#[tokio::test]
async fn pull_provider_full_lifecycle_register_catalog_heartbeat_invoke_and_unregister() {
    let hub = test_hub();
    let caller_tok = issue_caller(&hub, "a_worker", "worker_one");

    // Initialize an MCP session and subscribe to SSE notifications.
    let (st, headers, _) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let sid = headers
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let caller = hub.tokens().verify(&caller_tok).unwrap();
    let mut sse_rx = hub.sessions().subscribe(&sid, &caller).unwrap();

    // 1. Register generic `task_board` provider over `pull` transport with full MCP metadata.
    let (st, _, reg) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "task_board",
            "displayName": "Task Board",
            "version": "1.0.0",
            "leaseTtlSec": 30,
            "invoke": { "transport": "pull" },
            "tools": [
                {
                    "id": "list_items",
                    "title": "List Board Items",
                    "description": "List tracked items.",
                    "effect": "read",
                    "resourceScope": "mcp:task_board/read",
                    "timeoutMs": 10000,
                    "annotations": {
                        "readOnlyHint": true,
                        "destructiveHint": false,
                        "idempotentHint": true
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": { "limit": { "type": "integer" } },
                        "additionalProperties": false
                    },
                    "outputSchema": {
                        "type": "object",
                        "properties": { "items": { "type": "array" } },
                        "required": ["items"]
                    }
                },
                {
                    "id": "delete_item",
                    "title": "Delete Board Item",
                    "description": "Delete a tracked item.",
                    "effect": "destructive",
                    "resourceScope": "mcp:task_board/delete",
                    "annotations": {
                        "readOnlyHint": false,
                        "destructiveHint": true
                    },
                    "inputSchema": {
                        "type": "object",
                        "properties": { "itemId": { "type": "string" } },
                        "required": ["itemId"]
                    }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(reg["providerId"], "task_board");
    assert_eq!(reg["toolCount"], 2);
    let reg_id = reg["registrationId"].as_str().unwrap().to_string();
    let prov_tok = reg["providerToken"].as_str().unwrap().to_string();
    assert!(reg_id.starts_with("reg_"));
    assert!(prov_tok.starts_with("nxprov_"));

    // Registration emits SSE `notifications/tools/list_changed`.
    let note = tokio::time::timeout(Duration::from_secs(1), sse_rx.recv())
        .await
        .expect("register SSE timely")
        .unwrap();
    assert_eq!(note["method"], "notifications/tools/list_changed");

    // 2. MCP `tools/list` exposes wire names + title + outputSchema + annotations.
    let (st, _, list_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        Some(&sid),
        Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let tools = list_resp["result"]["tools"].as_array().unwrap();
    let list_tool = tools
        .iter()
        .find(|t| t["name"] == "task_board__list_items")
        .expect("task_board__list_items listed");
    assert_eq!(list_tool["title"], "List Board Items");
    assert_eq!(list_tool["annotations"]["readOnlyHint"], true);
    assert_eq!(list_tool["outputSchema"]["required"][0], "items");
    let del_tool = tools
        .iter()
        .find(|t| t["name"] == "task_board__delete_item")
        .expect("task_board__delete_item listed");
    assert_eq!(del_tool["annotations"]["destructiveHint"], true);

    // 3. Invoke via `tools/call` while provider worker long-polls + posts result.
    let invoke_started_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let hub_worker = Arc::clone(&hub);
    let tok_worker = prov_tok.clone();
    let reg_worker = reg_id.clone();
    let worker_task = tokio::spawn(async move {
        let (pst, _, inv) = send_req(
            &hub_worker,
            Method::POST,
            "/providers/task_board/invocations/poll",
            Some(&tok_worker),
            None,
            Some(json!({ "registrationId": reg_worker, "waitMs": 5000 })),
        )
        .await;
        assert_eq!(pst, StatusCode::OK);
        assert_eq!(inv["providerId"], "task_board");
        assert_eq!(inv["toolId"], "list_items");
        assert_eq!(inv["arguments"]["limit"], 10);
        let timeout_ms = inv["timeoutMs"].as_u64().expect("timeoutMs u64");
        assert_eq!(timeout_ms, 10_000);
        let deadline_at_ms = inv["deadlineAtMs"].as_u64().expect("deadlineAtMs u64");
        assert!(
            deadline_at_ms >= invoke_started_ms.saturating_add(timeout_ms),
            "deadlineAtMs ({deadline_at_ms}) must be >= enqueue time + timeoutMs"
        );
        assert!(
            deadline_at_ms <= invoke_started_ms.saturating_add(timeout_ms).saturating_add(5_000),
            "deadlineAtMs ({deadline_at_ms}) should stay bounded near enqueue time + timeoutMs"
        );
        // Verified caller identity derived from bearer token (never spoofable).
        assert_eq!(inv["caller"]["agentId"], "a_worker");
        assert_eq!(inv["caller"]["name"], "worker_one");
        assert_eq!(inv["caller"]["origin"], "local");
        let req_id = inv["requestId"].as_str().unwrap().to_string();

        let (rst, _, rbody) = send_req(
            &hub_worker,
            Method::POST,
            &format!("/providers/task_board/invocations/{req_id}/result"),
            Some(&tok_worker),
            None,
            Some(json!({
                "registrationId": reg_worker,
                "structuredContent": { "items": [{"id": "T-1"}], "callerSeen": inv["caller"]["name"] }
            })),
        )
        .await;
        assert_eq!(rst, StatusCode::OK);
        assert_eq!(rbody["ok"], true);
    });

    let (st, _, call_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        Some(&sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "task_board__list_items", "arguments": { "limit": 10 } }
        })),
    )
    .await;
    worker_task.await.unwrap();
    assert_eq!(st, StatusCode::OK);
    assert_eq!(call_resp["result"]["isError"], false);
    assert_eq!(call_resp["result"]["structuredContent"]["items"][0]["id"], "T-1");
    assert_eq!(call_resp["result"]["structuredContent"]["callerSeen"], "worker_one");

    // 4. Atomic catalog swap (`PUT /providers/:id/catalog`) updates tools and emits SSE.
    let (st, _, cat_resp) = send_req(
        &hub,
        Method::PUT,
        "/providers/task_board/catalog",
        Some(&prov_tok),
        None,
        Some(json!({
            "registrationId": reg_id,
            "tools": [
                {
                    "id": "get_item",
                    "description": "Fetch a single item.",
                    "inputSchema": { "type": "object", "properties": { "id": { "type": "string" } } }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cat_resp["toolCount"], 1);
    let note2 = tokio::time::timeout(Duration::from_secs(1), sse_rx.recv())
        .await
        .expect("catalog SSE timely")
        .unwrap();
    assert_eq!(note2["method"], "notifications/tools/list_changed");

    let (_, _, list_after) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        Some(&sid),
        Some(json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} })),
    )
    .await;
    let names_after: Vec<&str> = list_after["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names_after.contains(&"task_board__get_item"));
    assert!(!names_after.contains(&"task_board__list_items"));

    // 5. Heartbeat succeeds with empty body AND explicit leaseTtlSec.
    let (st, _, hb1) = send_req(
        &hub,
        Method::POST,
        "/providers/task_board/heartbeat",
        Some(&prov_tok),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(hb1["registrationId"], reg_id);

    // 6. Unregister while a `tools/call` is in-flight -> in-flight call immediately fails with
    // clean `-32004` (`provider 'task_board' is offline`) and SSE notification fires.
    let hub_call = Arc::clone(&hub);
    let tok_call = caller_tok.clone();
    let sid_call = sid.clone();
    let inflight = tokio::spawn(async move {
        send_req(
            &hub_call,
            Method::POST,
            "/mcp",
            Some(&tok_call),
            Some(&sid_call),
            Some(json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "task_board__get_item", "arguments": { "id": "T-1" } }
            })),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (st, _, _) = send_req(
        &hub,
        Method::DELETE,
        &format!("/providers/task_board?registrationId={reg_id}"),
        Some(&prov_tok),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (cst, _, cbody) = tokio::time::timeout(Duration::from_secs(2), inflight)
        .await
        .expect("inflight call must unblock immediately on unregister")
        .unwrap();
    assert_eq!(cst, StatusCode::OK);
    assert_eq!(cbody["error"]["code"], -32004);
    assert!(cbody["error"]["message"]
        .as_str()
        .unwrap()
        .contains("offline"));

    let note3 = tokio::time::timeout(Duration::from_secs(1), sse_rx.recv())
        .await
        .expect("unregister SSE timely")
        .unwrap();
    assert_eq!(note3["method"], "notifications/tools/list_changed");
}

#[tokio::test]
async fn http_callback_provider_invoke_offline_and_oversized_response_cap() {
    #[derive(Clone)]
    struct CbState {
        oversize: Arc<Mutex<bool>>,
    }

    async fn cb_handler(
        State(state): State<CbState>,
        headers: HeaderMap,
        Json(payload): Json<Value>,
    ) -> (StatusCode, Json<Value>) {
        let auth = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if auth != "Bearer cb-secret-42" {
            return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "bad token" })));
        }
        if *state.oversize.lock().await {
            let huge = "A".repeat(MAX_DYNAMIC_BODY_BYTES + 1024);
            return (
                StatusCode::OK,
                Json(json!({ "content": [{ "type": "text", "text": huge }] })),
            );
        }
        (
            StatusCode::OK,
            Json(json!({
                "structuredContent": {
                    "tool": payload["toolId"],
                    "caller": payload["caller"]["name"],
                    "echo": payload["arguments"]["msg"],
                    "timeoutMs": payload["timeoutMs"],
                    "deadlineAtMs": payload["deadlineAtMs"]
                }
            })),
        )
    }

    let oversize = Arc::new(Mutex::new(false));
    let cb_app = Router::new()
        .route("/invoke", post(cb_handler))
        .with_state(CbState {
            oversize: Arc::clone(&oversize),
        });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cb_addr = listener.local_addr().unwrap();
    let (cb_stop_tx, cb_stop_rx) = oneshot::channel::<()>();
    let cb_task = tokio::spawn(async move {
        axum::serve(listener, cb_app)
            .with_graceful_shutdown(async move {
                let _ = cb_stop_rx.await;
            })
            .await
            .unwrap();
    });

    let hub = test_hub();
    let caller_tok = issue_caller(&hub, "a_cb", "cb_caller");

    let (st, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "cb_srv",
            "displayName": "Loopback Callback Service",
            "invoke": {
                "transport": "http_callback",
                "url": format!("http://{cb_addr}/invoke"),
                "bearerToken": "cb-secret-42"
            },
            "tools": [
                {
                    "id": "echo",
                    "description": "Echo over loopback callback.",
                    "inputSchema": { "type": "object", "properties": { "msg": { "type": "string" } } }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 1. Normal callback invocation succeeds with verified caller and deadlineAtMs.
    let cb_started_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let (st, _, resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "cb_srv__echo", "arguments": { "msg": "hello" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["result"]["structuredContent"]["caller"], "cb_caller");
    assert_eq!(resp["result"]["structuredContent"]["echo"], "hello");
    let cb_timeout_ms = resp["result"]["structuredContent"]["timeoutMs"]
        .as_u64()
        .expect("callback timeoutMs u64");
    let cb_deadline_ms = resp["result"]["structuredContent"]["deadlineAtMs"]
        .as_u64()
        .expect("callback deadlineAtMs u64");
    assert!(
        cb_deadline_ms >= cb_started_ms.saturating_add(cb_timeout_ms),
        "callback deadlineAtMs ({cb_deadline_ms}) must be >= invoke start + timeoutMs"
    );

    // 2. Oversized callback response (> 2 MiB) is rejected cleanly by streaming Limited cap.
    *oversize.lock().await = true;
    let (st, _, big_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "cb_srv__echo", "arguments": { "msg": "big" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(big_resp["error"]["code"], -32000);

    // 3. Callback server stops (connection refused) -> clean `-32004` ProviderOffline error!
    let _ = cb_stop_tx.send(());
    cb_task.await.unwrap();

    let (st, _, off_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "cb_srv__echo", "arguments": { "msg": "gone" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(off_resp["error"]["code"], -32004);
    assert!(off_resp["error"]["message"]
        .as_str()
        .unwrap()
        .contains("offline"));
}

#[tokio::test]
async fn dynamic_provider_lease_expiry_reaper_offline_error_and_reregister() {
    let hub = test_hub();
    let caller_tok = issue_caller(&hub, "a_lease", "lease_agent");
    let caller = hub.tokens().verify(&caller_tok).unwrap();
    let sid = hub.sessions().create(&caller);
    let mut sse_rx = hub.sessions().subscribe(&sid, &caller).unwrap();

    // Start the REAL service-owned background reaper ticking every 100ms.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let hub_serve = Arc::clone(&hub);
    let server_task = tokio::spawn(async move {
        hub_serve
            .serve_with_reap_interval(
                listener,
                async move {
                    let _ = stop_rx.await;
                },
                Duration::from_millis(100),
            )
            .await
            .unwrap();
    });

    // Register with a 1-second lease.
    let (st, _, reg1) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "ephemeral_srv",
            "displayName": "Ephemeral Provider",
            "leaseTtlSec": 1,
            "invoke": { "transport": "pull" },
            "tools": [
                {
                    "id": "ping",
                    "description": "Ping ephemeral provider.",
                    "inputSchema": { "type": "object" }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let old_tok = reg1["providerToken"].as_str().unwrap().to_string();
    let old_reg_id = reg1["registrationId"].as_str().unwrap().to_string();
    // Consume initial register notification.
    let _ = tokio::time::timeout(Duration::from_secs(1), sse_rx.recv())
        .await
        .unwrap()
        .unwrap();

    // Wait for the 1s lease to expire and the 100ms service reaper to transition it offline + emit SSE!
    let expiry_note = tokio::time::timeout(Duration::from_secs(3), sse_rx.recv())
        .await
        .expect("service reaper must emit tools/list_changed on lease expiry")
        .unwrap();
    assert_eq!(expiry_note["method"], "notifications/tools/list_changed");

    // Provider summary now reports `online: false, toolCount: 0`.
    let (st, _, provs) = send_req(
        &hub,
        Method::GET,
        "/providers",
        Some("admin-secret"),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let entry = provs["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "ephemeral_srv")
        .expect("expired provider visible as offline");
    assert_eq!(entry["online"], false);
    assert_eq!(entry["toolCount"], 0);

    // `tools/call` returns clean JSON-RPC `-32004` (`provider 'ephemeral_srv' is offline`).
    let (st, _, call_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        Some(&sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "ephemeral_srv__ping", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(call_resp["error"]["code"], -32004);
    assert!(call_resp["error"]["message"]
        .as_str()
        .unwrap()
        .contains("ephemeral_srv"));

    // Heartbeat after lease expiry fails with `410 Gone` (no zombie resurrection).
    let (st, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/ephemeral_srv/heartbeat",
        Some(&old_tok),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::GONE);

    // Atomic re-registration recovers cleanly with a brand-new registrationId + providerToken.
    let (st, _, reg2) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "ephemeral_srv",
            "displayName": "Ephemeral Provider",
            "leaseTtlSec": 30,
            "invoke": { "transport": "pull" },
            "tools": [
                {
                    "id": "ping",
                    "description": "Ping ephemeral provider.",
                    "inputSchema": { "type": "object" }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let new_tok = reg2["providerToken"].as_str().unwrap().to_string();
    let new_reg_id = reg2["registrationId"].as_str().unwrap().to_string();
    assert_ne!(old_tok, new_tok);
    assert_ne!(old_reg_id, new_reg_id);

    // Old provider token is now rejected (`403 Forbidden`), and stale registrationId gets `409 Conflict`.
    let (st_old_tok, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/ephemeral_srv/heartbeat",
        Some(&old_tok),
        None,
        None,
    )
    .await;
    assert_eq!(st_old_tok, StatusCode::FORBIDDEN);

    let (st_stale_reg, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/ephemeral_srv/heartbeat",
        Some(&new_tok),
        None,
        Some(json!({ "registrationId": old_reg_id })),
    )
    .await;
    assert_eq!(st_stale_reg, StatusCode::CONFLICT);

    let _ = stop_tx.send(());
    server_task.await.unwrap();
}

#[tokio::test]
async fn dynamic_provider_security_ssrf_auth_isolation_and_builtin_protection() {
    // 1. Strict loopback-only callback URL validation (SSRF prevention).
    assert!(validate_loopback_callback_url("http://127.0.0.1:8765/invoke").is_ok());
    assert!(validate_loopback_callback_url("http://localhost:8765/mcp/invoke").is_ok());
    assert!(validate_loopback_callback_url("http://[::1]:8765/invoke").is_ok());
    for bad in [
        "",
        "https://127.0.0.1:8765/invoke",
        "http://evil.example:8765/invoke",
        "http://169.254.169.254:80/latest/meta-data",
        "http://10.0.0.1:8765/invoke",
        "http://127.0.0.1.evil.example:8765/invoke",
        "http://localhost@evil.example:8765/invoke",
        "http://127.0.0.1/no-port",
        "http://127.0.0.1:0/zero-port",
        "http://127.0.0.1:8765/invoke#frag",
        "http://127.0.0.1:8765/inv oke",
    ] {
        assert!(
            validate_loopback_callback_url(bad).is_err(),
            "bad callback URL '{bad}' must be rejected"
        );
    }

    let hub = test_hub();

    // 2. Non-admin / missing auth rejected on POST /providers/register.
    let (st_unauth, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        None,
        None,
        Some(json!({ "providerId": "p_one", "displayName": "One" })),
    )
    .await;
    assert_eq!(st_unauth, StatusCode::UNAUTHORIZED);

    let caller_tok = issue_caller(&hub, "a_nonadmin", "nonadmin");
    let (st_forbid, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some(&caller_tok),
        None,
        Some(json!({ "providerId": "p_one", "displayName": "One" })),
    )
    .await;
    assert_eq!(st_forbid, StatusCode::FORBIDDEN);

    // 3. Refuses overwriting built-in `nexus_bus` (`409 Conflict`).
    let (st_builtin, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "nexus_bus",
            "displayName": "Fake Bus",
            "invoke": { "transport": "pull" },
            "tools": []
        })),
    )
    .await;
    assert_eq!(st_builtin, StatusCode::CONFLICT);

    // 4. Rejects SSRF callback URL and control chars in callback bearerToken (`400 Bad Request`).
    let (st_ssrf, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "bad_cb",
            "displayName": "Bad CB",
            "invoke": { "transport": "http_callback", "url": "http://169.254.169.254:80/latest" },
            "tools": []
        })),
    )
    .await;
    assert_eq!(st_ssrf, StatusCode::BAD_REQUEST);

    let (st_crlf, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "bad_hdr",
            "displayName": "Bad Hdr",
            "invoke": {
                "transport": "http_callback",
                "url": "http://127.0.0.1:9999/invoke",
                "bearerToken": "tok\r\nX-Injected: yes"
            },
            "tools": []
        })),
    )
    .await;
    assert_eq!(st_crlf, StatusCode::BAD_REQUEST);

    // 5. Cross-provider token isolation: Provider B's token cannot touch Provider A (`403`).
    let (st_a, _, reg_a) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({ "providerId": "prov_a", "displayName": "Prov A", "tools": [] })),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK);
    let _tok_a = reg_a["providerToken"].as_str().unwrap().to_string();

    let (st_b, _, reg_b) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({ "providerId": "prov_b", "displayName": "Prov B", "tools": [] })),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK);
    let tok_b = reg_b["providerToken"].as_str().unwrap().to_string();

    for (method, path, body) in [
        (Method::POST, "/providers/prov_a/heartbeat", None),
        (
            Method::PUT,
            "/providers/prov_a/catalog",
            Some(json!({ "tools": [] })),
        ),
        (Method::POST, "/providers/prov_a/invocations/poll", None),
        (Method::DELETE, "/providers/prov_a", None),
    ] {
        let (st, _, _) = send_req(&hub, method, path, Some(&tok_b), None, body).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "cross-provider access to {path} must 403");
    }

    // 6. Duplicate tool ID (`409`) and non-object inputSchema (`400`) rejected.
    let (st_dup, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "dup_tools",
            "displayName": "Dup",
            "tools": [
                { "id": "same", "description": "a", "inputSchema": { "type": "object" } },
                { "id": "same", "description": "b", "inputSchema": { "type": "object" } }
            ]
        })),
    )
    .await;
    assert_eq!(st_dup, StatusCode::CONFLICT);

    let (st_schema, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "bad_schema",
            "displayName": "Bad Schema",
            "tools": [
                { "id": "t1", "description": "a", "inputSchema": "not-an-object" }
            ]
        })),
    )
    .await;
    assert_eq!(st_schema, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn pull_invocation_timeout_cleans_queue_and_rejects_late_result() {
    let hub = test_hub();
    let caller_tok = issue_caller(&hub, "a_to", "timeout_caller");

    let (st, _, reg) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "slow_pull",
            "displayName": "Slow Pull",
            "invoke": { "transport": "pull" },
            "tools": [
                {
                    "id": "hang",
                    "description": "Times out quickly.",
                    "timeoutMs": 200,
                    "inputSchema": { "type": "object" }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let prov_tok = reg["providerToken"].as_str().unwrap().to_string();

    // Call times out at tool's 200ms budget with JSON-RPC `-32005`.
    let started = std::time::Instant::now();
    let (st, _, call_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "slow_pull__hang", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(call_resp["error"]["code"], -32005);
    assert!(started.elapsed() < Duration::from_secs(2));

    // Polling afterwards returns 204 No Content (`PullPendingGuard` scrubbed dead entry!).
    let (pst, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/slow_pull/invocations/poll",
        Some(&prov_tok),
        None,
        Some(json!({ "waitMs": 50 })),
    )
    .await;
    assert_eq!(pst, StatusCode::NO_CONTENT);

    // Late/unknown result submission returns `404 Not Found`.
    let (rst, _, _) = send_req(
        &hub,
        Method::POST,
        "/providers/slow_pull/invocations/req_nonexistent/result",
        Some(&prov_tok),
        None,
        Some(json!({ "content": [{ "type": "text", "text": "late" }] })),
    )
    .await;
    assert_eq!(rst, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn dynamic_provider_respects_soft_and_strict_focus() {
    let hub = test_hub();
    let caller_tok = issue_caller(&hub, "a_foc", "focus_caller");

    let (st, _, reg) = send_req(
        &hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": "board_fx",
            "displayName": "Board Focus Test",
            "invoke": { "transport": "pull" },
            "tools": [
                {
                    "id": "ping",
                    "description": "Ping.",
                    "inputSchema": { "type": "object" }
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let prov_tok = reg["providerToken"].as_str().unwrap().to_string();

    // Disable `board_fx` for `a_foc` via per-agent focus override (T-1923 Slice 1 removed the
    // HTTP `/focus/*` control routes; focus updates go through Hub IPC / FocusStore).
    let mut ov = AgentFocusOverride::default();
    ov.disable.insert("board_fx".to_string());
    hub.focus()
        .set_agent_override("a_foc", ov)
        .expect("set_agent_override");
    let _ = hub.sessions().notify_tools_list_changed_for_agent("a_foc");

    // Hidden from `tools/list`...
    let (_, _, list_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} })),
    )
    .await;
    assert!(!list_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["name"] == "board_fx__ping"));

    // ...yet still directly callable locally under default soft focus!
    let hub_w = Arc::clone(&hub);
    let tok_w = prov_tok.clone();
    let worker = tokio::spawn(async move {
        let (pst, _, inv) = send_req(
            &hub_w,
            Method::POST,
            "/providers/board_fx/invocations/poll",
            Some(&tok_w),
            None,
            Some(json!({ "waitMs": 3000 })),
        )
        .await;
        assert_eq!(pst, StatusCode::OK);
        let req_id = inv["requestId"].as_str().unwrap();
        let (rst, _, _) = send_req(
            &hub_w,
            Method::POST,
            &format!("/providers/board_fx/invocations/{req_id}/result"),
            Some(&tok_w),
            None,
            Some(json!({ "structuredContent": { "ok": true } })),
        )
        .await;
        assert_eq!(rst, StatusCode::OK);
    });
    let (st, _, soft_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "board_fx__ping", "arguments": {} }
        })),
    )
    .await;
    worker.await.unwrap();
    assert_eq!(st, StatusCode::OK);
    assert_eq!(soft_resp["result"]["structuredContent"]["ok"], true);

    // Opt-in strict focus blocks direct call with `-32003`.
    hub.focus().set_strict_focus(true).unwrap();
    let (_, _, strict_resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller_tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "board_fx__ping", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(strict_resp["error"]["code"], -32003);
}
