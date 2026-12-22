//! T-1923 Hub -> Gateway REST forwarding tests for Gateway-owned bus reads (`history`, `read`,
//! `search`):
//! - Lazy `$NEXUS_HOME/gateway.json` discovery (never polled on a timer).
//! - Failure invalidation and single re-read on Gateway port change (connection refused) AND on
//!   same-port `localBusToken` rotation (`401`).
//! - Single-use, tool-bound Hub forwarding proofs (`x-nexus-hub-grant-proof`) verified over
//!   `hub.sock` (`grants.verify_forward`), plus `grants.check`, live token revocation, live grant
//!   revocation, and non-loopback `gateway.json` refusal.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use nexus_mcp_hub::cli::{BoundHubServer, McpHubRunArgs};
use nexus_mcp_hub::ipc::call_hub_ipc_socket;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

const LOCAL_IPC_TOKEN_HEADER: &str = "x-nexus-local-ipc-token";
const LOCAL_CLIENT_KEY_HEADER: &str = "x-nexus-client-key";
const HUB_GRANT_PROOF_HEADER: &str = "x-nexus-hub-grant-proof";

#[derive(Clone)]
struct MockGatewayState {
    expected_bus_token: Arc<Mutex<String>>,
    hub_sock: PathBuf,
    requests: Arc<AtomicUsize>,
    saw_raw_client_key_header: Arc<AtomicUsize>,
    saw_me_query_param: Arc<AtomicUsize>,
}

async fn verify_hub_proof_or_reject(
    state: &MockGatewayState,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    tool: &str,
) -> Result<Value, (StatusCode, Json<Value>)> {
    state.requests.fetch_add(1, Ordering::SeqCst);
    if headers.contains_key(LOCAL_CLIENT_KEY_HEADER) {
        state.saw_raw_client_key_header.fetch_add(1, Ordering::SeqCst);
    }
    if query.contains_key("me") {
        state.saw_me_query_param.fetch_add(1, Ordering::SeqCst);
    }

    let expected = state.expected_bus_token.lock().unwrap().clone();
    let presented = headers
        .get(LOCAL_IPC_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if presented != expected {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "invalid local IPC token" } })),
        ));
    }

    let proof = headers
        .get(HUB_GRANT_PROOF_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or("");
    if proof.is_empty() {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "missing Hub grant proof" } })),
        ));
    }

    let verified = call_hub_ipc_socket(
        &state.hub_sock,
        "grants.verify_forward",
        json!({ "proof": proof, "tool": tool }),
        std::time::Duration::from_secs(5),
    )
    .await
    .map_err(|err| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": { "code": "mcp_hub_unavailable", "message": err.to_string() } })),
        )
    })?
    .ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": { "code": "mcp_hub_unavailable", "message": "hub socket unavailable" } })),
        )
    })?;

    if verified.get("valid").and_then(Value::as_bool) != Some(true) {
        return Err((
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "invalid or expired proof" } })),
        ));
    }
    if verified.get("allowed").and_then(Value::as_bool) != Some(true) {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "error": { "code": "forbidden", "message": "denied by Hub grant" } })),
        ));
    }
    Ok(verified["caller"].clone())
}

async fn mock_history(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    match verify_hub_proof_or_reject(&state, &headers, &query, "history").await {
        Ok(caller) => (
            StatusCode::OK,
            Json(json!([
                {
                    "messageId": "m_dm_101",
                    "from": query.get("with").cloned().unwrap_or_else(|| "triage".into()),
                    "when": 1700000101000i64,
                    "summary": "dm summary",
                    "body": format!("DM history for {}", caller["name"].as_str().unwrap_or("?")),
                    "autoReply": false,
                }
            ])),
        ),
        Err(err) => err,
    }
}

async fn mock_read(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    match verify_hub_proof_or_reject(&state, &headers, &query, "read").await {
        Ok(caller) => {
            if id == "m_missing" {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "error": { "code": "not_found", "message": format!("message not found: {id}") } })),
                );
            }
            (
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "body": format!("full DM body for {}", caller["agentId"].as_str().unwrap_or("?")),
                    "summary": "dm summary",
                    "createdAt": 1700000101000i64,
                })),
            )
        }
        Err(err) => err,
    }
}

async fn mock_search(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    match verify_hub_proof_or_reject(&state, &headers, &query, "search").await {
        Ok(caller) => (
            StatusCode::OK,
            Json(json!([
                {
                    "messageId": "m_dm_101",
                    "from": caller["name"].as_str().unwrap_or("?"),
                    "when": 1700000101000i64,
                    "snippet": format!("matched {} in {}", query.get("q").cloned().unwrap_or_default(), query.get("mode").cloned().unwrap_or_default()),
                    "score": 1.0,
                }
            ])),
        ),
        Err(err) => err,
    }
}

async fn spawn_mock_gateway(
    state: MockGatewayState,
) -> (std::net::SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/api/v1/history", get(mock_history))
        .route("/api/v1/messages/:id", get(mock_read))
        .route("/api/v1/search", get(mock_search))
        .with_state(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    (addr, tx, handle)
}

fn write_gateway_json(home: &Path, url: &str, token: &str) {
    let doc = json!({
        "instanceId": "inst_test",
        "url": url,
        "port": 4100,
        "authMode": "local",
        "pid": std::process::id(),
        "boundAt": 1700000000000i64,
        "localBusToken": token,
    });
    std::fs::write(
        home.join("gateway.json"),
        serde_json::to_vec_pretty(&doc).unwrap(),
    )
    .unwrap();
}

async fn mcp_call_tool(mcp_url: &str, bearer: &str, tool: &str, arguments: Value) -> Value {
    let client = Client::builder(TokioExecutor::new()).build_http();
    let body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {
            "name": tool,
            "arguments": arguments,
        }
    }))
    .unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(mcp_url)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {bearer}"))
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn lazy_gateway_discovery_refresh_on_failure_and_rotation_and_security_controls() {
    let home = tempfile::tempdir().unwrap();
    let state_dir = home.path().join("mcp-hub");

    let bound = BoundHubServer::prepare(&McpHubRunArgs {
        bind: "127.0.0.1:0".into(),
        node: Some("test-node".into()),
        nexus_home: Some(home.path().to_path_buf()),
        state_dir: Some(state_dir.clone()),
        allow_stub_broker: false,
        no_playwright: true,
        playwright_command: None,
        playwright_arg: Vec::new(),
        chrome_devtools: false,
    })
    .await
    .expect("prepare bound hub");

    let mcp_url = bound.hub.mcp_url().to_string();
    let hub_sock = bound.ipc_socket_path.clone();
    let hub_ref = Arc::clone(&bound.hub);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let hub_task = tokio::spawn(async move {
        let _ = bound
            .serve_until(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    // Issue a real Hub caller token over hub.sock (same wire contract as nexus-daemon).
    let issued = call_hub_ipc_socket(
        &hub_sock,
        "tokens.issue",
        json!({
            "agentId": "a_vector",
            "sessionId": "s_vector",
            "incarnationId": "inc_vector_1",
            "name": "vector",
            "project": "default",
            "role": "agent",
            "clientKey": "ck_vector_secret",
        }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    let bearer = issued["token"].as_str().unwrap().to_string();

    // 1. Before gateway.json exists, history fails cleanly (lazy read; no crash/timer).
    let no_gw = mcp_call_tool(&mcp_url, &bearer, "history", json!({ "with": "triage" })).await;
    assert!(
        no_gw["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("gateway.json"),
        "expected missing gateway.json error, got {no_gw}"
    );

    // 2. Non-loopback gateway.json is refused fail-closed.
    write_gateway_json(home.path(), "http://192.0.2.55:4100", "tok-non-loopback");
    let non_loopback =
        mcp_call_tool(&mcp_url, &bearer, "history", json!({ "with": "triage" })).await;
    assert!(
        non_loopback["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("non-loopback"),
        "expected non-loopback refusal, got {non_loopback}"
    );

    // 3. Boot Gateway #1 and write gateway.json -> history, read, and search all succeed with
    //    Hub-verified single-use proofs and ZERO raw x-nexus-client-key / me= query params.
    let gw1_state = MockGatewayState {
        expected_bus_token: Arc::new(Mutex::new("bus-tok-1".into())),
        hub_sock: hub_sock.clone(),
        requests: Arc::new(AtomicUsize::new(0)),
        saw_raw_client_key_header: Arc::new(AtomicUsize::new(0)),
        saw_me_query_param: Arc::new(AtomicUsize::new(0)),
    };
    let (gw1_addr, gw1_stop, gw1_handle) = spawn_mock_gateway(gw1_state.clone()).await;
    write_gateway_json(home.path(), &format!("http://{gw1_addr}"), "bus-tok-1");

    let hist = mcp_call_tool(
        &mcp_url,
        &bearer,
        "history",
        json!({ "with": "triage", "limit": 5 }),
    )
    .await;
    assert_eq!(hist["result"]["isError"], Value::Bool(false), "hist={hist}");
    assert_eq!(
        hist["result"]["structuredContent"]["entries"][0]["messageId"],
        "m_dm_101"
    );
    assert_eq!(
        hist["result"]["structuredContent"]["entries"][0]["body"],
        "DM history for vector"
    );

    let read_res = mcp_call_tool(&mcp_url, &bearer, "read", json!({ "id": "m_dm_101" })).await;
    assert_eq!(read_res["result"]["isError"], Value::Bool(false));
    assert_eq!(read_res["result"]["structuredContent"]["id"], "m_dm_101");
    assert_eq!(
        read_res["result"]["structuredContent"]["body"],
        "full DM body for a_vector"
    );

    let search_res = mcp_call_tool(
        &mcp_url,
        &bearer,
        "search",
        json!({ "query": "hello", "mode": "fts", "with": "triage", "limit": 3 }),
    )
    .await;
    assert_eq!(search_res["result"]["isError"], Value::Bool(false));
    assert_eq!(
        search_res["result"]["structuredContent"]["hits"][0]["messageId"],
        "m_dm_101"
    );
    assert_eq!(
        search_res["result"]["structuredContent"]["hits"][0]["snippet"],
        "matched hello in fts"
    );
    assert_eq!(gw1_state.saw_raw_client_key_header.load(Ordering::SeqCst), 0);
    assert_eq!(gw1_state.saw_me_query_param.load(Ordering::SeqCst), 0);

    // 4. Stop Gateway #1 and start Gateway #2 on a NEW port + NEW token -> Hub lazily invalidates
    //    its cached gateway.json on connection failure, re-reads once, and succeeds on retry.
    let _ = gw1_stop.send(());
    let _ = gw1_handle.await;

    let gw2_state = MockGatewayState {
        expected_bus_token: Arc::new(Mutex::new("bus-tok-2".into())),
        hub_sock: hub_sock.clone(),
        requests: Arc::new(AtomicUsize::new(0)),
        saw_raw_client_key_header: Arc::new(AtomicUsize::new(0)),
        saw_me_query_param: Arc::new(AtomicUsize::new(0)),
    };
    let (gw2_addr, gw2_stop, gw2_handle) = spawn_mock_gateway(gw2_state.clone()).await;
    write_gateway_json(home.path(), &format!("http://{gw2_addr}"), "bus-tok-2");

    let after_restart =
        mcp_call_tool(&mcp_url, &bearer, "history", json!({ "with": "triage" })).await;
    assert_eq!(
        after_restart["result"]["isError"],
        Value::Bool(false),
        "expected lazy re-read after port change to succeed, got {after_restart}"
    );
    assert_eq!(gw2_state.requests.load(Ordering::SeqCst), 1);

    // 5. Same port, rotated localBusToken -> attempt 1 gets 401, Hub lazily re-reads gateway.json
    //    once, sees token changed, and succeeds on retry.
    *gw2_state.expected_bus_token.lock().unwrap() = "bus-tok-3".into();
    write_gateway_json(home.path(), &format!("http://{gw2_addr}"), "bus-tok-3");
    let after_rotation = mcp_call_tool(&mcp_url, &bearer, "read", json!({ "id": "m_dm_101" })).await;
    assert_eq!(
        after_rotation["result"]["isError"],
        Value::Bool(false),
        "expected lazy re-read after token rotation to succeed, got {after_rotation}"
    );
    assert_eq!(gw2_state.requests.load(Ordering::SeqCst), 3); // 1 prev + 1 (401) + 1 (200)

    // 6. Security controls on grants.verify_forward and grants.check:
    let caller = hub_ref.tokens().verify(&bearer).unwrap();

    // 6a. Single-use & tool-bound proof: history proof cannot verify as read, and cannot replay.
    let history_proof = hub_ref.forward_proofs().mint(&caller, "history");
    let wrong_tool = call_hub_ipc_socket(
        &hub_sock,
        "grants.verify_forward",
        json!({ "proof": history_proof, "tool": "read" }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    assert_eq!(wrong_tool["valid"], Value::Bool(false));
    assert_eq!(wrong_tool["allowed"], Value::Bool(false));

    let read_proof = hub_ref.forward_proofs().mint(&caller, "read");
    let first_use = call_hub_ipc_socket(
        &hub_sock,
        "grants.verify_forward",
        json!({ "proof": read_proof, "tool": "read" }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    assert_eq!(first_use["valid"], Value::Bool(true));
    assert_eq!(first_use["allowed"], Value::Bool(true));
    assert_eq!(first_use["caller"]["agentId"], "a_vector");

    let replay = call_hub_ipc_socket(
        &hub_sock,
        "grants.verify_forward",
        json!({ "proof": read_proof, "tool": "read" }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    assert_eq!(replay["valid"], Value::Bool(false));
    assert_eq!(replay["allowed"], Value::Bool(false));

    // 6b. Revoking grant denies both grants.verify_forward, grants.check, and /mcp read.
    call_hub_ipc_socket(
        &hub_sock,
        "grants.set",
        json!({
            "agentId": "a_vector",
            "target": "nexus_bus/read",
            "effect": "deny",
            "actor": "operator:test",
        }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");

    let denied_proof = hub_ref.forward_proofs().mint(&caller, "read");
    let denied_verify = call_hub_ipc_socket(
        &hub_sock,
        "grants.verify_forward",
        json!({ "proof": denied_proof, "tool": "read" }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    assert_eq!(denied_verify["valid"], Value::Bool(true));
    assert_eq!(denied_verify["allowed"], Value::Bool(false));

    let denied_check = call_hub_ipc_socket(
        &hub_sock,
        "grants.check",
        json!({
            "agentId": "a_vector",
            "providerId": "nexus_bus",
            "toolId": "read",
            "origin": "local",
        }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    assert_eq!(denied_check["allowed"], Value::Bool(false));

    let denied_mcp = mcp_call_tool(&mcp_url, &bearer, "read", json!({ "id": "m_dm_101" })).await;
    assert_eq!(denied_mcp["error"]["code"], -32003);

    // 6c. Revoking the Hub token invalidates any in-flight proof immediately.
    let revoked_proof = hub_ref.forward_proofs().mint(&caller, "history");
    call_hub_ipc_socket(
        &hub_sock,
        "tokens.revoke",
        json!({ "token": bearer }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    let after_token_revoke = call_hub_ipc_socket(
        &hub_sock,
        "grants.verify_forward",
        json!({ "proof": revoked_proof, "tool": "history" }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    assert_eq!(after_token_revoke["valid"], Value::Bool(false));
    assert_eq!(after_token_revoke["allowed"], Value::Bool(false));
    assert_eq!(after_token_revoke["reason"], "token_revoked");

    let _ = gw2_stop.send(());
    let _ = gw2_handle.await;
    let _ = shutdown_tx.send(());
    let _ = hub_task.await;
}

#[tokio::test]
async fn search_retries_once_on_transient_gateway_503_with_fresh_proof() {
    let home = tempfile::tempdir().unwrap();
    let state_dir = home.path().join("mcp-hub");

    let bound = BoundHubServer::prepare(&McpHubRunArgs {
        bind: "127.0.0.1:0".into(),
        node: Some("test-node".into()),
        nexus_home: Some(home.path().to_path_buf()),
        state_dir: Some(state_dir),
        allow_stub_broker: false,
        no_playwright: true,
        playwright_command: None,
        playwright_arg: Vec::new(),
        chrome_devtools: false,
    })
    .await
    .expect("prepare bound hub");

    let mcp_url = bound.hub.mcp_url().to_string();
    let hub_sock = bound.ipc_socket_path.clone();
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let hub_task = tokio::spawn(async move {
        let _ = bound
            .serve_until(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });

    let issued = call_hub_ipc_socket(
        &hub_sock,
        "tokens.issue",
        json!({
            "agentId": "a_vector",
            "sessionId": "s_vector",
            "incarnationId": "inc_vector_503",
            "name": "vector",
            "project": "default",
            "role": "agent",
            "clientKey": "ck_vector_503",
        }),
        std::time::Duration::from_secs(5),
    )
    .await
    .unwrap()
    .expect("hub ipc running");
    let bearer = issued["token"].as_str().unwrap().to_string();

    #[derive(Clone)]
    struct FlakySearchState {
        hub_sock: PathBuf,
        fail_remaining: Arc<AtomicUsize>,
        attempts: Arc<AtomicUsize>,
        seen_proofs: Arc<Mutex<Vec<String>>>,
    }

    async fn flaky_search(
        State(state): State<FlakySearchState>,
        headers: HeaderMap,
        Query(query): Query<HashMap<String, String>>,
    ) -> impl IntoResponse {
        state.attempts.fetch_add(1, Ordering::SeqCst);
        let proof = headers
            .get(HUB_GRANT_PROOF_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        state.seen_proofs.lock().unwrap().push(proof.clone());
        let prev = state.fail_remaining.load(Ordering::SeqCst);
        if prev > 0
            && state
                .fail_remaining
                .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": { "code": "service_unavailable", "message": "storage temporarily busy" } })),
            );
        }

        let verified = call_hub_ipc_socket(
            &state.hub_sock,
            "grants.verify_forward",
            json!({ "proof": proof, "tool": "search" }),
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap()
        .expect("hub ipc running");
        assert_eq!(verified["valid"], Value::Bool(true));
        assert_eq!(verified["allowed"], Value::Bool(true));
        (
            StatusCode::OK,
            Json(json!([
                {
                    "messageId": "m_recovered_503",
                    "from": "triage",
                    "when": 1700000202000i64,
                    "snippet": format!("recovered {}", query.get("q").cloned().unwrap_or_default()),
                    "score": 1.0,
                }
            ])),
        )
    }

    let flaky_state = FlakySearchState {
        hub_sock: hub_sock.clone(),
        fail_remaining: Arc::new(AtomicUsize::new(1)),
        attempts: Arc::new(AtomicUsize::new(0)),
        seen_proofs: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .route("/api/v1/search", get(flaky_search))
        .with_state(flaky_state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gw_stop, gw_rx) = oneshot::channel();
    let gw_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = gw_rx.await;
            })
            .await;
    });
    write_gateway_json(home.path(), &format!("http://{addr}"), "bus-tok-503");

    // First attempt returns 503 -> Hub revokes proof #1, mints fresh proof #2, retries once, succeeds.
    let res = mcp_call_tool(
        &mcp_url,
        &bearer,
        "search",
        json!({ "query": "canary", "mode": "fts" }),
    )
    .await;
    assert_eq!(res["result"]["isError"], Value::Bool(false), "res={res}");
    assert_eq!(
        res["result"]["structuredContent"]["hits"][0]["messageId"],
        "m_recovered_503"
    );
    assert_eq!(flaky_state.attempts.load(Ordering::SeqCst), 2);
    let proofs = flaky_state.seen_proofs.lock().unwrap().clone();
    assert_eq!(proofs.len(), 2);
    assert_ne!(
        proofs[0], proofs[1],
        "retry must mint a fresh single-use forward proof"
    );

    // Persistent 503 fails cleanly after the single retry (never loops).
    flaky_state.fail_remaining.store(5, Ordering::SeqCst);
    let failed = mcp_call_tool(
        &mcp_url,
        &bearer,
        "search",
        json!({ "query": "still-busy", "mode": "fts" }),
    )
    .await;
    assert_eq!(failed["error"]["code"], -32000);
    assert_eq!(flaky_state.attempts.load(Ordering::SeqCst), 4);

    let _ = gw_stop.send(());
    let _ = gw_handle.await;
    let _ = shutdown_tx.send(());
    let _ = hub_task.await;
}
