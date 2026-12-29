use std::collections::VecDeque;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use clap::Parser;
use futures::stream;
use nexus::cli::commands::mcp_proxy::{resolve_token_from_fd, resolve_url, run_mcp_proxy_io};
use nexus::cli::Cli;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify, Semaphore};
use tokio_util::sync::CancellationToken;

const TEST_TOKEN: &str = "nxmcp_test_secret_token_987654";

#[derive(Clone, Copy)]
enum PostSseBehavior {
    BidirectionalRootsRequest,
    BidirectionalHeldUntilShutdown,
    TruncatedWithoutResponse,
    OversizedEvent,
}

#[derive(Clone)]
struct MockHubState {
    expected_token: String,
    session_seq: Arc<AtomicUsize>,
    active_session: Arc<Mutex<Option<String>>>,
    initialized_seen: Arc<AtomicBool>,
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    sse_tx: Arc<Mutex<Option<mpsc::UnboundedSender<String>>>>,
    sse_connected: Arc<Notify>,
    deleted_sessions: Arc<Mutex<Vec<String>>>,
    delete_notify: Arc<Notify>,
    sse_shutdown: CancellationToken,
    post_sse_methods: Arc<Mutex<VecDeque<String>>>,
    hold_tool_call: Arc<AtomicBool>,
    tool_call_started: Arc<Semaphore>,
    tool_call_release: Arc<Semaphore>,
    cancel_received: Arc<Semaphore>,
    client_responses: Arc<Mutex<Vec<Value>>>,
    client_response_received: Arc<Semaphore>,
    hold_control_posts: Arc<AtomicBool>,
    post_sse_behaviors: Arc<Mutex<VecDeque<PostSseBehavior>>>,
}

#[derive(Debug, Clone)]
struct RecordedCall {
    method: String,
    session_id: Option<String>,
}

impl MockHubState {
    fn new(expected_token: &str, sse_shutdown: CancellationToken) -> Self {
        Self {
            expected_token: expected_token.to_string(),
            session_seq: Arc::new(AtomicUsize::new(0)),
            active_session: Arc::new(Mutex::new(None)),
            initialized_seen: Arc::new(AtomicBool::new(false)),
            calls: Arc::new(Mutex::new(Vec::new())),
            sse_tx: Arc::new(Mutex::new(None)),
            sse_connected: Arc::new(Notify::new()),
            deleted_sessions: Arc::new(Mutex::new(Vec::new())),
            delete_notify: Arc::new(Notify::new()),
            sse_shutdown,
            post_sse_methods: Arc::new(Mutex::new(VecDeque::new())),
            hold_tool_call: Arc::new(AtomicBool::new(false)),
            tool_call_started: Arc::new(Semaphore::new(0)),
            tool_call_release: Arc::new(Semaphore::new(0)),
            cancel_received: Arc::new(Semaphore::new(0)),
            client_responses: Arc::new(Mutex::new(Vec::new())),
            client_response_received: Arc::new(Semaphore::new(0)),
            hold_control_posts: Arc::new(AtomicBool::new(false)),
            post_sse_behaviors: Arc::new(Mutex::new(VecDeque::new())),
        }
    }

    fn auth_ok(&self, headers: &HeaderMap) -> bool {
        let expected = format!("Bearer {}", self.expected_token);
        headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == expected)
    }

    fn protocol_ok(headers: &HeaderMap) -> bool {
        headers
            .get("mcp-protocol-version")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == "2025-03-26")
    }
}

async fn handle_post(
    State(state): State<MockHubState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if !state.auth_ok(&headers) {
        let presented = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("<missing>");
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": format!("unauthorized header {presented}") })),
        )
            .into_response();
    }
    if !MockHubState::protocol_ok(&headers) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "missing MCP-Protocol-Version" })),
        )
            .into_response();
    }

    let method = payload
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let req_sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    state.calls.lock().unwrap().push(RecordedCall {
        method: method.clone(),
        session_id: req_sid.clone(),
    });

    if method == "initialize" {
        let seq = state.session_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let sid = format!("sid-{seq}");
        *state.active_session.lock().unwrap() = Some(sid.clone());
        let id = payload.get("id").cloned().unwrap_or(json!(1));
        return (
            StatusCode::OK,
            [("mcp-session-id", sid)],
            Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": { "tools": { "listChanged": true } },
                    "serverInfo": { "name": "mock-hub", "version": "0.1.0" }
                }
            })),
        )
            .into_response();
    }

    let expected_sid = state.active_session.lock().unwrap().clone();
    if req_sid.is_none() || req_sid != expected_sid {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "unknown or missing Mcp-Session-Id" })),
        )
            .into_response();
    }

    if method == "notifications/initialized" {
        state.initialized_seen.store(true, Ordering::SeqCst);
        return StatusCode::ACCEPTED.into_response();
    }

    if method == "notifications/cancelled" {
        state.cancel_received.add_permits(1);
        if state.hold_control_posts.load(Ordering::SeqCst) {
            state.sse_shutdown.cancelled().await;
        }
        return StatusCode::ACCEPTED.into_response();
    }

    if method.is_empty()
        && payload.get("id").is_some_and(|v| !v.is_null())
        && (payload.get("result").is_some() || payload.get("error").is_some())
    {
        state.client_responses.lock().unwrap().push(payload);
        state.client_response_received.add_permits(1);
        if state.hold_control_posts.load(Ordering::SeqCst) {
            state.sse_shutdown.cancelled().await;
        }
        return StatusCode::ACCEPTED.into_response();
    }

    if method == "tools/call" && state.hold_tool_call.load(Ordering::SeqCst) {
        state.tool_call_started.add_permits(1);
        tokio::select! {
            _ = state.tool_call_release.acquire() => {}
            _ = state.sse_shutdown.cancelled() => {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
    }

    let id = payload.get("id").cloned().unwrap_or(json!(1));
    let response_json = match method.as_str() {
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {}
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [{ "name": "dm", "description": "send dm", "inputSchema": { "type": "object" } }]
            }
        }),
        "tools/call" => {
            let name = payload
                .get("params")
                .and_then(|p| p.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": format!("called:{name}:{}", req_sid.unwrap_or_default()) }],
                    "isError": false
                }
            })
        }
        other => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("method not found: {other}") }
        }),
    };

    if method == "tools/call" {
        let behavior = state.post_sse_behaviors.lock().unwrap().pop_front();
        if let Some(behavior) = behavior {
            match behavior {
                PostSseBehavior::BidirectionalRootsRequest => {
                    let (tx, rx) = mpsc::unbounded_channel::<String>();
                    let shutdown = state.sse_shutdown.clone();
                    let client_resp_rx = state.client_response_received.clone();
                    tokio::spawn(async move {
                        let req = json!({
                            "jsonrpc": "2.0",
                            "id": "srv-1",
                            "method": "roots/list",
                            "params": {}
                        });
                        if tx.send(format!("data: {req}\n\n")).is_err() {
                            return;
                        }
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            res = client_resp_rx.acquire() => {
                                if res.is_err() {
                                    return;
                                }
                            }
                        }
                        let _ = tx.send(format!("data: {response_json}\n\n"));
                    });
                    let s = stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|chunk| {
                            (Ok::<_, std::convert::Infallible>(Bytes::from(chunk)), rx)
                        })
                    });
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(s),
                    )
                        .into_response();
                }
                PostSseBehavior::BidirectionalHeldUntilShutdown => {
                    let (tx, rx) = mpsc::unbounded_channel::<String>();
                    let shutdown = state.sse_shutdown.clone();
                    let started = state.tool_call_started.clone();
                    let server_req_id = format!("srv-{}", response_json["id"]);
                    tokio::spawn(async move {
                        let req = json!({
                            "jsonrpc": "2.0",
                            "id": server_req_id,
                            "method": "roots/list",
                            "params": {}
                        });
                        if tx.send(format!("data: {req}\n\n")).is_err() {
                            return;
                        }
                        started.add_permits(1);
                        shutdown.cancelled().await;
                    });
                    let s = stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|chunk| {
                            (Ok::<_, std::convert::Infallible>(Bytes::from(chunk)), rx)
                        })
                    });
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(s),
                    )
                        .into_response();
                }
                PostSseBehavior::TruncatedWithoutResponse => {
                    let sse_body = ": keepalive\n\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progress\":1}}\n\n";
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        sse_body,
                    )
                        .into_response();
                }
                PostSseBehavior::OversizedEvent => {
                    let chunk = Bytes::from(format!("data: {}\n", "a".repeat(1024 * 1024)));
                    let chunks = std::iter::repeat_with(move || {
                        Ok::<_, std::convert::Infallible>(chunk.clone())
                    })
                    .take(17);
                    return (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream::iter(chunks)),
                    )
                        .into_response();
                }
            }
        }
    }

    let want_post_sse = {
        let mut q = state.post_sse_methods.lock().unwrap();
        if q.front().is_some_and(|m| m == &method) {
            q.pop_front();
            true
        } else {
            false
        }
    };

    if want_post_sse {
        let sse_body = format!(": keepalive\n\ndata: {}\n\n", response_json);
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse_body,
        )
            .into_response();
    }

    (StatusCode::OK, Json(response_json)).into_response()
}

async fn handle_get_sse(State(state): State<MockHubState>, headers: HeaderMap) -> Response {
    if !state.auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let req_sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let expected_sid = state.active_session.lock().unwrap().clone();
    if req_sid.is_none() || req_sid != expected_sid {
        return StatusCode::NOT_FOUND.into_response();
    }

    let (tx, rx) = mpsc::unbounded_channel::<String>();
    *state.sse_tx.lock().unwrap() = Some(tx);
    state.sse_connected.notify_waiters();

    let shutdown = state.sse_shutdown.clone();
    let s = stream::unfold((rx, shutdown), |(mut rx, shutdown)| async move {
        tokio::select! {
            _ = shutdown.cancelled() => None,
            maybe = rx.recv() => {
                maybe.map(|chunk| (Ok::<_, std::convert::Infallible>(Bytes::from(chunk)), (rx, shutdown)))
            }
        }
    });

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from_stream(s),
    )
        .into_response()
}

async fn handle_delete(State(state): State<MockHubState>, headers: HeaderMap) -> Response {
    if !state.auth_ok(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let req_sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let expected_sid = state.active_session.lock().unwrap().clone();
    if req_sid.is_none() || req_sid != expected_sid {
        return StatusCode::NOT_FOUND.into_response();
    }
    if let Some(sid) = req_sid {
        state.deleted_sessions.lock().unwrap().push(sid);
        state.delete_notify.notify_waiters();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn spawn_hub_on(listener: TcpListener, state: MockHubState) -> tokio::task::JoinHandle<()> {
    let app = Router::new()
        .route(
            "/mcp",
            post(handle_post).get(handle_get_sse).delete(handle_delete),
        )
        .with_state(state.clone());

    let shutdown = state.sse_shutdown.clone();
    tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown.cancelled().await;
            })
            .await
            .unwrap();
    })
}

async fn spawn_hub() -> (SocketAddr, MockHubState, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = MockHubState::new(TEST_TOKEN, CancellationToken::new());
    let handle = spawn_hub_on(listener, state.clone()).await;
    (addr, state, handle)
}

async fn write_newline(stream: &mut DuplexStream, msg: &Value) {
    let mut line = serde_json::to_vec(msg).unwrap();
    line.push(b'\n');
    stream.write_all(&line).await.unwrap();
    stream.flush().await.unwrap();
}

async fn read_newline(reader: &mut BufReader<DuplexStream>) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .expect("timed out waiting for newline JSON-RPC output")
        .unwrap();
    assert!(n > 0, "unexpected EOF on proxy stdout");
    serde_json::from_str(line.trim_end()).unwrap()
}

async fn write_content_length(stream: &mut DuplexStream, msg: &Value) {
    let body = serde_json::to_vec(msg).unwrap();
    let header = format!("Content-Length: {}\r\n\r\n", body.len());
    stream.write_all(header.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    stream.flush().await.unwrap();
}

async fn read_content_length(reader: &mut BufReader<DuplexStream>) -> Value {
    let mut content_len: Option<usize> = None;
    loop {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
            .await
            .expect("timed out waiting for Content-Length header")
            .unwrap();
        assert!(n > 0, "unexpected EOF reading Content-Length header");
        let trimmed = line.trim_end_matches('\n').trim_end_matches('\r');
        if trimmed.is_empty() {
            break;
        }
        if let Some((name, val)) = trimmed.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_len = Some(val.trim().parse().unwrap());
            }
        }
    }
    let len = content_len.expect("expected Content-Length header on proxy stdout");
    let mut buf = vec![0u8; len];
    tokio::time::timeout(Duration::from_secs(5), reader.read_exact(&mut buf))
        .await
        .expect("timed out reading Content-Length body")
        .unwrap();
    serde_json::from_slice(&buf).unwrap()
}

#[tokio::test]
async fn proxy_round_trip_newline_framing_sse_and_delete() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown.clone(),
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    // 1. initialize
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
        }),
    )
    .await;
    let init_resp = read_newline(&mut client_out).await;
    assert_eq!(init_resp["id"], json!(1));
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "mock-hub");

    // 2. notifications/initialized -> 202 Accepted must produce NO stdout frame.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    )
    .await;

    // 3. tools/list (returns immediately after 202 was silently consumed)
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await;
    let list_resp = read_newline(&mut client_out).await;
    assert_eq!(list_resp["id"], json!(2));
    assert_eq!(list_resp["result"]["tools"][0]["name"], "dm");

    // 4. tools/call (also verify POST text/event-stream response parsing)
    hub.post_sse_methods
        .lock()
        .unwrap()
        .push_back("tools/call".into());
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let call_resp = read_newline(&mut client_out).await;
    assert_eq!(call_resp["id"], json!(3));
    assert_eq!(call_resp["result"]["content"][0]["text"], "called:dm:sid-1");

    // 5. Wait for background GET SSE connection, push notification, and verify stdout delivery.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(tx) = hub.sse_tx.lock().unwrap().clone() {
            let notif = json!({
                "jsonrpc": "2.0",
                "method": "notifications/tools/list_changed"
            });
            tx.send(format!("data: {notif}\n\n")).unwrap();
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "SSE GET listener never connected"
        );
        tokio::select! {
            _ = hub.sse_connected.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }

    let sse_notif = read_newline(&mut client_out).await;
    assert_eq!(sse_notif["method"], "notifications/tools/list_changed");

    // 6. Close stdin EOF -> proxy sends DELETE /mcp and exits 0.
    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(3), proxy_handle)
        .await
        .expect("proxy should exit cleanly on stdin EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );
    assert!(hub.initialized_seen.load(Ordering::SeqCst));

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_round_trip_content_length_framing() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_content_length(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 10, "method": "initialize" }),
    )
    .await;
    let init_resp = read_content_length(&mut client_out).await;
    assert_eq!(init_resp["id"], json!(10));

    write_content_length(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    write_content_length(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/list" }),
    )
    .await;
    let list_resp = read_content_length(&mut client_out).await;
    assert_eq!(list_resp["id"], json!(11));

    // Push SSE notification and confirm it arrives in Content-Length framing too.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(tx) = hub.sse_tx.lock().unwrap().clone() {
            let notif = json!({
                "jsonrpc": "2.0",
                "method": "notifications/tools/list_changed"
            });
            tx.send(format!("data: {notif}\n\n")).unwrap();
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::select! {
            _ = hub.sse_connected.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
    }
    let notif = read_content_length(&mut client_out).await;
    assert_eq!(notif["method"], "notifications/tools/list_changed");

    drop(client_in);
    let code = proxy_handle.await.unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_replays_initialize_after_transient_hub_restart() {
    let (addr, hub1, hub1_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let init_resp = read_newline(&mut client_out).await;
    assert_eq!(init_resp["id"], json!(1));

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await;
    let list_resp = read_newline(&mut client_out).await;
    assert_eq!(list_resp["id"], json!(2));

    // Stop hub1 completely so `addr` refuses connections transiently.
    hub1.sse_shutdown.cancel();
    let _ = hub1_handle.await;

    // Restart hub2 on the same address after 150ms (within the 250ms+500ms+750ms retry budget).
    let hub2_state = MockHubState::new(TEST_TOKEN, CancellationToken::new());
    hub2_state.session_seq.store(10, Ordering::SeqCst);
    let hub2_state_clone = hub2_state.clone();
    let restart_handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        let listener = TcpListener::bind(addr).await.unwrap();
        spawn_hub_on(listener, hub2_state_clone).await
    });

    // Trigger tools/call while hub1 is down -> proxy must retry, replay initialize + initialized,
    // obtain sid-11, and succeed on tools/call.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let call_resp = read_newline(&mut client_out).await;
    assert_eq!(call_resp["id"], json!(3));
    assert_eq!(
        call_resp["result"]["content"][0]["text"],
        "called:dm:sid-11"
    );

    let hub2_serve = restart_handle.await.unwrap();
    let calls = hub2_state.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].method, "initialize");
    assert_eq!(calls[0].session_id, None);
    assert_eq!(calls[1].method, "notifications/initialized");
    assert_eq!(calls[1].session_id.as_deref(), Some("sid-11"));
    assert_eq!(calls[2].method, "tools/call");
    assert_eq!(calls[2].session_id.as_deref(), Some("sid-11"));

    drop(client_in);
    let code = proxy_handle.await.unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub2_state.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-11".to_string()]
    );

    hub2_state.sse_shutdown.cancel();
    let _ = hub2_serve.await;
}

#[tokio::test]
async fn proxy_unreachable_hub_returns_jsonrpc_32000_and_redacts_token() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = listener.local_addr().unwrap();
    drop(listener);

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        format!("http://{dead_addr}/mcp"),
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 7, "method": "tools/list" }),
    )
    .await;
    let err_resp = read_newline(&mut client_out).await;
    assert_eq!(err_resp["id"], json!(7));
    assert_eq!(err_resp["error"]["code"], json!(-32000));
    let serialized = err_resp.to_string();
    assert!(
        !serialized.contains(TEST_TOKEN),
        "error response must never leak bearer token: {serialized}"
    );

    drop(client_in);
    let code = proxy_handle.await.unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
}

#[tokio::test]
async fn proxy_maps_http_401_to_32003_and_redacts_token() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    // Use a rejected client token; the mock hub echoes the presented Authorization header in its
    // 401 body so we prove the proxy actively redacts its bearer credential before emitting stdout.
    let wrong_token = "nxmcp_wrong_client_token";
    *hub.active_session.lock().unwrap() = None;
    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        wrong_token.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 9, "method": "initialize" }),
    )
    .await;
    let err_resp = read_newline(&mut client_out).await;
    assert_eq!(err_resp["id"], json!(9));
    assert_eq!(err_resp["error"]["code"], json!(-32003));
    let rendered = err_resp.to_string();
    assert!(!rendered.contains(wrong_token));
    assert!(rendered.contains("[REDACTED]"));

    drop(client_in);
    let code = proxy_handle.await.unwrap();
    assert_eq!(code, ExitCode::SUCCESS);

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_replays_initialize_when_active_session_returns_http_404() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    // Simulate a fast hub restart where the port is already back up but the prior session is gone.
    *hub.active_session.lock().unwrap() = None;

    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let call_resp = read_newline(&mut client_out).await;
    assert_eq!(call_resp["id"], json!(3));
    assert_eq!(call_resp["result"]["content"][0]["text"], "called:dm:sid-2");

    drop(client_in);
    let code = proxy_handle.await.unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-2".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[test]
fn proxy_cli_rejects_token_flag_and_non_loopback_urls() {
    let err = Cli::try_parse_from(["nexus", "mcp-proxy", "--token", "secret"]).unwrap_err();
    let rendered = err.to_string();
    assert!(
        rendered.contains("--token"),
        "expected unknown argument error for --token, got: {rendered}"
    );

    assert!(resolve_url(Some("http://127.0.0.1:4102/mcp")).is_ok());
    assert!(resolve_url(Some("http://localhost:4102/mcp")).is_ok());
    assert!(resolve_url(Some("http://[::1]:4102/mcp")).is_ok());
    assert!(resolve_url(Some("http://192.0.2.25:4102/mcp")).is_err());
    assert!(resolve_url(Some("https://127.0.0.1:4102/mcp")).is_err());
    assert!(resolve_url(Some("http://user:pass@127.0.0.1:4102/mcp")).is_err());
}

#[cfg(unix)]
#[test]
fn proxy_reads_bearer_token_from_unix_fd_and_closes_it() {
    use std::io::Write as _;
    use std::os::unix::io::FromRawFd;

    assert!(resolve_token_from_fd(-1).is_err());
    assert!(resolve_token_from_fd(0).is_err());
    assert!(resolve_token_from_fd(1).is_err());
    assert!(resolve_token_from_fd(2).is_err());

    let mut fds = [0_i32; 2];
    let rc = unsafe { libc::pipe(fds.as_mut_ptr()) };
    assert_eq!(rc, 0, "pipe() should succeed");
    let read_fd = fds[0];
    let write_fd = fds[1];
    assert!(read_fd > 2);

    {
        let mut writer = unsafe { std::fs::File::from_raw_fd(write_fd) };
        writer.write_all(b"nxmcp_from_fd_123\n").unwrap();
    }

    let token = resolve_token_from_fd(read_fd).expect("should read token from pipe FD");
    assert_eq!(token, "nxmcp_from_fd_123");

    // FD must have been closed by resolve_token_from_fd.
    let fcntl_rc = unsafe { libc::fcntl(read_fd, libc::F_GETFD) };
    assert_eq!(fcntl_rc, -1, "read_fd should be closed after reading");
}

#[tokio::test]
async fn proxy_dispatches_independent_ping_and_cancel_while_post_is_held() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    hub.hold_tool_call.store(true, Ordering::SeqCst);
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let init_resp = read_newline(&mut client_out).await;
    assert_eq!(init_resp["id"], json!(1));

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Start tools/call, which the mock hub holds open on tool_call_release.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), hub.tool_call_started.acquire())
        .await
        .expect("tools/call should reach mock hub")
        .unwrap();

    // Send independent ping while tools/call POST is still held; must reply immediately.
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 11, "method": "ping" }),
    )
    .await;
    let ping_resp = read_newline(&mut client_out).await;
    assert_eq!(ping_resp["id"], json!(11));
    assert_eq!(ping_resp["result"], json!({}));

    // Send notifications/cancelled while tools/call POST is still held; hub must receive it immediately.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 10 }
        }),
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), hub.cancel_received.acquire())
        .await
        .expect("notifications/cancelled should reach mock hub while POST is held")
        .unwrap();

    // Release held tools/call and verify its response arrives cleanly.
    hub.tool_call_release.add_permits(1);
    let call_resp = read_newline(&mut client_out).await;
    assert_eq!(call_resp["id"], json!(10));
    assert_eq!(call_resp["result"]["content"][0]["text"], "called:dm:sid-1");

    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(2), proxy_handle)
        .await
        .expect("proxy should exit cleanly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_handles_bidirectional_server_request_and_client_response_over_open_post_sse() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    hub.post_sse_behaviors
        .lock()
        .unwrap()
        .push_back(PostSseBehavior::BidirectionalRootsRequest);
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Trigger tools/call whose open POST SSE emits server request `roots/list` (id: "srv-1")
    // and blocks completion until the client JSON-RPC response arrives via a concurrent POST.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;

    let srv_req = read_newline(&mut client_out).await;
    assert_eq!(srv_req["id"], json!("srv-1"));
    assert_eq!(srv_req["method"], json!("roots/list"));

    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": "srv-1",
            "result": { "roots": [] }
        }),
    )
    .await;

    let call_resp = read_newline(&mut client_out).await;
    assert_eq!(call_resp["id"], json!(20));
    assert_eq!(call_resp["result"]["content"][0]["text"], "called:dm:sid-1");

    {
        let recorded = hub.client_responses.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0]["id"], json!("srv-1"));
        assert_eq!(recorded[0]["result"]["roots"], json!([]));
    }

    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(2), proxy_handle)
        .await
        .expect("proxy should exit cleanly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_eof_with_held_post_cancels_inflight_and_sends_delete() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    hub.hold_tool_call.store(true, Ordering::SeqCst);
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 30,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), hub.tool_call_started.acquire())
        .await
        .expect("held tools/call should reach mock hub")
        .unwrap();

    // Drop stdin (EOF) without releasing the held POST.
    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(1), proxy_handle)
        .await
        .expect("proxy must cancel held POST and exit promptly (< 1s) on stdin EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    let mut trailing = String::new();
    let n = client_out.read_line(&mut trailing).await.unwrap();
    assert_eq!(
        n, 0,
        "held tool must not complete or emit output: {trailing}"
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_shutdown_signal_with_held_post_cancels_inflight_and_sends_delete() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    hub.hold_tool_call.store(true, Ordering::SeqCst);
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown.clone(),
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 40,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let _ = tokio::time::timeout(Duration::from_secs(2), hub.tool_call_started.acquire())
        .await
        .expect("held tools/call should reach mock hub")
        .unwrap();

    // Simulate SIGTERM while stdin is still open and POST is held indefinitely.
    shutdown.cancel();
    let code = tokio::time::timeout(Duration::from_secs(1), proxy_handle)
        .await
        .expect("proxy must exit promptly (< 1s) on shutdown with held POST")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    let mut trailing = String::new();
    let n = client_out.read_line(&mut trailing).await.unwrap();
    assert_eq!(
        n, 0,
        "held tool must not complete or emit output on shutdown: {trailing}"
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_post_sse_truncation_and_oversize_emit_jsonrpc_error() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    {
        let mut q = hub.post_sse_behaviors.lock().unwrap();
        q.push_back(PostSseBehavior::TruncatedWithoutResponse);
        q.push_back(PostSseBehavior::OversizedEvent);
    }
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // 1. Truncated POST SSE EOF without delivering response for id 50 -> emits -32000 error.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 50,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let progress_notif = read_newline(&mut client_out).await;
    assert_eq!(progress_notif["method"], json!("notifications/progress"));
    let trunc_err = read_newline(&mut client_out).await;
    assert_eq!(trunc_err["id"], json!(50));
    assert_eq!(trunc_err["error"]["code"], json!(-32000));

    // 2. Oversized multi-line SSE event (> 16 MiB aggregate data_bytes) -> emits -32000 error.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 51,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": {} }
        }),
    )
    .await;
    let oversize_err = read_newline(&mut client_out).await;
    assert_eq!(oversize_err["id"], json!(51));
    assert_eq!(oversize_err["error"]["code"], json!(-32000));
    assert!(
        oversize_err["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("maximum frame size")),
        "expected frame size error message, got: {oversize_err}"
    );

    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(2), proxy_handle)
        .await
        .expect("proxy should exit cleanly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_full_capacity_32_held_calls_still_dispatches_responses_cancel_and_eof() {
    const FULL_CAPACITY: usize = 32;
    let (addr, hub, hub_handle) = spawn_hub().await;
    {
        let mut q = hub.post_sse_behaviors.lock().unwrap();
        for _ in 0..FULL_CAPACITY {
            q.push_back(PostSseBehavior::BidirectionalHeldUntilShutdown);
        }
    }
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(256 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(256 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Fill all 32 work-plane slots with open bidirectional POST SSE calls that stay held.
    for i in 0..FULL_CAPACITY {
        write_newline(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": 100 + i,
                "method": "tools/call",
                "params": { "name": "dm", "arguments": {} }
            }),
        )
        .await;
    }

    // Wait for all 32 server-to-client roots/list requests to arrive on proxy stdout.
    let mut seen_server_ids = std::collections::BTreeSet::new();
    for _ in 0..FULL_CAPACITY {
        let srv_req = read_newline(&mut client_out).await;
        assert_eq!(srv_req["method"], json!("roots/list"));
        let srv_id = srv_req["id"]
            .as_str()
            .expect("server request id should be string")
            .to_string();
        assert!(
            seen_server_ids.insert(srv_id),
            "duplicate server request id observed"
        );
    }
    assert_eq!(seen_server_ids.len(), FULL_CAPACITY);

    // 33rd work request while all 32 slots are held gets immediate -32000 overload error
    // without blocking stdin.
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 999, "method": "ping" }),
    )
    .await;
    let overload_err = read_newline(&mut client_out).await;
    assert_eq!(overload_err["id"], json!(999));
    assert_eq!(overload_err["error"]["code"], json!(-32000));
    assert!(
        overload_err["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("concurrency limit")),
        "expected concurrency limit error, got: {overload_err}"
    );

    // Control-plane progress while all 32 work calls remain held: cancellation + all 32
    // client JSON-RPC responses must still be read and POSTed to the hub.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 100, "reason": "full-capacity-cancel" }
        }),
    )
    .await;
    for srv_id in &seen_server_ids {
        write_newline(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": srv_id,
                "result": { "roots": [] }
            }),
        )
        .await;
    }

    let _cancel_permit =
        tokio::time::timeout(Duration::from_secs(2), hub.cancel_received.acquire())
            .await
            .expect("notifications/cancelled must reach hub while 32 work slots are held")
            .unwrap();
    let _resp_permits = tokio::time::timeout(
        Duration::from_secs(2),
        hub.client_response_received
            .acquire_many(FULL_CAPACITY as u32),
    )
    .await
    .expect("all 32 client JSON-RPC responses must reach hub while 32 work slots are held")
    .unwrap();
    assert_eq!(hub.client_responses.lock().unwrap().len(), FULL_CAPACITY);

    // EOF while all 32 work calls remain held must still drain/abort promptly and DELETE session.
    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(1), proxy_handle)
        .await
        .expect("proxy must exit promptly on EOF even while all 32 work slots are held")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

async fn assert_unread_bounded_stdout_get_sse_shutdown(trigger_eof: bool) {
    let (addr, hub, hub_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(16 * 1024);
    // Tiny 1 KiB stdout pipe so a single large GET SSE event fills it and blocks write_all.
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown.clone(),
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    let sse_notified = hub.sse_connected.notified();
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let init_resp = read_newline(&mut client_out).await;
    assert_eq!(init_resp["id"], json!(1));

    tokio::time::timeout(Duration::from_secs(2), sse_notified)
        .await
        .expect("background GET SSE listener should connect");

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Stop draining client_out while keeping the reader half alive, then push a GET SSE event
    // much larger than the 1 KiB duplex buffer so the SSE task blocks holding the stdout mutex.
    let huge_payload = json!({
        "jsonrpc": "2.0",
        "method": "notifications/tools/list_changed",
        "params": { "pad": "x".repeat(16 * 1024) }
    });
    {
        let tx = hub.sse_tx.lock().unwrap().clone().expect("sse_tx active");
        tx.send(format!("data: {huge_payload}\n\n")).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    if trigger_eof {
        drop(client_in);
    } else {
        shutdown.cancel();
    }

    let code = tokio::time::timeout(Duration::from_secs(1), proxy_handle)
        .await
        .expect("proxy must complete within bounded time despite unread full stdout pipe")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    // Draining the peer reader now must reach EOF promptly, proving the background GET SSE task
    // was cancelled/aborted and dropped its Arc<Mutex<stdout>> clone rather than surviving detached.
    let mut drained = Vec::new();
    tokio::time::timeout(
        Duration::from_millis(500),
        client_out.read_to_end(&mut drained),
    )
    .await
    .expect("stdout pipe must close promptly after proxy exits (no detached SSE writer)")
    .unwrap();
    assert!(
        !drained.is_empty(),
        "GET SSE writer should have partially filled the bounded stdout pipe before cancellation"
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_unread_bounded_stdout_with_get_sse_backpressure_shuts_down_cleanly() {
    assert_unread_bounded_stdout_get_sse_shutdown(false).await;
    assert_unread_bounded_stdout_get_sse_shutdown(true).await;
}

#[tokio::test]
async fn proxy_does_not_replay_side_effecting_tools_call_after_applied_disconnect() {
    // Raw TCP mock hub that answers initialize + notifications/initialized normally, then on the
    // first `tools/call` records the side effect as applied and abruptly drops the TCP connection
    // without writing an HTTP response. The proxy must report an explicit uncertain-outcome error
    // without replaying `tools/call`, and must still recover cleanly for subsequent requests.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let applied_count = Arc::new(AtomicUsize::new(0));
    let server_shutdown = CancellationToken::new();

    let applied_for_srv = applied_count.clone();
    let shutdown_for_srv = server_shutdown.clone();
    let srv_handle = tokio::spawn(async move {
        let mut sid_seq = 0usize;
        loop {
            let (mut sock, _) = tokio::select! {
                _ = shutdown_for_srv.cancelled() => break,
                res = listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(_) => break,
                }
            };
            let mut raw = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            let mut content_len = 0usize;
            loop {
                let n = match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                raw.extend_from_slice(&tmp[..n]);
                if header_end.is_none() {
                    if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = Some(pos + 4);
                        let hdrs = String::from_utf8_lossy(&raw[..pos]);
                        for line in hdrs.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.trim().eq_ignore_ascii_case("content-length") {
                                    content_len = v.trim().parse::<usize>().unwrap_or(0);
                                }
                            }
                        }
                    }
                }
                if let Some(end) = header_end {
                    if raw.len() >= end + content_len {
                        break;
                    }
                }
            }
            if raw.is_empty() {
                continue;
            }
            let req = String::from_utf8_lossy(&raw);
            if req.starts_with("GET ") {
                let _ = sock
                    .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
                continue;
            }
            if req.starts_with("DELETE ") {
                let _ = sock
                    .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    .await;
                continue;
            }
            let body = req.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
            let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            let method = parsed.get("method").and_then(Value::as_str).unwrap_or("");
            let id = parsed.get("id").cloned().unwrap_or(json!(1));
            if method == "initialize" {
                sid_seq += 1;
                let resp_body = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "serverInfo": { "name": "raw-mock", "version": "0.1.0" }
                    }
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: raw-sid-{sid_seq}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else if method == "notifications/initialized" {
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
            } else if method == "tools/call" {
                // Side effect applied BEFORE abrupt TCP disconnect!
                applied_for_srv.fetch_add(1, Ordering::SeqCst);
                drop(sock);
            } else if method == "ping" {
                let resp_body = json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {}
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    });

    let url = format!("http://{addr}/mcp");
    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let shutdown = CancellationToken::new();
    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 77,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": { "to": "triage", "body": "once" } }
        }),
    )
    .await;
    let err_resp = read_newline(&mut client_out).await;
    assert_eq!(err_resp["id"], json!(77));
    assert_eq!(err_resp["error"]["code"], json!(-32000));
    assert!(
        err_resp["error"]["message"]
            .as_str()
            .is_some_and(|m| m.contains("uncertain") && m.contains("not replayed")),
        "expected explicit uncertain non-replay error, got: {err_resp}"
    );
    assert_eq!(
        applied_count.load(Ordering::SeqCst),
        1,
        "side-effecting tools/call applied before disconnect must never be replayed"
    );

    // Subsequent call after uncertain disconnect recovers session cleanly.
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 78, "method": "ping" }),
    )
    .await;
    let ping_resp = read_newline(&mut client_out).await;
    assert_eq!(ping_resp["id"], json!(78));
    assert_eq!(ping_resp["result"], json!({}));

    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(2), proxy_handle)
        .await
        .expect("proxy should exit cleanly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);

    server_shutdown.cancel();
    let _ = srv_handle.await;
}

#[tokio::test]
async fn proxy_control_budget_saturation_64_held_controls_still_advances_work_and_eof() {
    const CONTROL_CAPACITY: usize = 64;
    let (addr, hub, hub_handle) = spawn_hub().await;
    hub.hold_control_posts.store(true, Ordering::SeqCst);
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(256 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(256 * 1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let _ = read_newline(&mut client_out).await;

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Fill all 64 control-plane slots with client JSON-RPC responses held open on the hub.
    for i in 0..CONTROL_CAPACITY {
        write_newline(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": format!("srv-held-{i}"),
                "result": { "roots": [] }
            }),
        )
        .await;
    }

    let _held = tokio::time::timeout(
        Duration::from_secs(2),
        hub.client_response_received
            .acquire_many(CONTROL_CAPACITY as u32),
    )
    .await
    .expect("all 64 held control POSTs should reach the mock hub")
    .unwrap();

    // 65th control frame while all 64 slots are stalled must not block the sole stdin reader;
    // a subsequent work request must still complete immediately.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 100, "reason": "overflow-control" }
        }),
    )
    .await;
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 777, "method": "ping" }),
    )
    .await;
    let ping_resp = tokio::time::timeout(Duration::from_secs(1), read_newline(&mut client_out))
        .await
        .expect("work request behind saturated 65th control frame must not stall");
    assert_eq!(ping_resp["id"], json!(777));
    assert_eq!(ping_resp["result"], json!({}));

    // EOF while all 64 control POSTs remain held must complete promptly and DELETE session.
    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(1), proxy_handle)
        .await
        .expect("proxy must exit promptly on EOF even when all 64 control slots are stalled")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn proxy_unread_bounded_stdout_direct_overload_and_parse_error_still_observes_eof() {
    const FULL_CAPACITY: usize = 32;
    let (addr, hub, hub_handle) = spawn_hub().await;
    hub.hold_tool_call.store(true, Ordering::SeqCst);
    let url = format!("http://{addr}/mcp");

    let (client_in_tx, proxy_in_rx) = tokio::io::duplex(256 * 1024);
    // Tiny 1 KiB stdout pipe so a single large GET SSE event fills it and holds the stdout mutex.
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(1024);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown,
    ));

    let mut client_in = client_in_tx;
    let mut client_out = BufReader::new(client_out_rx);

    let sse_notified = hub.sse_connected.notified();
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" }),
    )
    .await;
    let init_resp = read_newline(&mut client_out).await;
    assert_eq!(init_resp["id"], json!(1));

    tokio::time::timeout(Duration::from_secs(2), sse_notified)
        .await
        .expect("background GET SSE listener should connect");

    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Stop draining client_out while keeping the reader half alive, then fill stdout with a
    // 16 KiB GET SSE event so any direct reader-loop write queues behind the held stdout mutex.
    let huge_payload = json!({
        "jsonrpc": "2.0",
        "method": "notifications/tools/list_changed",
        "params": { "pad": "y".repeat(16 * 1024) }
    });
    {
        let tx = hub.sse_tx.lock().unwrap().clone().expect("sse_tx active");
        tx.send(format!("data: {huge_payload}\n\n")).unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Occupy all 32 work slots on the hub without touching stdout.
    for i in 0..FULL_CAPACITY {
        write_newline(
            &mut client_in,
            &json!({
                "jsonrpc": "2.0",
                "id": 200 + i,
                "method": "tools/call",
                "params": { "name": "dm", "arguments": {} }
            }),
        )
        .await;
    }
    let _held = tokio::time::timeout(
        Duration::from_secs(2),
        hub.tool_call_started.acquire_many(FULL_CAPACITY as u32),
    )
    .await
    .expect("all 32 held tools/call requests should reach the mock hub")
    .unwrap();

    // Queue direct reader-side replies (work-overload -32000 + parse-error -32700) behind the
    // blocked GET SSE writer, then close stdin (EOF) while stdout stays unread and live.
    write_newline(
        &mut client_in,
        &json!({ "jsonrpc": "2.0", "id": 999, "method": "ping" }),
    )
    .await;
    client_in.write_all(b"{not valid json\n").await.unwrap();
    client_in.flush().await.unwrap();
    drop(client_in);

    let code = tokio::time::timeout(Duration::from_secs(1), proxy_handle)
        .await
        .expect("proxy must observe EOF and exit promptly despite direct replies queued behind blocked stdout")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(
        hub.deleted_sessions.lock().unwrap().as_slice(),
        &["sid-1".to_string()]
    );

    // Drain stdout after exit to confirm no detached writer retained the duplex write half.
    let mut drained = Vec::new();
    tokio::time::timeout(Duration::from_secs(1), client_out.read_to_end(&mut drained))
        .await
        .expect("stdout should reach clean EOF once proxy exits")
        .unwrap();
    assert!(
        !drained.is_empty(),
        "expected partial buffered GET SSE output before teardown"
    );

    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}

#[tokio::test]
async fn notification_never_emits_unsolicited_reply_to_stdout() {
    let (addr, hub, hub_handle) = spawn_hub().await;
    let url = format!("http://{addr}/mcp");
    let (mut client_in, proxy_in_rx) = tokio::io::duplex(64 * 1024);
    let (proxy_out_tx, client_out_rx) = tokio::io::duplex(64 * 1024);
    let mut reader = BufReader::new(client_out_rx);
    let shutdown = CancellationToken::new();

    let proxy_handle = tokio::spawn(run_mcp_proxy_io(
        url,
        TEST_TOKEN.to_string(),
        BufReader::new(proxy_in_rx),
        proxy_out_tx,
        shutdown.clone(),
    ));

    // Handshake: initialize + notifications/initialized.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {}
        }),
    )
    .await;
    let init = read_newline(&mut reader).await;
    assert_eq!(init["id"], json!(1));

    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {}
        }),
    )
    .await;

    // Send a notification (`notifications/roots/list_changed`, no `id`) that the mock hub
    // answers with a 200 OK JSON-RPC -32601 error; proxy MUST suppress the unsolicited reply
    // and immediately answer the following ping cleanly.
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/roots/list_changed",
            "params": {}
        }),
    )
    .await;
    write_newline(
        &mut client_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ping",
            "params": {}
        }),
    )
    .await;

    let ping = read_newline(&mut reader).await;
    assert_eq!(
        ping,
        json!({ "jsonrpc": "2.0", "id": 2, "result": {} }),
        "expected ping response directly without any unsolicited error frame for notifications/roots/list_changed"
    );

    drop(client_in);
    let code = tokio::time::timeout(Duration::from_secs(2), proxy_handle)
        .await
        .expect("proxy should exit cleanly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    hub.sse_shutdown.cancel();
    let _ = hub_handle.await;
}
