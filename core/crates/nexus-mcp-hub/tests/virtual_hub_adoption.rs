//! Grants Slice 2b real-binary integration proof: virtual Hub adoption of stdio + HTTP MCP
//! servers with vaulted credentials, per-agent default parity, live `notifications/tools/list_changed`
//! toggles (no restart), and Hub restart persistence.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use futures::StreamExt;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::ipc::{call_hub_ipc_socket, serve_hub_ipc_socket, DEFAULT_HUB_IPC_TIMEOUT};
use nexus_mcp_hub::types::CallerOrigin;
use nexus_mcp_hub::{HubConfig, McpHub};

const HTTP_API_SECRET: &str = "super-secret-pixellab-key-9999";
const STDIO_ENV_SECRET: &str = "super-secret-stdio-env-7777";

async fn send_mcp(
    hub: &Arc<McpHub>,
    token: &str,
    session_id: Option<&str>,
    body: Value,
) -> (StatusCode, Option<String>, Value) {
    let app = hub.router();
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("accept", "application/json");
    if let Some(sid) = session_id {
        builder = builder.header(MCP_SESSION_HEADER, sid);
    }
    let req = builder
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let sid = resp
        .headers()
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, sid, val)
}

async fn init_session(hub: &Arc<McpHub>, token: &str) -> String {
    let (status, sid, _) = send_mcp(
        hub,
        token,
        None,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-harness", "version": "1.0" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    sid.expect("initialize must return Mcp-Session-Id")
}

async fn spawn_real_http_mcp_server() -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/mcp",
        post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            let auth = headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if auth != format!("Bearer {HTTP_API_SECRET}") {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "error": "missing or invalid upstream API key" })),
                );
            }
            let id = body.get("id").cloned().unwrap_or(Value::Null);
            let method = body.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "initialize" => (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "fake-pixellab", "version": "1.0" }
                        }
                    })),
                ),
                "notifications/initialized" => (StatusCode::OK, Json(json!({}))),
                "tools/list" => (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [{
                                "name": "render",
                                "description": "Render pixel sprite",
                                "inputSchema": { "type": "object" },
                                "annotations": { "readOnlyHint": true }
                            }]
                        }
                    })),
                ),
                "tools/call" => {
                    let prompt = body["params"]["arguments"]["prompt"]
                        .as_str()
                        .unwrap_or("empty");
                    (
                        StatusCode::OK,
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": format!("rendered:{prompt}") }],
                                "isError": false
                            }
                        })),
                    )
                }
                _ => (
                    StatusCode::OK,
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "method not found" }
                    })),
                ),
            }
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/mcp"), task)
}

fn write_real_stdio_mcp_script(dir: &std::path::Path) -> std::path::PathBuf {
    let script_path = dir.join("fake_stdio_mcp.py");
    let script = r#"#!/usr/bin/python3
import json, os, sys

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    req = json.loads(line)
    req_id = req.get("id")
    method = req.get("method", "")
    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fake-stdio", "version": "1.0"},
            },
        }
        print(json.dumps(resp), flush=True)
    elif method == "notifications/initialized":
        continue
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [{
                    "name": "ping",
                    "description": "Echo ping with env verification",
                    "inputSchema": {"type": "object"},
                    "annotations": {"readOnlyHint": True},
                }]
            },
        }
        print(json.dumps(resp), flush=True)
    elif method == "tools/call":
        msg = (req.get("params", {}).get("arguments") or {}).get("msg", "")
        has_secret = os.environ.get("UPSTREAM_SECRET") == "super-secret-stdio-env-7777"
        resp = {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{"type": "text", "text": f"stdio-pong:{msg}:secret={has_secret}"}],
                "isError": False,
            },
        }
        print(json.dumps(resp), flush=True)
"#;
    std::fs::write(&script_path, script).unwrap();
    std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    script_path
}

async fn drain_list_changed<S>(stream: &mut S) -> bool
where
    S: futures::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(chunk))) =
            tokio::time::timeout(Duration::from_millis(500), stream.next()).await
        {
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("notifications/tools/list_changed") {
                return true;
            }
        }
    }
    false
}

async fn flush_sse_backlog<S>(stream: &mut S)
where
    S: futures::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin,
{
    while let Ok(Some(Ok(_))) =
        tokio::time::timeout(Duration::from_millis(60), stream.next()).await
    {}
}

async fn list_tool_names(hub: &Arc<McpHub>, token: &str, sid: &str, id: u64) -> Vec<String> {
    let (status, _, val) = send_mcp(
        hub,
        token,
        Some(sid),
        json!({ "jsonrpc": "2.0", "id": id, "method": "tools/list", "params": {} }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    val["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_string))
        .collect()
}

#[tokio::test]
async fn adopt_stdio_and_http_with_vault_parity_live_list_changed_and_restart_reload() {
    let tmp = tempfile::Builder::new()
        .prefix("hub-s2b-")
        .tempdir_in("/tmp")
        .unwrap();
    let state_dir = tmp.path().join("mcp-hub");
    let sock_path = state_dir.join("hub.sock");
    let stdio_script = write_real_stdio_mcp_script(tmp.path());
    let (http_url, http_task) = spawn_real_http_mcp_server().await;

    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    let cfg = HubConfig {
        node_name: "desk".into(),
        bind_addr: "127.0.0.1:4102".parse().unwrap(),
        state_dir: Some(state_dir.clone()),
        admin_token: Some("admin-tok".into()),
        playwright: None,
        chrome_devtools: None,
    };
    let hub = McpHub::from_config_with_broker(&cfg, Arc::clone(&broker)).unwrap();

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

    // Issue tokens for two agents: a_claude (has both stdio + http) and a_codex (has stdio only).
    let issue = |aid: &str, sid: &str, name: &str| {
        let sock = sock_path.clone();
        let aid = aid.to_string();
        let sid = sid.to_string();
        let name = name.to_string();
        async move {
            let res = call_hub_ipc_socket(
                &sock,
                "tokens.issue",
                json!({
                    "agentId": aid,
                    "sessionId": sid,
                    "incarnationId": format!("inc_{sid}"),
                    "name": name,
                    "project": "proj",
                    "role": "agent",
                    "tier": "agent",
                    "tierVersion": 1,
                }),
                DEFAULT_HUB_IPC_TIMEOUT,
            )
            .await
            .unwrap()
            .unwrap();
            res["token"].as_str().unwrap().to_string()
        }
    };
    let tok_claude = issue("a_claude", "s_claude", "claude-agent").await;
    let tok_codex = issue("a_codex", "s_codex", "codex-agent").await;
    let sid_claude = init_session(&hub, &tok_claude).await;
    let sid_codex = init_session(&hub, &tok_codex).await;

    // Subscribe to live SSE notifications for `sid_claude` BEFORE adopting/toggling.
    let sse_req = Request::builder()
        .method(Method::GET)
        .uri("/mcp")
        .header("authorization", format!("Bearer {tok_claude}"))
        .header("accept", "text/event-stream")
        .header(MCP_SESSION_HEADER, &sid_claude)
        .body(Body::empty())
        .unwrap();
    let sse_resp = hub.router().oneshot(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_stream = sse_resp.into_body().into_data_stream();

    // 1. Adopt stdio server (`adopt-stdio`) for BOTH a_claude and a_codex.
    for aid in ["a_claude", "a_codex"] {
        let res = call_hub_ipc_socket(
            &sock_path,
            "providers.adopt",
            json!({
                "originalName": "adopt-stdio",
                "displayName": "Adopted Stdio",
                "source": "home:.codex/config.toml",
                "forAgentId": aid,
                "transport": {
                    "type": "stdio",
                    "command": "/usr/bin/python3",
                    "args": [stdio_script.to_string_lossy()],
                    "env": { "UPSTREAM_SECRET": STDIO_ENV_SECRET }
                }
            }),
            DEFAULT_HUB_IPC_TIMEOUT,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(res["adopted"], Value::Bool(true));
        assert_eq!(res["providerId"], Value::String("adopt_stdio".into()));
    }

    // 2. Adopt HTTP server (`pixellab`) ONLY for a_claude (with vaulted Authorization header).
    let adopt_http = call_hub_ipc_socket(
        &sock_path,
        "providers.adopt",
        json!({
            "originalName": "pixellab",
            "displayName": "PixelLab",
            "source": "home:.claude.json",
            "forAgentId": "a_claude",
            "transport": {
                "type": "http",
                "url": http_url,
                "headers": { "Authorization": format!("Bearer {HTTP_API_SECRET}") }
            }
        }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(adopt_http["adopted"], Value::Bool(true));
    assert_eq!(adopt_http["providerId"], Value::String("pixellab".into()));

    // Verify Condition 1: zero plaintext secrets anywhere on disk in state_dir or IPC output.
    for entry in std::fs::read_dir(&state_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let raw = std::fs::read(&path).unwrap();
            let lossy = String::from_utf8_lossy(&raw);
            assert!(
                !lossy.contains(HTTP_API_SECRET),
                "HTTP API key must NEVER appear in plaintext in {}",
                path.display()
            );
            assert!(
                !lossy.contains(STDIO_ENV_SECRET),
                "stdio secret env must NEVER appear in plaintext in {}",
                path.display()
            );
        }
    }
    let mode = std::fs::metadata(state_dir.join("adopted_providers.json"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "adopted_providers.json must be mode 0600");

    let listed_adopted = call_hub_ipc_socket(
        &sock_path,
        "providers.list_adopted",
        json!({}),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    let listed_json = listed_adopted.to_string();
    assert!(!listed_json.contains(HTTP_API_SECRET));
    assert!(!listed_json.contains(STDIO_ENV_SECRET));

    // Verify suppressed_servers includes both original names and normalized IDs.
    let suppressed = hub.suppressed_servers();
    assert!(suppressed.contains(&"adopt-stdio".to_string()));
    assert!(suppressed.contains(&"adopt_stdio".to_string()));
    assert!(suppressed.contains(&"pixellab".to_string()));

    // Verify Condition 2: per-agent default parity (a_claude sees BOTH; a_codex sees stdio ONLY).
    let claude_tools = list_tool_names(&hub, &tok_claude, &sid_claude, 10).await;
    assert!(claude_tools.contains(&"adopt_stdio__ping".to_string()));
    assert!(claude_tools.contains(&"pixellab__render".to_string()));

    let codex_tools = list_tool_names(&hub, &tok_codex, &sid_codex, 11).await;
    assert!(codex_tools.contains(&"adopt_stdio__ping".to_string()));
    assert!(
        !codex_tools.contains(&"pixellab__render".to_string()),
        "a_codex must NOT see pixellab before Owner toggles it on: {codex_tools:?}"
    );

    // Real calls through Hub succeed for a_claude (both stdio and HTTP with vaulted Bearer).
    let (_, _, stdio_call) = send_mcp(
        &hub,
        &tok_claude,
        Some(&sid_claude),
        json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": { "name": "adopt_stdio__ping", "arguments": { "msg": "hello" } }
        }),
    )
    .await;
    assert_eq!(stdio_call["result"]["isError"], Value::Bool(false));
    assert_eq!(
        stdio_call["result"]["content"][0]["text"],
        Value::String("stdio-pong:hello:secret=True".into())
    );

    let (_, _, http_call) = send_mcp(
        &hub,
        &tok_claude,
        Some(&sid_claude),
        json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": { "name": "pixellab__render", "arguments": { "prompt": "knight" } }
        }),
    )
    .await;
    assert_eq!(http_call["result"]["isError"], Value::Bool(false));
    assert_eq!(
        http_call["result"]["content"][0]["text"],
        Value::String("rendered:knight".into())
    );

    // a_codex calling pixellab__render is denied (-32003) before the operator grants it.
    let (_, _, codex_denied) = send_mcp(
        &hub,
        &tok_codex,
        Some(&sid_codex),
        json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": { "name": "pixellab__render", "arguments": { "prompt": "denied" } }
        }),
    )
    .await;
    assert_eq!(codex_denied["error"]["code"], -32003);

    // Drain initial adoption notifications completely so subsequent toggle assertions prove
    // each OFF/ON toggle itself emits a fresh `notifications/tools/list_changed`.
    assert!(drain_list_changed(&mut sse_stream).await);
    flush_sse_backlog(&mut sse_stream).await;

    // 3. Condition 5: Live toggle OFF -> ON for BOTH HTTP (`pixellab`) and stdio (`adopt_stdio`)
    //    with NO restart, verifying SSE `notifications/tools/list_changed`, `tools/list`, and `tools/call`.
    for (pid, wire) in [
        ("pixellab", "pixellab__render"),
        ("adopt_stdio", "adopt_stdio__ping"),
    ] {
        // Turn OFF globally.
        let off = call_hub_ipc_socket(
            &sock_path,
            "grants.set_global",
            json!({ "target": pid, "enabled": false, "actor": "operator:owner" }),
            DEFAULT_HUB_IPC_TIMEOUT,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(off["changed"], Value::Bool(true));
        assert!(
            drain_list_changed(&mut sse_stream).await,
            "turning {pid} OFF must emit notifications/tools/list_changed"
        );
        let tools_off = list_tool_names(&hub, &tok_claude, &sid_claude, 20).await;
        assert!(!tools_off.contains(&wire.to_string()));
        let (_, _, call_off) = send_mcp(
            &hub,
            &tok_claude,
            Some(&sid_claude),
            json!({
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools/call",
                "params": { "name": wire, "arguments": {} }
            }),
        )
        .await;
        assert_eq!(call_off["error"]["code"], -32003);

        // Turn back ON globally.
        let on = call_hub_ipc_socket(
            &sock_path,
            "grants.set_global",
            json!({ "target": pid, "enabled": true, "actor": "operator:owner" }),
            DEFAULT_HUB_IPC_TIMEOUT,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(on["changed"], Value::Bool(true));
        assert!(
            drain_list_changed(&mut sse_stream).await,
            "turning {pid} ON must emit notifications/tools/list_changed"
        );
        let tools_on = list_tool_names(&hub, &tok_claude, &sid_claude, 22).await;
        assert!(tools_on.contains(&wire.to_string()));
        let (_, _, call_on) = send_mcp(
            &hub,
            &tok_claude,
            Some(&sid_claude),
            json!({
                "jsonrpc": "2.0",
                "id": 23,
                "method": "tools/call",
                "params": { "name": wire, "arguments": { "prompt": "back", "msg": "back" } }
            }),
        )
        .await;
        assert_eq!(call_on["result"]["isError"], Value::Bool(false));
    }

    // 4. Operator explicitly grants `pixellab` to `a_codex` -> live unlock with zero restart.
    let eff_codex_before = hub
        .effective_grants_for("a_codex", CallerOrigin::Local)
        .await
        .unwrap();
    let pix_before = eff_codex_before
        .providers
        .iter()
        .find(|p| p.provider_id == "pixellab")
        .expect("pixellab present in effective_grants_for");
    assert!(!pix_before.allowed);
    assert!(pix_before.can_grant_for_agent);

    let _ = call_hub_ipc_socket(
        &sock_path,
        "grants.set",
        json!({ "agentId": "a_codex", "target": "pixellab", "effect": "allow", "actor": "operator:owner" }),
        DEFAULT_HUB_IPC_TIMEOUT,
    )
    .await
    .unwrap()
    .unwrap();
    let codex_tools_after = list_tool_names(&hub, &tok_codex, &sid_codex, 30).await;
    assert!(codex_tools_after.contains(&"pixellab__render".to_string()));

    // 5. Simulate Hub restart on the same state_dir -> adopted providers + vaulted secrets reload.
    let _ = shutdown_tx.send(true);
    let _ = ipc_task.await;
    drop(sse_stream);
    drop(hub);

    let hub2 = McpHub::from_config_with_broker(&cfg, Arc::clone(&broker)).unwrap();
    let sid_after_restart = init_session(&hub2, &tok_claude).await;
    let (_, _, http_after_restart) = send_mcp(
        &hub2,
        &tok_claude,
        Some(&sid_after_restart),
        json!({
            "jsonrpc": "2.0",
            "id": 40,
            "method": "tools/call",
            "params": { "name": "pixellab__render", "arguments": { "prompt": "restarted" } }
        }),
    )
    .await;
    assert_eq!(http_after_restart["result"]["isError"], Value::Bool(false));
    assert_eq!(
        http_after_restart["result"]["content"][0]["text"],
        Value::String("rendered:restarted".into())
    );

    http_task.abort();
}
