//! Integration tests for MCP Hub preflight warming, post-start verification, automatic retry,
//! and plain-words warning reporting when a headless ACP agent starts with a slow or broken hub.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_common::{preflight_warm_mcp_hub, McpHubLaunchConfig, McpHubPreflightOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn fake_acp_command() -> HarnessCommand {
    HarnessCommand {
        program: env!("CARGO_BIN_EXE_fake_acp_agent").to_string(),
        args: Vec::new(),
        cwd: None,
        env: Vec::new(),
    }
}

fn hub_config(port: u16, token: &str) -> McpHubLaunchConfig {
    McpHubLaunchConfig {
        hub_url: format!("http://127.0.0.1:{port}/mcp"),
        token: token.to_string(),
        suppressed_servers: Vec::new(),
        auto_approve_tools: Vec::new(),
    }
}

fn launch_ctx_with_hub(hub: McpHubLaunchConfig) -> LaunchCtx {
    LaunchCtx {
        mcp_hub: Some(hub),
        ..LaunchCtx::default()
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<(String, String, String)> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut buf).await.ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let header_text = String::from_utf8_lossy(&raw[..header_end]).to_string();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next()?.to_string();
    let method = request_line.split_whitespace().next()?.to_string();
    let mut auth = String::new();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            match name.trim().to_ascii_lowercase().as_str() {
                "authorization" => auth = val.trim().to_string(),
                "content-length" => {
                    content_length = val.trim().parse::<usize>().unwrap_or(0);
                }
                _ => {}
            }
        }
    }
    let mut body = raw[header_end + 4..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut buf).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&buf[..n]);
    }
    let body_text = String::from_utf8_lossy(&body[..body.len().min(content_length)]).to_string();
    Some((method, auth, body_text))
}

async fn write_http_response(
    stream: &mut tokio::net::TcpStream,
    status: &str,
    content_type: &str,
    extra_headers: &str,
    body: &str,
) {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.flush().await;
}

/// Starts a loopback mock MCP Hub that behaves according to `handler_mode`:
/// - `fail_init_attempts`: return HTTP 503 for the first N `initialize` requests.
/// - `slow_init_attempts`: sleep `slow_delay` before answering the first N `initialize` requests.
/// - `sse_mode`: respond to `initialize` and `tools/list` using `text/event-stream`.
/// - `expected_token`: bearer token required on requests.
async fn spawn_mock_mcp_hub(
    fail_init_attempts: usize,
    slow_init_attempts: usize,
    slow_delay: Duration,
    sse_mode: bool,
    expected_token: String,
    tool_count: usize,
) -> (u16, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock hub");
    let port = listener.local_addr().expect("mock hub addr").port();
    let init_calls = Arc::new(AtomicUsize::new(0));
    let list_calls = Arc::new(AtomicUsize::new(0));
    let init_counter = init_calls.clone();
    let list_counter = list_calls.clone();

    tokio::spawn(async move {
        let expected_auth = format!("Bearer {expected_token}");
        let tools_json: Vec<serde_json::Value> = (0..tool_count)
            .map(|i| {
                serde_json::json!({
                    "name": format!("tool_{i}"),
                    "description": "mock tool",
                    "inputSchema": { "type": "object" }
                })
            })
            .collect();

        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let init_counter = init_counter.clone();
            let list_counter = list_counter.clone();
            let expected_auth = expected_auth.clone();
            let tools_json = tools_json.clone();
            tokio::spawn(async move {
                let Some((http_method, auth, body)) = read_http_request(&mut stream).await else {
                    return;
                };
                if auth != expected_auth {
                    write_http_response(
                        &mut stream,
                        "401 Unauthorized",
                        "application/json",
                        "",
                        r#"{"error":"unauthorized"}"#,
                    )
                    .await;
                    return;
                }
                if http_method == "DELETE" {
                    write_http_response(&mut stream, "204 No Content", "text/plain", "", "").await;
                    return;
                }
                let Ok(rpc) = serde_json::from_str::<serde_json::Value>(&body) else {
                    write_http_response(
                        &mut stream,
                        "400 Bad Request",
                        "application/json",
                        "",
                        r#"{"error":"bad json"}"#,
                    )
                    .await;
                    return;
                };
                let rpc_method = rpc.get("method").and_then(|v| v.as_str()).unwrap_or("");
                match rpc_method {
                    "initialize" => {
                        let attempt = init_counter.fetch_add(1, Ordering::SeqCst);
                        if attempt < fail_init_attempts {
                            write_http_response(
                                &mut stream,
                                "503 Service Unavailable",
                                "application/json",
                                "",
                                r#"{"error":"hub warming up"}"#,
                            )
                            .await;
                            return;
                        }
                        if attempt < slow_init_attempts {
                            tokio::time::sleep(slow_delay).await;
                        }
                        let payload = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": rpc.get("id").cloned().unwrap_or(serde_json::json!(1)),
                            "result": {
                                "protocolVersion": "2025-03-26",
                                "capabilities": { "tools": {} },
                                "serverInfo": { "name": "mock-hub", "version": "0" }
                            }
                        })
                        .to_string();
                        if sse_mode {
                            let sse = format!("event: message\ndata: {payload}\n\n");
                            write_http_response(
                                &mut stream,
                                "200 OK",
                                "text/event-stream",
                                "Mcp-Session-Id: sess-mock\r\n",
                                &sse,
                            )
                            .await;
                        } else {
                            write_http_response(
                                &mut stream,
                                "200 OK",
                                "application/json",
                                "Mcp-Session-Id: sess-mock\r\n",
                                &payload,
                            )
                            .await;
                        }
                    }
                    "notifications/initialized" => {
                        write_http_response(&mut stream, "202 Accepted", "text/plain", "", "")
                            .await;
                    }
                    "tools/list" => {
                        list_counter.fetch_add(1, Ordering::SeqCst);
                        let payload = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": rpc.get("id").cloned().unwrap_or(serde_json::json!(2)),
                            "result": {
                                "tools": tools_json
                            }
                        })
                        .to_string();
                        if sse_mode {
                            let sse = format!("event: message\ndata: {payload}\n\n");
                            write_http_response(
                                &mut stream,
                                "200 OK",
                                "text/event-stream",
                                "",
                                &sse,
                            )
                            .await;
                        } else {
                            write_http_response(
                                &mut stream,
                                "200 OK",
                                "application/json",
                                "",
                                &payload,
                            )
                            .await;
                        }
                    }
                    _ => {
                        write_http_response(
                            &mut stream,
                            "404 Not Found",
                            "application/json",
                            "",
                            r#"{"error":"unknown method"}"#,
                        )
                        .await;
                    }
                }
            });
        }
    });

    (port, init_calls, list_calls)
}

#[tokio::test]
async fn preflight_warms_slow_hub_on_retry() {
    let token = "nxmcp_test_token_slow";
    let (port, init_calls, list_calls) = spawn_mock_mcp_hub(
        0,
        1,
        Duration::from_millis(250),
        false,
        token.to_string(),
        2,
    )
    .await;

    let cfg = hub_config(port, token);
    let opts = McpHubPreflightOptions {
        max_attempts: 2,
        attempt_timeout: Duration::from_millis(100),
        retry_backoff: Duration::from_millis(20),
    };
    let res = preflight_warm_mcp_hub(&cfg, opts)
        .await
        .expect("second preflight attempt should warm the hub");
    assert_eq!(res.tool_count, 2);
    assert_eq!(res.attempts, 2);
    assert!(init_calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn preflight_rejects_non_loopback_and_supports_sse() {
    let non_loopback = McpHubLaunchConfig {
        hub_url: "http://example.com:4102/mcp".to_string(),
        token: "nxmcp_test_token".to_string(),
        suppressed_servers: Vec::new(),
        auto_approve_tools: Vec::new(),
    };
    let err = preflight_warm_mcp_hub(&non_loopback, McpHubPreflightOptions::default())
        .await
        .expect_err("non-loopback hub URL must be rejected");
    assert_eq!(err.attempts, 0);

    let token = "nxmcp_test_token_sse";
    let (port, _init_calls, _list_calls) =
        spawn_mock_mcp_hub(0, 0, Duration::ZERO, true, token.to_string(), 1).await;
    let res = preflight_warm_mcp_hub(
        &hub_config(port, token),
        McpHubPreflightOptions::single_check(Duration::from_secs(2)),
    )
    .await
    .expect("SSE response should parse cleanly");
    assert_eq!(res.tool_count, 1);
    assert_eq!(res.attempts, 1);
}

#[tokio::test]
async fn session_open_verifies_tools_in_background_without_reloading() {
    let token = "nxmcp_test_token_bg_ok";
    let (port, init_calls, list_calls) =
        spawn_mock_mcp_hub(0, 0, Duration::ZERO, false, token.to_string(), 2).await;

    let engine = AcpEngine::new().with_mcp_preflight_options(McpHubPreflightOptions {
        max_attempts: 1,
        attempt_timeout: Duration::from_millis(500),
        retry_backoff: Duration::from_millis(10),
    });
    engine
        .spawn_and_initialize(&fake_acp_command())
        .await
        .expect("spawn fake acp agent");

    let ctx = launch_ctx_with_hub(hub_config(port, token));
    engine
        .new_session(None, &ctx)
        .await
        .expect("new_session should succeed without blocking on MCP hub");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(s) = engine.mcp_tools_status() {
            break s;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "background MCP check did not populate mcp_tools_status"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(status.connected, "expected tools connected: {status:?}");
    assert_eq!(status.tool_count, 2);
    assert!(
        !status.retried,
        "background check must never reload the session: {status:?}"
    );
    assert!(status.warning.is_none());
    assert_eq!(init_calls.load(Ordering::SeqCst), 1);
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);

    engine.kill().await;
}

#[tokio::test]
async fn session_open_reports_plain_warning_in_background_when_hub_stays_unavailable() {
    let token = "nxmcp_test_token_broken";
    let (port, init_calls, _list_calls) =
        spawn_mock_mcp_hub(100, 0, Duration::ZERO, false, token.to_string(), 2).await;

    let engine = AcpEngine::new().with_mcp_preflight_options(McpHubPreflightOptions {
        max_attempts: 1,
        attempt_timeout: Duration::from_millis(300),
        retry_backoff: Duration::from_millis(10),
    });
    engine
        .spawn_and_initialize(&fake_acp_command())
        .await
        .expect("spawn fake acp agent");

    let ctx = launch_ctx_with_hub(hub_config(port, token));
    engine
        .new_session(None, &ctx)
        .await
        .expect("new_session should complete immediately even when hub is down");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(s) = engine.mcp_tools_status() {
            break s;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "background MCP check did not record warning"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(
        !status.connected,
        "expected disconnected status: {status:?}"
    );
    assert_eq!(status.tool_count, 0);
    assert!(
        !status.retried,
        "background check must not reload session: {status:?}"
    );
    let warning = status.warning.expect("plain-words warning must be set");
    assert!(
        warning.contains("without its Nexus tools"),
        "unexpected warning text: {warning}"
    );
    assert_eq!(init_calls.load(Ordering::SeqCst), 1);
    engine.kill().await;
}

#[tokio::test]
async fn slow_20s_session_load_succeeds_even_when_tools_hub_never_answers() {
    // Blackhole TCP listener simulating an MCP tools hub that accepts connections and never replies.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blackhole hub");
    let port = listener.local_addr().unwrap().port();
    let _blackhole = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });

    let mut cmd = fake_acp_command();
    cmd.env
        .push(("FAKE_ACP_LOAD_DELAY_MS".to_string(), "20000".to_string()));

    let engine = AcpEngine::new().with_mcp_preflight_options(McpHubPreflightOptions {
        max_attempts: 1,
        attempt_timeout: Duration::from_millis(400),
        retry_backoff: Duration::from_millis(10),
    });
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn slow fake acp agent");

    let ctx = launch_ctx_with_hub(hub_config(port, "nxmcp_blackhole"));
    let started = tokio::time::Instant::now();
    engine
        .load_session("rk_slow_20s", None, &ctx)
        .await
        .expect("20s session/load must succeed without being delayed or reloaded by silent hub");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_secs(19) && elapsed < Duration::from_secs(26),
        "load_session should reflect only the 20s load (no preflight delay, no reload), took {elapsed:?}"
    );
    assert!(
        engine.is_connected().await,
        "loaded session must remain alive"
    );

    // Background tools check finishes after open and records warning without touching the session.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(s) = engine.mcp_tools_status() {
            break s;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "background MCP check did not finish"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(!status.connected);
    assert!(!status.retried);
    assert!(status.warning.is_some());
    assert!(
        engine.is_connected().await,
        "session must stay alive after background check warning"
    );
    engine.kill().await;
}

#[tokio::test]
async fn new_and_resume_start_immediately_with_warning_when_tools_hub_never_answers() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind blackhole hub");
    let port = listener.local_addr().unwrap().port();
    let _blackhole = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    let ctx = launch_ctx_with_hub(hub_config(port, "nxmcp_silent"));

    // 1. New headless session starts immediately without blocking on the silent hub.
    let new_engine = AcpEngine::new().with_mcp_preflight_options(McpHubPreflightOptions {
        max_attempts: 1,
        attempt_timeout: Duration::from_millis(300),
        retry_backoff: Duration::from_millis(10),
    });
    new_engine
        .spawn_and_initialize(&fake_acp_command())
        .await
        .expect("spawn fake acp for new");
    let t_new = tokio::time::Instant::now();
    new_engine
        .new_session(None, &ctx)
        .await
        .expect("new_session must start without blocking on silent hub");
    assert!(
        t_new.elapsed() < Duration::from_secs(2),
        "new_session must not wait on silent hub; took {:?}",
        t_new.elapsed()
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let new_status = loop {
        if let Some(s) = new_engine.mcp_tools_status() {
            break s;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!new_status.connected);
    assert!(!new_status.retried);
    assert!(new_status.warning.is_some());
    assert!(new_engine.is_connected().await);
    new_engine.kill().await;

    // 2. Resume headless session starts immediately without blocking on the silent hub.
    let mut resume_cmd = fake_acp_command();
    resume_cmd
        .env
        .push(("FAKE_ACP_ADVERTISE_RESUME".to_string(), "1".to_string()));
    let resume_engine = AcpEngine::new().with_mcp_preflight_options(McpHubPreflightOptions {
        max_attempts: 1,
        attempt_timeout: Duration::from_millis(300),
        retry_backoff: Duration::from_millis(10),
    });
    resume_engine
        .spawn_and_initialize(&resume_cmd)
        .await
        .expect("spawn fake acp for resume");
    let t_res = tokio::time::Instant::now();
    resume_engine
        .resume_session("rk_resume_silent", None, &ctx)
        .await
        .expect("resume_session must start without blocking on silent hub");
    assert!(
        t_res.elapsed() < Duration::from_secs(2),
        "resume_session must not wait on silent hub; took {:?}",
        t_res.elapsed()
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let res_status = loop {
        if let Some(s) = resume_engine.mcp_tools_status() {
            break s;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!res_status.connected);
    assert!(!res_status.retried);
    assert!(res_status.warning.is_some());
    assert!(resume_engine.is_connected().await);
    resume_engine.kill().await;
}
