//! Slice 2D R2 integration, isolation, production bootstrap, and idle-reap tests for
//! [`SharedPlaywrightProvider`] (`--isolated`, 1 process, per-agent pinned upstream sessions,
//! 0 cookie/URL bleed, targeted `DELETE` on session close, SSE/JSON strict ID validation,
//! active-call reap pinning, `notifications/initialized` cleanup on failure, upstream `404`
//! recovery, production `HubConfig` registration, and idle reaping to 0 MB).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::browser_pool::{PlaywrightPoolConfig, SharedPlaywrightProvider};
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::tokens::IssueTokenRequest;
use nexus_mcp_hub::types::{McpProvider, DEFAULT_BROWSER_PROVIDER_ID};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::{HubConfig, McpHub};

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
            harness: Some("claude".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap()
        .token
}

#[cfg(unix)]
fn pid_exists(pid: u32) -> bool {
    let res = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if res == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[test]
fn shared_playwright_forbids_shared_browser_context_and_host_port_overrides() {
    for forbidden in [
        vec!["--shared-browser-context".to_string()],
        vec!["--shared-browser-context=true".to_string()],
        vec!["--port".to_string(), "9999".to_string()],
        vec!["--port=9999".to_string()],
        vec!["--host".to_string(), "0.0.0.0".to_string()],
        vec!["--host=0.0.0.0".to_string()],
    ] {
        let res = SharedPlaywrightProvider::new(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright".into(),
            command: "playwright-mcp".into(),
            args: forbidden.clone(),
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 60,
            browser_idle_ttl_sec: 60,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        });
        assert!(
            res.is_err(),
            "PlaywrightPoolConfig must reject forbidden args {forbidden:?}"
        );
    }
}

/// Hermetic Python fake `@playwright/mcp --isolated` Streamable HTTP server.
fn fake_playwright_script(
    renderer_pid_file: &std::path::Path,
    delete_log_file: &std::path::Path,
    expire_once_flag: bool,
) -> String {
    format!(
        r#"import http.server, json, os, subprocess, sys, threading, uuid

assert "--isolated" in sys.argv, f"missing --isolated in {{sys.argv}}"
assert "--shared-browser-context" not in sys.argv, "forbidden --shared-browser-context"
host = sys.argv[sys.argv.index("--host") + 1]
port = int(sys.argv[sys.argv.index("--port") + 1])
assert host == "127.0.0.1"

# Spawn a simulated Chromium renderer child in the SAME process group to prove -pgid reaping.
renderer = subprocess.Popen(
    ["python3", "-c", "import os, sys, time; open(sys.argv[1], 'w').write(str(os.getpid())); time.sleep(60)", {rpid:?}],
    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
)

lock = threading.Lock()
sessions = {{}}  # sid -> {{"url": None, "cookies": {{}}}}
expire_once = [{exp_once}]
delete_log = {dlog:?}

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send_json(self, code, obj, sid=None):
        raw = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        if sid:
            self.send_header("Mcp-Session-Id", sid)
        self.end_headers()
        self.wfile.write(raw)

    def _send_sse(self, code, obj, sid=None):
        raw = ("event: message\ndata: " + json.dumps(obj) + "\n\n").encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(raw)))
        if sid:
            self.send_header("Mcp-Session-Id", sid)
        self.end_headers()
        self.wfile.write(raw)

    def do_DELETE(self):
        sid = self.headers.get("Mcp-Session-Id")
        with lock:
            if sid and sid in sessions:
                sessions.pop(sid, None)
                with open(delete_log, "a") as f:
                    f.write(sid + "\n")
        self.send_response(204)
        self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        mid = body.get("id")
        method = body.get("method")
        sid = self.headers.get("Mcp-Session-Id")

        if method == "initialize":
            new_sid = "pw_" + uuid.uuid4().hex[:12]
            with lock:
                sessions[new_sid] = {{"url": None, "cookies": {{}}}}
            self._send_json(200, {{
                "jsonrpc": "2.0",
                "id": mid,
                "result": {{
                    "protocolVersion": "2025-03-26",
                    "capabilities": {{"tools": {{}}}},
                    "serverInfo": {{"name": "fake-playwright", "version": "0.0.86"}}
                }}
            }}, sid=new_sid)
            return

        if method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return

        with lock:
            if not sid or sid not in sessions:
                self._send_json(404, {{"jsonrpc": "2.0", "id": mid, "error": {{"code": -32001, "message": "session not found"}}}})
                return
            if method == "tools/call" and expire_once[0]:
                expire_once[0] = False
                sessions.pop(sid, None)
                self._send_json(404, {{"jsonrpc": "2.0", "id": mid, "error": {{"code": -32001, "message": "expired once"}}}})
                return

        if method == "tools/list":
            self._send_json(200, {{
                "jsonrpc": "2.0",
                "id": mid,
                "result": {{
                    "tools": [
                        {{"name": "browser_navigate", "description": "Navigate isolated context", "inputSchema": {{"type": "object", "properties": {{"url": {{"type": "string"}}}}}}}},
                        {{"name": "browser_set_cookie", "description": "Set cookie in isolated context", "inputSchema": {{"type": "object", "properties": {{"name": {{"type": "string"}}, "value": {{"type": "string"}}}}}}}},
                        {{"name": "browser_state", "description": "Read isolated context state", "inputSchema": {{"type": "object"}}}}
                    ]
                }}
            }})
            return

        if method == "tools/call":
            params = body.get("params", {{}})
            tname = params.get("name")
            args = params.get("arguments", {{}})
            with lock:
                ctx = sessions[sid]
                if tname == "browser_navigate":
                    ctx["url"] = args.get("url")
                elif tname == "browser_set_cookie":
                    ctx["cookies"][args.get("name")] = args.get("value")
                snap = {{"pid": os.getpid(), "upstreamSid": sid, "url": ctx["url"], "cookies": dict(ctx["cookies"])}}
            # Respond via `text/event-stream` on browser_state to exercise SSE response parsing too!
            payload = {{
                "jsonrpc": "2.0",
                "id": mid,
                "result": {{
                    "content": [{{"type": "text", "text": json.dumps(snap)}}],
                    "structuredContent": snap,
                    "isError": False
                }}
            }}
            if tname == "browser_state":
                self._send_sse(200, payload)
            else:
                self._send_json(200, payload)
            return

        self._send_json(200, {{"jsonrpc": "2.0", "id": mid, "result": {{}}}})

server = http.server.ThreadingHTTPServer((host, port), Handler)
server.serve_forever()
"#,
        rpid = renderer_pid_file.to_string_lossy(),
        dlog = delete_log_file.to_string_lossy(),
        exp_once = if expire_once_flag { "True" } else { "False" },
    )
}

#[cfg(unix)]
#[tokio::test]
async fn shared_playwright_single_process_per_agent_isolated_contexts_delete_and_idle_reap() {
    let dir = tempfile::tempdir().unwrap();
    let renderer_pid_file = dir.path().join("renderer.pid");
    let delete_log_file = dir.path().join("deletes.log");
    let script = fake_playwright_script(&renderer_pid_file, &delete_log_file, false);

    let pw = Arc::new(
        SharedPlaywrightProvider::new(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright Browser".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script],
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 1,
            browser_idle_ttl_sec: 1,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        })
        .unwrap(),
    );

    // Zero processes spawned at startup (lazy!).
    assert_eq!(pw.spawn_count(), 0);
    assert!(pw.current_pid().await.is_none());

    let hub = test_hub();
    hub.register_provider(Arc::clone(&pw) as _).unwrap();

    // Start real hub service loop with 100ms background reaper.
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

    let tok_a = issue_caller(&hub, "a_alpha", "alpha");
    let tok_b = issue_caller(&hub, "a_beta", "beta");

    // Initialize MCP sessions for both agents.
    let (_, hdr_a, _) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_a),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    let sid_a = hdr_a.get(MCP_SESSION_HEADER).unwrap().to_str().unwrap().to_string();

    let (_, hdr_b, _) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_b),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    let sid_b = hdr_b.get(MCP_SESSION_HEADER).unwrap().to_str().unwrap().to_string();

    // Both agents navigate different URLs and set different cookies concurrently.
    let (nav_a, nav_b) = tokio::join!(
        send_req(
            &hub,
            Method::POST,
            "/mcp",
            Some(&tok_a),
            Some(&sid_a),
            Some(json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "playwright__browser_navigate", "arguments": { "url": "https://alpha.local" } }
            })),
        ),
        send_req(
            &hub,
            Method::POST,
            "/mcp",
            Some(&tok_b),
            Some(&sid_b),
            Some(json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "playwright__browser_navigate", "arguments": { "url": "https://beta.local" } }
            })),
        )
    );
    assert_eq!(nav_a.0, StatusCode::OK);
    assert_eq!(nav_b.0, StatusCode::OK);

    let pid_a = nav_a.2["result"]["structuredContent"]["pid"].as_u64().unwrap();
    let pid_b = nav_b.2["result"]["structuredContent"]["pid"].as_u64().unwrap();
    let up_sid_a = nav_a.2["result"]["structuredContent"]["upstreamSid"]
        .as_str()
        .unwrap()
        .to_string();
    let up_sid_b = nav_b.2["result"]["structuredContent"]["upstreamSid"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(pid_a, pid_b, "both agents MUST share 1 single Playwright process");
    assert_ne!(up_sid_a, up_sid_b, "agents MUST get distinct isolated upstream BrowserContexts");
    assert_eq!(pw.spawn_count(), 1);
    assert_eq!(pw.active_context_count(), 2);

    // Each agent sets its own private cookie.
    let _ = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_a),
        Some(&sid_a),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "playwright__browser_set_cookie", "arguments": { "name": "who", "value": "alpha_secret" } }
        })),
    )
    .await;
    let _ = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_b),
        Some(&sid_b),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "playwright__browser_set_cookie", "arguments": { "name": "who", "value": "beta_secret" } }
        })),
    )
    .await;

    // Verify 0 cookie/URL bleed (via SSE `browser_state` response!).
    let (_, _, state_a) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_a),
        Some(&sid_a),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "playwright__browser_state", "arguments": {} }
        })),
    )
    .await;
    let (_, _, state_b) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_b),
        Some(&sid_b),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "playwright__browser_state", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(state_a["result"]["structuredContent"]["url"], "https://alpha.local");
    assert_eq!(state_a["result"]["structuredContent"]["cookies"]["who"], "alpha_secret");
    assert_eq!(state_b["result"]["structuredContent"]["url"], "https://beta.local");
    assert_eq!(state_b["result"]["structuredContent"]["cookies"]["who"], "beta_secret");

    // Capture simulated Chromium renderer child PID.
    let wait_rpid = tokio::time::Instant::now() + Duration::from_secs(2);
    while !renderer_pid_file.exists() && tokio::time::Instant::now() < wait_rpid {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let renderer_pid: u32 = std::fs::read_to_string(&renderer_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(pid_exists(renderer_pid));

    // Close Agent A's session via `DELETE /mcp` -> tears down ONLY Agent A's upstream context!
    let (del_st, _, _) = send_req(
        &hub,
        Method::DELETE,
        "/mcp",
        Some(&tok_a),
        Some(&sid_a),
        None,
    )
    .await;
    assert_eq!(del_st, StatusCode::NO_CONTENT);
    assert_eq!(pw.active_context_count(), 1);
    let deletes = std::fs::read_to_string(&delete_log_file).unwrap();
    assert!(deletes.contains(&up_sid_a), "Agent A upstream context must be DELETEd");
    assert!(!deletes.contains(&up_sid_b), "Agent B upstream context must stay intact");

    // Agent B's isolated state is completely unaffected!
    let (_, _, state_b2) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_b),
        Some(&sid_b),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "playwright__browser_state", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(state_b2["result"]["structuredContent"]["cookies"]["who"], "beta_secret");

    // Service-owned background reaper automatically reaps idle Agent B context AND then the whole
    // browser process group (including simulated Chromium renderer child PID!) -> 0 MB idle!
    let reap_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while (pw.current_pid().await.is_some() || pid_exists(renderer_pid))
        && tokio::time::Instant::now() < reap_deadline
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(pw.active_context_count(), 0);
    assert!(
        pw.current_pid().await.is_none(),
        "idle browser server must be reaped to 0 processes"
    );
    assert!(
        !pid_exists(renderer_pid),
        "simulated Chromium renderer child PID {renderer_pid} must be reaped via -pgid"
    );

    let _ = stop_tx.send(());
    server_task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn shared_playwright_recovers_transparently_on_upstream_404_session_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let script = fake_playwright_script(
        &dir.path().join("r404.pid"),
        &dir.path().join("d404.log"),
        true,
    );
    let pw = Arc::new(
        SharedPlaywrightProvider::new(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright Browser".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script],
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 0,
            browser_idle_ttl_sec: 0,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        })
        .unwrap(),
    );
    let hub = test_hub();
    hub.register_provider(Arc::clone(&pw) as _).unwrap();
    let tok = issue_caller(&hub, "a_reinit", "reinit_agent");

    // First tools/call hits simulated upstream 404 once -> provider transparently re-initializes
    // its pinned upstream context and succeeds on the very same call!
    let (st, _, resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "playwright__browser_navigate", "arguments": { "url": "https://recovered.local" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["result"]["structuredContent"]["url"], "https://recovered.local");

    pw.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn from_config_registers_shared_playwright_provider_lazily_and_advertises_suppression() {
    let dir = tempfile::tempdir().unwrap();
    let rpid = dir.path().join("cfg-renderer.pid");
    let dlog = dir.path().join("cfg-deletes.log");
    let cfg = HubConfig {
        node_name: "desk".into(),
        bind_addr: "127.0.0.1:4102".parse().unwrap(),
        state_dir: Some(dir.path().to_path_buf()),
        admin_token: Some("admin-secret".into()),
        chrome_devtools: None,
        playwright: Some(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright Browser".into(),
            command: "python3".into(),
            args: vec![
                "-u".into(),
                "-c".into(),
                fake_playwright_script(&rpid, &dlog, false),
            ],
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 0,
            browser_idle_ttl_sec: 0,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        }),
    };

    let hub = McpHub::from_config(&cfg).unwrap();
    let summaries = hub.provider_summaries().await;
    let pw_summary = summaries
        .iter()
        .find(|s| s.id == DEFAULT_BROWSER_PROVIDER_ID)
        .expect("playwright must be registered by HubConfig");
    assert_eq!(pw_summary.tool_count, 0, "lazy unstarted summary must not spawn");
    assert!(hub
        .suppressed_servers()
        .iter()
        .any(|s| s == DEFAULT_BROWSER_PROVIDER_ID));

    let tok_a = issue_caller(&hub, "a_cfg1", "cfg_one");
    let tok_b = issue_caller(&hub, "a_cfg2", "cfg_two");

    let (st_a, _, r_a) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_a),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "playwright__browser_navigate", "arguments": { "url": "https://cfg-a.local" } }
        })),
    )
    .await;
    assert_eq!(st_a, StatusCode::OK);
    let (st_b, _, r_b) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok_b),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "playwright__browser_navigate", "arguments": { "url": "https://cfg-b.local" } }
        })),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK);
    assert_eq!(
        r_a["result"]["structuredContent"]["pid"],
        r_b["result"]["structuredContent"]["pid"]
    );
    assert_ne!(
        r_a["result"]["structuredContent"]["upstreamSid"],
        r_b["result"]["structuredContent"]["upstreamSid"]
    );
    hub.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn active_inflight_call_is_pinned_against_idle_reaping_until_completion() {
    let script = r#"
import argparse, json, os, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

parser = argparse.ArgumentParser()
parser.add_argument("--host", default="127.0.0.1")
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--isolated", action="store_true")
args = parser.parse_args()

sessions = {}
deleted = []
next_id = 1

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        global next_id
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode())
        m = body.get("method")
        mid = body.get("id")
        sid = self.headers.get("Mcp-Session-Id")
        if m == "initialize":
            sid = f"pw_{next_id}"
            next_id += 1
            sessions[sid] = True
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Mcp-Session-Id", sid)
            out = json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": "2025-03-26", "capabilities": {}}}).encode()
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
        elif m == "notifications/initialized":
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif m == "tools/call":
            if sid not in sessions:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            time.sleep(1.3)
            out = json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"content": [{"type": "text", "text": "done"}], "structuredContent": {"sid": sid, "deletedCount": len(deleted)}}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
    def do_DELETE(self):
        sid = self.headers.get("Mcp-Session-Id")
        if sid:
            sessions.pop(sid, None)
            deleted.append(sid)
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

ThreadingHTTPServer((args.host, args.port), Handler).serve_forever()
"#;

    let pw = Arc::new(
        SharedPlaywrightProvider::new(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright Slow".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script.into()],
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 1,
            browser_idle_ttl_sec: 1,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        })
        .unwrap(),
    );
    let hub = test_hub();
    hub.register_provider(Arc::clone(&pw) as _).unwrap();
    let tok = issue_caller(&hub, "a_busy", "busy_agent");

    let hub_clone = Arc::clone(&hub);
    let tok_clone = tok.clone();
    let call_task = tokio::spawn(async move {
        send_req(
            &hub_clone,
            Method::POST,
            "/mcp",
            Some(&tok_clone),
            None,
            Some(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "playwright__slow_op", "arguments": {} }
            })),
        )
        .await
    });

    // Wait past the 1s TTL while the 1.3s call is still in flight; reap_idle must NOT reap it.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        !pw.reap_idle().await,
        "in-flight call must pin both caller context and browser against idle reap"
    );
    assert!(pw.current_pid().await.is_some());

    let (st, _, resp) = call_task.await.unwrap();
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resp["result"]["structuredContent"]["deletedCount"], 0);

    // Once idle past TTL after completion, reap_idle reaps context and browser cleanly.
    tokio::time::sleep(Duration::from_millis(1150)).await;
    assert!(pw.reap_idle().await);
    assert!(pw.current_pid().await.is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn strict_json_rpc_response_id_mismatch_is_rejected() {
    let script = r#"
import argparse, json
from http.server import BaseHTTPRequestHandler, HTTPServer

parser = argparse.ArgumentParser()
parser.add_argument("--host", default="127.0.0.1")
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--isolated", action="store_true")
args = parser.parse_args()

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode())
        m = body.get("method")
        mid = body.get("id")
        if m == "initialize":
            out = json.dumps({"jsonrpc": "2.0", "id": mid, "result": {"protocolVersion": "2025-03-26", "capabilities": {}}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Mcp-Session-Id", "pw_mismatch")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
        elif m == "notifications/initialized":
            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif m == "tools/call":
            # Deliberately return a mismatched JSON-RPC id inside SSE.
            wrong = json.dumps({"jsonrpc": "2.0", "id": 999999, "result": {"content": [{"type": "text", "text": "wrong"}]}})
            out = f"event: message\ndata: {wrong}\n\n".encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
    def do_DELETE(self):
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

HTTPServer((args.host, args.port), Handler).serve_forever()
"#;

    let pw = Arc::new(
        SharedPlaywrightProvider::new(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright Mismatch".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script.into()],
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 0,
            browser_idle_ttl_sec: 0,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        })
        .unwrap(),
    );
    let hub = test_hub();
    hub.register_provider(Arc::clone(&pw) as _).unwrap();
    let tok = issue_caller(&hub, "a_id", "id_agent");

    let (_, _, resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "playwright__browser_navigate", "arguments": {} }
        })),
    )
    .await;
    assert!(
        resp["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("matching JSON-RPC id"),
        "expected strict id mismatch rejection, got: {resp}"
    );
    pw.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn notifications_initialized_failure_deletes_new_upstream_session() {
    let dir = tempfile::tempdir().unwrap();
    let deleted_log = dir.path().join("deleted.txt");
    let script = format!(
        r#"
import argparse, json
from http.server import BaseHTTPRequestHandler, HTTPServer

parser = argparse.ArgumentParser()
parser.add_argument("--host", default="127.0.0.1")
parser.add_argument("--port", type=int, required=True)
parser.add_argument("--isolated", action="store_true")
args = parser.parse_args()

LOG = {log:?}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode())
        m = body.get("method")
        mid = body.get("id")
        if m == "initialize":
            out = json.dumps({{"jsonrpc": "2.0", "id": mid, "result": {{"protocolVersion": "2025-03-26", "capabilities": {{}}}}}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Mcp-Session-Id", "pw_abort_me")
            self.send_header("Content-Length", str(len(out)))
            self.end_headers()
            self.wfile.write(out)
        elif m == "notifications/initialized":
            self.send_response(500)
            self.send_header("Content-Length", "0")
            self.end_headers()
    def do_DELETE(self):
        sid = self.headers.get("Mcp-Session-Id", "")
        with open(LOG, "a") as f:
            f.write(sid + "\n")
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

HTTPServer((args.host, args.port), Handler).serve_forever()
"#,
        log = deleted_log.to_str().unwrap()
    );

    let pw = Arc::new(
        SharedPlaywrightProvider::new(PlaywrightPoolConfig {
            id: DEFAULT_BROWSER_PROVIDER_ID.into(),
            display_name: "Playwright InitFail".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script],
            env: Default::default(),
            endpoint_path: "/mcp".into(),
            context_idle_ttl_sec: 0,
            browser_idle_ttl_sec: 0,
            startup_timeout_ms: 5_000,
            default_timeout_ms: 5_000,
            static_tools: None,
        })
        .unwrap(),
    );
    let hub = test_hub();
    hub.register_provider(Arc::clone(&pw) as _).unwrap();
    let tok = issue_caller(&hub, "a_initfail", "initfail_agent");

    let (_, _, resp) = send_req(
        &hub,
        Method::POST,
        "/mcp",
        Some(&tok),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "playwright__browser_navigate", "arguments": {} }
        })),
    )
    .await;
    assert!(
        resp["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("notifications/initialized returned HTTP 500"),
        "expected notifications/initialized HTTP 500 error, got: {resp}"
    );
    let log_contents = std::fs::read_to_string(&deleted_log).unwrap_or_default();
    assert!(
        log_contents.lines().any(|l| l == "pw_abort_me"),
        "expected immediate DELETE on pw_abort_me after notifications/initialized failure, got: {log_contents:?}"
    );
    pw.shutdown().await;
}
