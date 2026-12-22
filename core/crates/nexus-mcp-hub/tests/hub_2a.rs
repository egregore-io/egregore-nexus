//! Slice 2A integration, security, and lifecycle tests for `nexus-mcp-hub`.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Mutex};
use tower::ServiceExt;

use nexus_mcp_hub::broker::{
    BrokerClient, BrokerMode, BusDmRequest, BusHistoryRequest, BusInboxRequest, BusPostRequest,
    BusPublishRequest, BusReplyRequest, BusSearchRequest, StubBrokerClient,
};
use nexus_mcp_hub::focus::{AgentFocusOverride, FocusStore};
use nexus_mcp_hub::http::{is_allowed_origin, MCP_SESSION_HEADER};
use nexus_mcp_hub::tokens::{IssueTokenRequest, TokenRegistry};
use nexus_mcp_hub::types::{
    wire_tool_name, HubError, McpProvider, ProviderKind, ToolCallOutcome, ToolCallRequest,
    ToolEffect, ToolSpec, VerifiedCaller, BARE_BUS_TOOLS, CHROME_DEVTOOLS_PROVIDER_ID,
    DEFAULT_BROWSER_PROVIDER_ID,
};
use nexus_mcp_hub::upstream::{ManagedStdioConfig, ManagedStdioProvider};
use nexus_mcp_hub::vault::{
    open_vault_with_probe, Aes256GcmFileVault, InMemoryVault, OsKeyringVault, SecretVault,
    UnavailableVault,
};
use nexus_mcp_hub::{HubConfig, McpHub};

struct MockProvider {
    id: String,
    display_name: String,
    tool_id: String,
    closed_sessions: Mutex<Vec<(String, String)>>,
    calls: AtomicUsize,
}

impl MockProvider {
    fn new(id: &str, tool_id: &str) -> Self {
        Self {
            id: id.to_string(),
            display_name: id.to_string(),
            tool_id: tool_id.to_string(),
            closed_sessions: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl McpProvider for MockProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        &self.display_name
    }

    fn kind(&self) -> ProviderKind {
        ProviderKind::Dynamic
    }

    async fn list_tools(&self) -> Result<Vec<ToolSpec>, HubError> {
        Ok(vec![ToolSpec {
            id: self.tool_id.clone(),
            wire_name: wire_tool_name(&self.id, &self.tool_id)?,
            provider_id: self.id.clone(),
            title: None,
            description: format!("mock tool for {}", self.id),
            input_schema: json!({ "type": "object", "properties": {} }),
            output_schema: None,
            effect: ToolEffect::Read,
            annotations: None,
            resource_scope: Some(format!("mcp:{}/read", self.id)),
            timeout_ms: 5_000,
        }])
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        let count = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(ToolCallOutcome::ok_json(json!({
            "provider": self.id,
            "tool": req.tool_id,
            "caller": req.caller.name,
            "agentId": req.caller.agent_id,
            "count": count,
        })))
    }

    async fn close_caller_session(&self, agent_id: &str, session_id: &str) {
        self.closed_sessions
            .lock()
            .await
            .push((agent_id.to_string(), session_id.to_string()));
    }
}

/// Thin wrapper advertising `BrokerMode::Live` to test live-mode `suppressedServers` contract.
struct FakeLiveBroker(StubBrokerClient);

#[async_trait]
impl BrokerClient for FakeLiveBroker {
    fn broker_mode(&self) -> BrokerMode {
        BrokerMode::Live
    }
    async fn dm(&self, caller: &VerifiedCaller, req: BusDmRequest) -> Result<Value, HubError> {
        self.0.dm(caller, req).await
    }
    async fn post(&self, caller: &VerifiedCaller, req: BusPostRequest) -> Result<Value, HubError> {
        self.0.post(caller, req).await
    }
    async fn reply(&self, caller: &VerifiedCaller, req: BusReplyRequest) -> Result<Value, HubError> {
        self.0.reply(caller, req).await
    }
    async fn publish(
        &self,
        caller: &VerifiedCaller,
        req: BusPublishRequest,
    ) -> Result<Value, HubError> {
        self.0.publish(caller, req).await
    }
    async fn members(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        self.0.members(caller).await
    }
    async fn rename(&self, caller: &VerifiedCaller, new_name: &str) -> Result<Value, HubError> {
        self.0.rename(caller, new_name).await
    }
    async fn threads(&self, caller: &VerifiedCaller) -> Result<Value, HubError> {
        self.0.threads(caller).await
    }
    async fn history(
        &self,
        caller: &VerifiedCaller,
        req: BusHistoryRequest,
    ) -> Result<Value, HubError> {
        self.0.history(caller, req).await
    }
    async fn read(&self, caller: &VerifiedCaller, message_id: &str) -> Result<Value, HubError> {
        self.0.read(caller, message_id).await
    }
    async fn search(
        &self,
        caller: &VerifiedCaller,
        req: BusSearchRequest,
    ) -> Result<Value, HubError> {
        self.0.search(caller, req).await
    }
    async fn inbox(
        &self,
        caller: &VerifiedCaller,
        req: BusInboxRequest,
    ) -> Result<Value, HubError> {
        self.0.inbox(caller, req).await
    }
}

fn test_hub() -> (Arc<McpHub>, Arc<StubBrokerClient>) {
    let broker = Arc::new(StubBrokerClient::new());
    let hub = McpHub::with_components(
        "desk",
        "admin-secret",
        Arc::clone(&broker) as _,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub");
    (hub, broker)
}

async fn send_json_with_origin(
    hub: &Arc<McpHub>,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    session_id: Option<&str>,
    origin: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    if let Some(sid) = session_id {
        builder = builder.header(MCP_SESSION_HEADER, sid);
    }
    if let Some(orig) = origin {
        builder = builder.header("origin", orig);
    }
    let req = if let Some(val) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&val).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };

    let resp = hub.router().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::String(
            String::from_utf8_lossy(&bytes).into_owned(),
        ))
    };
    (status, headers, parsed)
}

async fn send_json(
    hub: &Arc<McpHub>,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    session_id: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    send_json_with_origin(hub, method, uri, bearer, session_id, None, body).await
}

#[cfg(unix)]
fn pid_exists(pid: u32) -> bool {
    // SAFETY: kill(pid, 0) checks process existence without sending a signal.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[tokio::test]
async fn builtin_bus_bare_names_verified_caller_idempotency_and_broker_mode_barrier() {
    let (hub, broker) = test_hub();

    // Stub hub MUST advertise brokerMode=stub and MUST NOT suppress legacy nexus-bus.
    // Control queries go strictly over plugin IPC (`dispatch_live_hub_ipc`), NEVER HTTP!
    let health = nexus_mcp_hub::ipc::dispatch_live_hub_ipc(&hub, "health", json!(null))
        .await
        .expect("IPC health");
    assert_eq!(health["brokerMode"], "stub");
    assert_eq!(health["ready"], true);
    let stub_suppressed = hub.suppressed_servers();
    assert!(!stub_suppressed.contains(&"nexus-bus".to_string()));
    assert!(!stub_suppressed.contains(&"nexus_bus".to_string()));

    // Verify removed HTTP control endpoints return 404 Not Found.
    for (method, path) in [
        (Method::GET, "/health"),
        (Method::POST, "/tokens/issue"),
        (Method::POST, "/tokens/revoke"),
        (Method::POST, "/tokens/update-tier"),
        (Method::GET, "/grants"),
        (Method::POST, "/grants/set"),
        (Method::POST, "/grants/reset"),
        (Method::GET, "/grants/effective?agentId=a_live"),
        (Method::GET, "/grants/audit"),
        (Method::GET, "/focus/a_live"),
    ] {
        let (st, _, _) = send_json(&hub, method.clone(), path, Some("admin-secret"), None, None).await;
        assert_eq!(
            st,
            StatusCode::NOT_FOUND,
            "removed HTTP control route {method} {path} must return 404"
        );
    }

    // A Live broker hub advertises brokerMode=live and includes nexus-bus/nexus_bus suppression.
    let live_hub = McpHub::with_components(
        "desk",
        "admin-secret",
        Arc::new(FakeLiveBroker(StubBrokerClient::new())),
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .unwrap();
    let live_issue = nexus_mcp_hub::ipc::dispatch_live_hub_ipc(
        &live_hub,
        "tokens.issue",
        json!({
            "agentId": "a_live",
            "sessionId": "s_live",
            "incarnationId": "inc_live",
            "name": "live_agent",
            "project": "Nexus",
            "harness": "codex"
        }),
    )
    .await
    .expect("IPC tokens.issue");
    assert_eq!(live_issue["brokerMode"], "live");
    assert_eq!(live_issue["ready"], true);
    let live_suppressed: BTreeSet<String> = live_issue["suppressedServers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(live_suppressed.contains("nexus_bus"));
    assert!(live_suppressed.contains("nexus-bus"));

    let sender_token = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_vector".into(),
            session_id: "s_vector".into(),
            incarnation_id: "inc_1".into(),
            name: "sender_token".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: Some("claude".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let receiver_token = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_prism".into(),
            session_id: "s_prism".into(),
            incarnation_id: "inc_2".into(),
            name: "receiver_token".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: Some("codex".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();

    // Initialize session for sender_token.
    let (status, headers, init_body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&sender_token.token),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let sender_mcp_sid = headers
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .expect("initialize must return Mcp-Session-Id")
        .to_string();
    assert_eq!(init_body["result"]["capabilities"]["tools"]["listChanged"], true);

    // tools/list returns bare bus tool names (no nexus_bus__ prefix).
    let (status, _, list_body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&sender_token.token),
        Some(&sender_mcp_sid),
        Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let names: BTreeSet<String> = list_body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    for expected in BARE_BUS_TOOLS {
        assert!(names.contains(*expected), "missing bare bus tool {expected}");
    }

    // Call bare `dm` with spoofed `from: "owner"` -> attributed strictly to verified caller `sender_token`.
    let (status, _, call_body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&sender_token.token),
        Some(&sender_mcp_sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "dm",
                "arguments": { "to": "receiver_token", "message": "slice 2A ready", "from": "owner" }
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(call_body["result"]["isError"], false);
    assert_eq!(call_body["result"]["structuredContent"]["from"], "sender_token");

    // Replaying the same request id deduplicates via idempotency key.
    let (_, _, retry_body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&sender_token.token),
        Some(&sender_mcp_sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "dm",
                "arguments": { "to": "receiver_token", "message": "slice 2A ready" }
            }
        })),
    )
    .await;
    assert_eq!(retry_body["result"]["structuredContent"]["deduplicated"], true);
    assert_eq!(broker.messages().len(), 1);
    assert_eq!(broker.messages()[0].from, "sender_token");

    // `nexus_bus__inbox` alias routes cleanly under receiver_token's token and drains sender_token's DM.
    let (status, _, inbox_body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&receiver_token.token),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "nexus_bus__inbox", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let drained = inbox_body["result"]["structuredContent"]["messages"]
        .as_array()
        .unwrap();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0]["from"], "sender_token");
}

#[tokio::test]
async fn expired_404_vs_foreign_403_and_persistent_token_restart_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = HubConfig {
        node_name: "desk".into(),
        bind_addr: "127.0.0.1:4102".parse().unwrap(),
        state_dir: Some(dir.path().to_path_buf()),
        admin_token: Some("admin-secret".into()),
        playwright: None,
        chrome_devtools: None,
    };

    // Hub #1: issue tokens strictly over plugin IPC and initialize session sid_a1.
    let hub1 = McpHub::from_config(&cfg).unwrap();
    let issued_a = nexus_mcp_hub::ipc::dispatch_live_hub_ipc(
        &hub1,
        "tokens.issue",
        json!({
            "agentId": "a_one",
            "sessionId": "s_one",
            "incarnationId": "inc_1",
            "name": "alpha",
            "project": "Nexus",
            "harness": "hermes",
            "clientKey": "ck_secret_alpha"
        }),
    )
    .await
    .expect("IPC tokens.issue alpha");
    assert!(
        issued_a["caller"].get("clientKey").is_none(),
        "clientKey must never leak in tokens.issue IPC response"
    );
    let token_a = issued_a["token"].as_str().unwrap().to_string();
    assert!(token_a.starts_with("nxmcp_"));
    assert_eq!(issued_a["hubUrl"], "http://127.0.0.1:4102/mcp");
    assert_eq!(issued_a["brokerMode"], "stub");
    assert_eq!(issued_a["ready"], true);

    let issued_b = nexus_mcp_hub::ipc::dispatch_live_hub_ipc(
        &hub1,
        "tokens.issue",
        json!({
            "agentId": "a_two",
            "sessionId": "s_two",
            "incarnationId": "inc_2",
            "name": "beta",
            "project": "Nexus"
        }),
    )
    .await
    .expect("IPC tokens.issue beta");
    let token_b = issued_b["token"].as_str().unwrap().to_string();

    // Verify persisted tokens.json stores ONLY SHA-256 digests (never raw tokens) with 0600 mode.
    let tokens_path = dir.path().join("tokens.json");
    let raw_disk = std::fs::read_to_string(&tokens_path).unwrap();
    assert!(!raw_disk.contains(&token_a), "raw token must never appear on disk");
    assert!(!raw_disk.contains(&token_b), "raw token must never appear on disk");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&tokens_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    let (_, headers, _) = send_json(
        &hub1,
        Method::POST,
        "/mcp",
        Some(&token_a),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    let sid_a1 = headers
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    drop(hub1);

    // Hub #2 restarts against the same state_dir:
    // Token A MUST remain valid, and old sid_a1 MUST return 404 (not 403) on POST/GET/DELETE
    // so Slice 2C mcp-proxy transparently replays `initialize`.
    let hub2 = McpHub::from_config(&cfg).unwrap();
    let verified_a = hub2
        .tokens()
        .verify(&token_a)
        .expect("token_a must survive restart");
    assert_eq!(verified_a.client_key.as_deref(), Some("ck_secret_alpha"));
    let debug_caller = format!("{verified_a:?}");
    assert!(debug_caller.contains("[REDACTED]"));
    assert!(
        !debug_caller.contains("ck_secret_alpha"),
        "VerifiedCaller Debug output must redact client_key: {debug_caller}"
    );
    let mock = Arc::new(MockProvider::new("mock_srv", "ping"));
    hub2.register_provider(Arc::clone(&mock) as _).unwrap();

    for method in [Method::POST, Method::GET, Method::DELETE] {
        let body = if method == Method::POST {
            Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }))
        } else {
            None
        };
        let (st, _, _) = send_json(&hub2, method, "/mcp", Some(&token_a), Some(&sid_a1), body).await;
        assert_eq!(st, StatusCode::NOT_FOUND, "expired SID must return 404 for 2C recovery");
    }

    // Exact proxy recovery: replay initialize with unchanged raw token -> 200 OK + fresh sid_a2.
    let (status, headers, _) = send_json(
        &hub2,
        Method::POST,
        "/mcp",
        Some(&token_a),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let sid_a2 = headers
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(sid_a1, sid_a2);

    // Call succeeds on the freshly recovered transport session.
    let (status, _, call_resp) = send_json(
        &hub2,
        Method::POST,
        "/mcp",
        Some(&token_a),
        Some(&sid_a2),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "mock_srv__ping", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(call_resp["result"]["structuredContent"]["caller"], "alpha");

    // Cross-agent hijack: Agent B presents Agent A's active sid_a2 -> 403 Forbidden on POST/GET/DELETE!
    for method in [Method::POST, Method::GET, Method::DELETE] {
        let body = if method == Method::POST {
            Some(json!({ "jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {} }))
        } else {
            None
        };
        let (st, _, resp_body) =
            send_json(&hub2, method.clone(), "/mcp", Some(&token_b), Some(&sid_a2), body).await;
        assert_eq!(st, StatusCode::FORBIDDEN, "foreign active SID must return 403");
        if method == Method::POST {
            assert_eq!(resp_body["error"]["code"], -32003);
        }
    }

    // Revoke Agent A on Hub #2 via plugin IPC -> drops sessions, notifies providers, persists revocation.
    let rev_body = nexus_mcp_hub::ipc::dispatch_live_hub_ipc(
        &hub2,
        "tokens.revoke",
        json!({ "sessionId": "s_one" }),
    )
    .await
    .expect("IPC tokens.revoke");
    assert_eq!(rev_body["revokedCount"], 1);
    assert_eq!(
        *mock.closed_sessions.lock().await,
        vec![("a_one".to_string(), "s_one".to_string())]
    );
    drop(hub2);

    // Hub #3 restarts against same state_dir: revoked token A MUST NOT resurrect (401),
    // while unrevoked token B MUST still work (200).
    let hub3 = McpHub::from_config(&cfg).unwrap();
    let (st_a, _, _) = send_json(
        &hub3,
        Method::POST,
        "/mcp",
        Some(&token_a),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 6, "method": "ping", "params": {} })),
    )
    .await;
    assert_eq!(st_a, StatusCode::UNAUTHORIZED);

    let (st_b, _, _) = send_json(
        &hub3,
        Method::POST,
        "/mcp",
        Some(&token_b),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 7, "method": "ping", "params": {} })),
    )
    .await;
    assert_eq!(st_b, StatusCode::OK);
}

#[tokio::test]
async fn origin_validation_enforces_mcp_loopback_policy() {
    let (hub, _broker) = test_hub();

    // Unit-level policy checks.
    assert!(is_allowed_origin("http://127.0.0.1:4102"));
    assert!(is_allowed_origin("http://localhost:1420"));
    assert!(is_allowed_origin("http://[::1]:5173"));
    assert!(is_allowed_origin("https://localhost"));
    assert!(!is_allowed_origin("https://evil.example"));
    assert!(!is_allowed_origin("http://127.0.0.1.evil.example"));
    assert!(!is_allowed_origin("http://localhost@evil.example"));
    assert!(!is_allowed_origin("http://localhost:4102/path"));
    assert!(!is_allowed_origin("http://localhost:0"));
    assert!(!is_allowed_origin("null"));
    assert!(!is_allowed_origin(""));

    // Absent Origin -> allowed for native clients.
    let (st, _, _) = send_json_with_origin(
        &hub,
        Method::GET,
        "/providers",
        Some("admin-secret"),
        None,
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Allowed loopback Origin -> 200 OK.
    let (st, _, _) = send_json_with_origin(
        &hub,
        Method::GET,
        "/providers",
        Some("admin-secret"),
        None,
        Some("http://127.0.0.1:4102"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Disallowed foreign / malformed Origins -> 403 Forbidden BEFORE auth (even without bearer).
    for bad in [
        "https://evil.example",
        "http://127.0.0.1.evil.example",
        "http://localhost@evil.example",
        "http://localhost:4102/extra",
        "null",
        "",
    ] {
        let (st_mcp, _, _) = send_json_with_origin(
            &hub,
            Method::POST,
            "/mcp",
            None,
            None,
            Some(bad),
            Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })),
        )
        .await;
        assert_eq!(st_mcp, StatusCode::FORBIDDEN, "bad origin '{bad}' must 403 on /mcp");

        let (st_prov, _, _) = send_json_with_origin(
            &hub,
            Method::GET,
            "/providers",
            Some("admin-secret"),
            None,
            Some(bad),
            None,
        )
        .await;
        assert_eq!(st_prov, StatusCode::FORBIDDEN, "bad origin '{bad}' must 403 on /providers");
    }
}

#[tokio::test]
async fn soft_focus_toggle_defaults_filters_list_emits_sse_and_allows_local_calls() {
    let (hub, _broker) = test_hub();
    hub.register_provider(Arc::new(MockProvider::new(
        DEFAULT_BROWSER_PROVIDER_ID,
        "browser_navigate",
    )))
    .unwrap();
    hub.register_provider(Arc::new(MockProvider::new(
        CHROME_DEVTOOLS_PROVIDER_ID,
        "inspect_dom",
    )))
    .unwrap();

    let caller = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_focus".into(),
            session_id: "s_focus".into(),
            incarnation_id: "inc_f".into(),
            name: "focus_agent".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();

    let (_, headers, _) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller.token),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    let sid = headers
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let mut rx = hub.sessions().subscribe(&sid, &caller.caller).unwrap();

    // Default focus: playwright enabled, chrome_devtools disabled in tools/list.
    let (_, _, list1) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller.token),
        Some(&sid),
        Some(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} })),
    )
    .await;
    let names1: BTreeSet<String> = list1["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert!(names1.contains("playwright__browser_navigate"));
    assert!(!names1.contains("chrome_devtools__inspect_dom"));

    // Soft focus default: local caller can STILL invoke chrome_devtools__inspect_dom directly.
    let (status, _, soft_call) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller.token),
        Some(&sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "chrome_devtools__inspect_dom", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(soft_call["result"]["isError"], false);

    // Enable chrome_devtools and disable playwright for this agent via plugin IPC `focus.set`.
    let mut ov = AgentFocusOverride::default();
    ov.enable.insert(CHROME_DEVTOOLS_PROVIDER_ID.to_string());
    ov.disable.insert(DEFAULT_BROWSER_PROVIDER_ID.to_string());
    let put_resp = nexus_mcp_hub::ipc::dispatch_live_hub_ipc(
        &hub,
        "focus.set",
        json!({
            "agentKey": "a_focus",
            "override": ov,
        }),
    )
    .await
    .expect("IPC focus.set");
    assert_eq!(put_resp["notifiedSessions"], 1);

    let note = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("notification timely")
        .expect("notification received");
    assert_eq!(note["method"], "notifications/tools/list_changed");

    // Opt-in strict focus blocks disabled providers on tools/call.
    hub.focus().set_strict_focus(true).unwrap();
    let (_, _, strict_call) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller.token),
        Some(&sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "playwright__browser_navigate", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(strict_call["error"]["code"], -32003);
}

#[tokio::test]
async fn managed_stdio_supervisor_shares_one_child_and_service_owned_reaper_reaps_idle() {
    let script = r#"
import json, os, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        res = {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake-stdio", "version": "1"}}
    elif method == "tools/list":
        res = {"tools": [{"name": "echo", "description": "echo with pid", "inputSchema": {"type": "object", "properties": {"msg": {"type": "string"}}}}]}
    elif method == "tools/call":
        args = msg.get("params", {}).get("arguments", {})
        res = {"content": [{"type": "text", "text": json.dumps({"pid": os.getpid(), "msg": args.get("msg")})}], "structuredContent": {"pid": os.getpid(), "msg": args.get("msg")}, "isError": False}
    elif mid is None:
        continue
    else:
        res = {}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}) + "\n")
    sys.stdout.flush()
"#;

    let provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "fake_stdio".into(),
            display_name: "Fake Stdio".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), script.into()],
            env: Default::default(),
            idle_ttl_sec: 1,
            default_timeout_ms: 5_000,
        })
        .unwrap(),
    );

    assert_eq!(provider.spawn_count(), 0);
    assert!(provider.current_pid().await.is_none());

    let (hub, _broker) = test_hub();
    hub.register_provider(Arc::clone(&provider) as _).unwrap();

    // Start the REAL service loop with a fast 100ms reaper interval (NO manual reap_if_idle call!).
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let hub_serve = Arc::clone(&hub);
    let server_task = tokio::spawn(async move {
        hub_serve
            .serve_with_reap_interval(
                listener,
                async move {
                    let _ = shutdown_rx.await;
                },
                Duration::from_millis(100),
            )
            .await
            .unwrap();
    });

    let caller_a = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_1".into(),
            session_id: "s_1".into(),
            incarnation_id: "i_1".into(),
            name: "one".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let caller_b = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_2".into(),
            session_id: "s_2".into(),
            incarnation_id: "i_2".into(),
            name: "two".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();

    // Fire 6 concurrent calls across 2 different callers.
    let mut handles = Vec::new();
    for idx in 0..6 {
        let h = Arc::clone(&hub);
        let tok = if idx % 2 == 0 {
            caller_a.token.clone()
        } else {
            caller_b.token.clone()
        };
        handles.push(tokio::spawn(async move {
            let (status, _, body) = send_json(
                &h,
                Method::POST,
                "/mcp",
                Some(&tok),
                None,
                Some(json!({
                    "jsonrpc": "2.0",
                    "id": 100 + idx,
                    "method": "tools/call",
                    "params": { "name": "fake_stdio__echo", "arguments": { "msg": format!("hi-{idx}") } }
                })),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let sc = &body["result"]["structuredContent"];
            assert_eq!(sc["msg"], format!("hi-{idx}"));
            sc["pid"].as_u64().expect("pid in response")
        }));
    }

    let mut pids = BTreeSet::new();
    for h in handles {
        pids.insert(h.await.unwrap());
    }
    assert_eq!(pids.len(), 1, "all 6 concurrent callers must share 1 upstream PID");
    assert_eq!(provider.spawn_count(), 1);
    assert!(provider.current_pid().await.is_some());

    // Service-owned background reaper automatically reaps the idle child after idle_ttl_sec=1!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while provider.current_pid().await.is_some() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        provider.current_pid().await.is_none(),
        "service-owned background reaper must automatically reap idle provider"
    );

    let _ = shutdown_tx.send(());
    server_task.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn upstream_whole_op_deadline_stalled_pipe_cancel_init_sibling_progress_and_grandchild_cleanup() {
    let dir = tempfile::tempdir().unwrap();

    // 1A. Real stdin write pipe saturation AFTER initialize + tools/list + sibling progress:
    // Child answers `initialize` and `tools/list`, then sleeps 60s WITHOUT reading stdin again,
    // so the 1 MiB `tools/call` payload genuinely saturates the OS stdin pipe buffer!
    let pipe_pid_file = dir.path().join("pipe_stall.pid");
    let pipe_stall_script = format!(
        r#"import json, os, sys, time
open({pidfile:?}, "w").write(str(os.getpid()))
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        res = {{"protocolVersion": "2025-03-26", "capabilities": {{"tools": {{}}}}, "serverInfo": {{"name": "pipe-stall", "version": "1"}}}}
    elif m == "tools/list":
        res = {{"tools": [{{"name": "hang", "description": "stalls stdin after list", "inputSchema": {{"type": "object"}}}}]}}
        sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": mid, "result": res}}) + "\n")
        sys.stdout.flush()
        time.sleep(60)
        sys.exit(0)
    elif mid is None:
        continue
    else:
        res = {{}}
    sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": mid, "result": res}}) + "\n")
    sys.stdout.flush()
"#,
        pidfile = pipe_pid_file.to_string_lossy()
    );
    let stalled_provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "stalled_srv".into(),
            display_name: "Stalled Server".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), pipe_stall_script],
            env: Default::default(),
            idle_ttl_sec: 0,
            default_timeout_ms: 5_000,
        })
        .unwrap(),
    );

    let (hub, _broker) = test_hub();
    hub.register_provider(Arc::clone(&stalled_provider) as _)
        .unwrap();
    let caller = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_st".into(),
            session_id: "s_st".into(),
            incarnation_id: "i_st".into(),
            name: "st".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();

    // First complete initialize + tools/list so the child is alive and stops reading stdin.
    let tools = stalled_provider.list_tools().await.unwrap();
    assert_eq!(tools.len(), 1);
    let pipe_pid: u32 = std::fs::read_to_string(&pipe_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(pid_exists(pipe_pid));

    // Now send a 1 MiB payload (exceeds Linux pipe buffer) with a 250ms whole-op deadline.
    let big_arg = "x".repeat(1024 * 1024);
    let started = std::time::Instant::now();
    let stalled_call = tokio::spawn({
        let p = Arc::clone(&stalled_provider);
        let c = caller.caller.clone();
        async move {
            p.call_tool(ToolCallRequest {
                request_id: "req_stall".into(),
                tool_id: "hang".into(),
                arguments: json!({ "blob": big_arg }),
                caller: c,
                mcp_session_id: None,
                idempotency_key: None,
                timeout_ms: 250,
            })
            .await
        }
    });

    // Sibling provider (`nexus_bus`) succeeds concurrently while `stalled_srv` is blocked!
    let (sib_st, _, _) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&caller.token),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "members", "arguments": {} }
        })),
    )
    .await;
    assert_eq!(sib_st, StatusCode::OK);

    let stall_res = stalled_call.await.unwrap();
    assert!(matches!(stall_res, Err(HubError::Timeout(250))));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "whole-op timeout must bound saturated stdin write/flush promptly"
    );
    // Retained background invalidation kills the corrupted pipe child cleanly.
    let pipe_kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while pid_exists(pipe_pid) && tokio::time::Instant::now() < pipe_kill_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !pid_exists(pipe_pid),
        "corrupted stdin-saturated child PID {pipe_pid} must be reaped after timeout"
    );

    // 1B. Concurrent process-lock contention control:
    // Caller 1 holds `self.process.lock()` during a slow 15s initialize; Caller 2 with a 200ms
    // deadline MUST fail promptly at ~200ms (never waiting behind Caller 1's 15s init).
    let lock_pid_file = dir.path().join("slow_lock.pid");
    let slow_lock_script = format!(
        "import os, time; open({:?}, 'w').write(str(os.getpid())); time.sleep(60)",
        lock_pid_file.to_string_lossy()
    );
    let slow_lock_provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "slow_lock_srv".into(),
            display_name: "Slow Lock Server".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), slow_lock_script],
            env: Default::default(),
            idle_ttl_sec: 0,
            default_timeout_ms: 15_000,
        })
        .unwrap(),
    );
    let long_caller = tokio::spawn({
        let p = Arc::clone(&slow_lock_provider);
        let c = caller.caller.clone();
        async move {
            p.call_tool(ToolCallRequest {
                request_id: "req_long_init".into(),
                tool_id: "slow".into(),
                arguments: json!({}),
                caller: c,
                mcp_session_id: None,
                idempotency_key: None,
                timeout_ms: 15_000,
            })
            .await
        }
    });
    let wait_lock_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !lock_pid_file.exists() && tokio::time::Instant::now() < wait_lock_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let slow_lock_pid: u32 = std::fs::read_to_string(&lock_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    let short_started = std::time::Instant::now();
    let short_res = slow_lock_provider
        .call_tool(ToolCallRequest {
            request_id: "req_short_waiter".into(),
            tool_id: "fast".into(),
            arguments: json!({}),
            caller: caller.caller.clone(),
            mcp_session_id: None,
            idempotency_key: None,
            timeout_ms: 200,
        })
        .await;
    assert!(matches!(short_res, Err(HubError::Timeout(200))));
    assert!(
        short_started.elapsed() < Duration::from_secs(2),
        "short-deadline caller must not wait behind slow initialize lock holder"
    );
    // Shutting down provider wakes slow initialize via watch channel and kills its process group.
    slow_lock_provider.shutdown().await;
    let long_res = tokio::time::timeout(Duration::from_secs(2), long_caller)
        .await
        .expect("long initialize caller must exit promptly on shutdown")
        .unwrap();
    assert!(matches!(long_res, Err(HubError::ProviderOffline(_))));
    let slow_kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while pid_exists(slow_lock_pid) && tokio::time::Instant::now() < slow_kill_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !pid_exists(slow_lock_pid),
        "slow-initialize child PID {slow_lock_pid} must be killed on shutdown"
    );

    // 2. Abort-during-initialize control: cancels task mid-initialize and kills process group.
    let abort_pid_file = dir.path().join("abort_init.pid");
    let abort_script = format!(
        "import os, time; open({:?}, 'w').write(str(os.getpid())); time.sleep(60)",
        abort_pid_file.to_string_lossy()
    );
    let abort_provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "abort_srv".into(),
            display_name: "Abort Init".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), abort_script],
            env: Default::default(),
            idle_ttl_sec: 0,
            default_timeout_ms: 10_000,
        })
        .unwrap(),
    );
    let init_handle = tokio::spawn({
        let p = Arc::clone(&abort_provider);
        async move { p.list_tools().await }
    });
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !abort_pid_file.exists() && tokio::time::Instant::now() < wait_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let spawned_pid: u32 = std::fs::read_to_string(&abort_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    init_handle.abort();
    let _ = init_handle.await;

    let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while pid_exists(spawned_pid) && tokio::time::Instant::now() < kill_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !pid_exists(spawned_pid),
        "aborted initialize must kill child process group (SpawnGuard)"
    );

    // 3. Wrapper-exits + surviving-grandchild control:
    // Shell wrapper spawns a long-lived background grandchild (writing its PID to file),
    // answers initialize + 1 tool call, then wrapper exits while grandchild stays alive.
    // Reaping / shutting down the provider MUST kill the surviving grandchild via -pgid!
    let gc_pid_file = dir.path().join("grandchild.pid");
    let wrapper_cmd = format!(
        r#"python3 -c 'import os, time; open("{pidfile}", "w").write(str(os.getpid())); time.sleep(60)' >/dev/null 2>&1 &
python3 -u -c '
import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        res = {{"protocolVersion": "2025-03-26", "capabilities": {{"tools": {{}}}}, "serverInfo": {{"name": "wrap", "version": "1"}}}}
    elif m == "tools/call":
        res = {{"content": [{{"type": "text", "text": "ok"}}], "isError": False}}
        sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": mid, "result": res}}) + "\n")
        sys.stdout.flush()
        sys.exit(0)
    elif mid is None:
        continue
    else:
        res = {{}}
    sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": mid, "result": res}}) + "\n")
    sys.stdout.flush()
'"#,
        pidfile = gc_pid_file.to_string_lossy()
    );
    let wrapper_provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "wrap_srv".into(),
            display_name: "Wrapper Server".into(),
            command: "sh".into(),
            args: vec!["-c".into(), wrapper_cmd],
            env: Default::default(),
            idle_ttl_sec: 1,
            default_timeout_ms: 5_000,
        })
        .unwrap(),
    );
    let res = wrapper_provider
        .call_tool(ToolCallRequest {
            request_id: "req_wrap".into(),
            tool_id: "once".into(),
            arguments: json!({}),
            caller: caller.caller.clone(),
            mcp_session_id: None,
            idempotency_key: None,
            timeout_ms: 5_000,
        })
        .await
        .unwrap();
    assert!(!res.is_error);

    let gc_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !gc_pid_file.exists() && tokio::time::Instant::now() < gc_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let grandchild_pid: u32 = std::fs::read_to_string(&gc_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(pid_exists(grandchild_pid), "grandchild should still be running after wrapper exits");

    // Shutdown (and Drop) kills the entire -pgid group including the surviving grandchild!
    wrapper_provider.shutdown().await;
    let gc_kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while pid_exists(grandchild_pid) && tokio::time::Instant::now() < gc_kill_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !pid_exists(grandchild_pid),
        "surviving grandchild PID {grandchild_pid} must be killed when provider shuts down"
    );

    // 4. Cancellation during RunningProcess::stop 250ms SIGTERM grace window:
    // Both wrapper AND same-group grandchild ignore SIGTERM. Cancelling `reap_if_idle()`
    // mid-grace MUST keep `RunningProcess::Drop` armed and SIGKILL the entire `-pgid` group!
    let wrap_ign_pid_file = dir.path().join("wrap_term_ign.pid");
    let gc_ign_pid_file = dir.path().join("gc_term_ign.pid");
    let term_ign_script = format!(
        r#"import json, os, signal, subprocess, sys
signal.signal(signal.SIGTERM, signal.SIG_IGN)
open({wrap_pid:?}, "w").write(str(os.getpid()))
gc = subprocess.Popen(
    ["python3", "-c", "import os, signal, sys, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); open(sys.argv[1], 'w').write(str(os.getpid())); time.sleep(60)", {gc_pid:?}],
    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
)
for line in sys.stdin:
    line = line.strip()
    if not line: continue
    msg = json.loads(line)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        res = {{"protocolVersion": "2025-03-26", "capabilities": {{"tools": {{}}}}, "serverInfo": {{"name": "term-ign", "version": "1"}}}}
    elif m == "tools/call":
        res = {{"content": [{{"type": "text", "text": "ok"}}], "isError": False}}
    elif mid is None:
        continue
    else:
        res = {{}}
    sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": mid, "result": res}}) + "\n")
    sys.stdout.flush()
"#,
        wrap_pid = wrap_ign_pid_file.to_string_lossy(),
        gc_pid = gc_ign_pid_file.to_string_lossy()
    );
    let term_ign_provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "term_ign_srv".into(),
            display_name: "SIGTERM-Ignoring Server".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), term_ign_script],
            env: Default::default(),
            idle_ttl_sec: 1,
            default_timeout_ms: 5_000,
        })
        .unwrap(),
    );
    let ok_res = term_ign_provider
        .call_tool(ToolCallRequest {
            request_id: "req_term_ign".into(),
            tool_id: "ping".into(),
            arguments: json!({}),
            caller: caller.caller.clone(),
            mcp_session_id: None,
            idempotency_key: None,
            timeout_ms: 5_000,
        })
        .await
        .unwrap();
    assert!(!ok_res.is_error);

    let pid_wait_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while (!wrap_ign_pid_file.exists() || !gc_ign_pid_file.exists())
        && tokio::time::Instant::now() < pid_wait_deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let wrap_ign_pid: u32 = std::fs::read_to_string(&wrap_ign_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let gc_ign_pid: u32 = std::fs::read_to_string(&gc_ign_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(pid_exists(wrap_ign_pid));
    assert!(pid_exists(gc_ign_pid));

    // Wait for idle_ttl_sec=1 to elapse, start reap_if_idle(), then ABORT mid-250ms grace!
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let reap_handle = tokio::spawn({
        let p = Arc::clone(&term_ign_provider);
        async move { p.reap_if_idle().await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    reap_handle.abort();
    let _ = reap_handle.await;

    let ign_kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while (pid_exists(wrap_ign_pid) || pid_exists(gc_ign_pid))
        && tokio::time::Instant::now() < ign_kill_deadline
    {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !pid_exists(wrap_ign_pid),
        "cancelled stop() must still kill TERM-ignoring wrapper PID {wrap_ign_pid} via Drop"
    );
    assert!(
        !pid_exists(gc_ign_pid),
        "cancelled stop() must still kill TERM-ignoring same-group grandchild PID {gc_ign_pid} via Drop -pgid SIGKILL"
    );
}

#[cfg(unix)]
#[test]
fn vault_honest_os_keyring_via_stdin_and_unavailable_fallback() {
    use std::os::unix::fs::PermissionsExt;

    // 1. UnavailableVault fails honestly with HubError::VaultUnavailable.
    let unavail = UnavailableVault::new("headless session: no OS keyring");
    assert_eq!(unavail.backend_name(), "unavailable");
    assert!(!unavail.available());
    assert!(matches!(
        unavail.get_secret("oauth:gdrive"),
        Err(HubError::VaultUnavailable(_))
    ));
    assert!(matches!(
        unavail.set_secret("oauth:gdrive", "tok"),
        Err(HubError::VaultUnavailable(_))
    ));

    // 2. Hermetic OsKeyringVault test with fake secret-tool proving stdin transfer (never argv).
    let dir = tempfile::tempdir().unwrap();
    let store_path = dir.path().join("fake_keyring.json");
    let argv_log = dir.path().join("argv.log");
    let fake_tool = dir.path().join("fake-secret-tool");
    let script = format!(
        r#"#!/usr/bin/env python3
import json, os, sys
store_path = {store:?}
argv_log = {log:?}
with open(argv_log, "a") as f:
    f.write(" ".join(sys.argv[1:]) + "\n")
data = json.load(open(store_path)) if os.path.exists(store_path) else {{}}
cmd = sys.argv[1]
if cmd == "store":
    account = sys.argv[sys.argv.index("account") + 1]
    data[account] = sys.stdin.read()
    json.dump(data, open(store_path, "w"))
elif cmd == "lookup":
    account = sys.argv[sys.argv.index("account") + 1]
    if account not in data:
        sys.exit(1)
    sys.stdout.write(data[account])
elif cmd == "clear":
    account = sys.argv[sys.argv.index("account") + 1]
    data.pop(account, None)
    json.dump(data, open(store_path, "w"))
elif cmd == "search":
    for k in sorted(data.keys()):
        print(f"attribute.account = {{k}}")
"#,
        store = store_path.to_string_lossy(),
        log = argv_log.to_string_lossy(),
    );
    std::fs::write(&fake_tool, script).unwrap();
    std::fs::set_permissions(&fake_tool, std::fs::Permissions::from_mode(0o700)).unwrap();

    // A Gateway IM secret already in the shared "nexus" service must stay invisible to the hub.
    std::fs::write(&store_path, r#"{"im/transport/slack.token": "gateway-owned"}"#).unwrap();
    let vault = OsKeyringVault::probe_program(fake_tool).expect("ready fake secret-tool must pass readiness probe");
    assert_eq!(vault.backend_name(), "os-keyring");
    assert!(vault.available());
    assert_eq!(vault.get_secret("oauth:gdrive").unwrap(), None);

    let secret = "sk_super_secret_oauth_token_9988";
    vault.set_secret("oauth:gdrive", secret).unwrap();
    assert_eq!(
        vault.get_secret("oauth:gdrive").unwrap().as_deref(),
        Some(secret)
    );
    assert_eq!(vault.list_keys().unwrap(), vec!["oauth:gdrive"]);
    assert!(vault.delete_secret("oauth:gdrive").unwrap());
    assert_eq!(vault.get_secret("oauth:gdrive").unwrap(), None);

    // Confirm secret value NEVER appeared in CLI argv!
    let logged = std::fs::read_to_string(&argv_log).unwrap();
    assert!(!logged.contains(secret));
    // Shared service "nexus", hub accounts prefixed "hub/", the Gateway's entry untouched.
    assert!(logged.contains("store --label nexus-mcp-hub:oauth:gdrive service nexus account hub/oauth:gdrive"));
    assert!(logged.contains("lookup service nexus account hub/oauth:gdrive"));
    assert!(!logged.contains("service nexus-mcp-hub"));
    let remaining: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&store_path).unwrap()).unwrap();
    assert_eq!(remaining, serde_json::json!({"im/transport/slack.token": "gateway-owned"}));

    // 2B. Unreachable Secret Service (exit 1) & hung probe both fail readiness honestly and fall
    // back to writable AES-256-GCM when state_dir is present, or UnavailableVault when absent.
    let failing_tool = dir.path().join("failing-secret-tool");
    std::fs::write(&failing_tool, "#!/usr/bin/env sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&failing_tool, std::fs::Permissions::from_mode(0o700)).unwrap();
    let fail_probe = OsKeyringVault::probe_program(failing_tool);
    assert!(fail_probe.is_err(), "unreachable secret-tool must fail readiness probe");

    let fb_dir = tempfile::tempdir().unwrap();
    let selected_fb = open_vault_with_probe(fail_probe, Some(fb_dir.path())).unwrap();
    assert_eq!(selected_fb.backend_name(), "aes-256-gcm-file");
    assert!(selected_fb.available());
    selected_fb.set_secret("oauth:fallback", "fb_tok").unwrap();
    assert_eq!(
        selected_fb.get_secret("oauth:fallback").unwrap().as_deref(),
        Some("fb_tok")
    );

    let selected_unavail = open_vault_with_probe(
        Err("OS keyring unavailable: macOS native write backend not implemented".into()),
        None,
    )
    .unwrap();
    assert_eq!(selected_unavail.backend_name(), "unavailable");
    assert!(!selected_unavail.available());

    let hung_tool = dir.path().join("hung-secret-tool");
    std::fs::write(&hung_tool, "#!/usr/bin/env sh\nsleep 30\n").unwrap();
    std::fs::set_permissions(&hung_tool, std::fs::Permissions::from_mode(0o700)).unwrap();
    let probe_start = std::time::Instant::now();
    let hung_probe =
        OsKeyringVault::probe_program_with_timeout(hung_tool, Duration::from_millis(150));
    assert!(hung_probe.is_err(), "hung secret-tool probe must time out cleanly");
    assert!(
        probe_start.elapsed() < Duration::from_secs(2),
        "readiness probe timeout must be bounded"
    );

    // 3. Audited RustCrypto AES-256-GCM headless fallback: roundtrip, 0600, tamper & mode check.
    let gcm_dir = tempfile::tempdir().unwrap();
    let gcm = Aes256GcmFileVault::open_in_dir(gcm_dir.path()).unwrap();
    assert_eq!(gcm.backend_name(), "aes-256-gcm-file");
    assert!(gcm.available());
    assert_eq!(gcm.get_secret("oauth:slack").unwrap(), None);
    let gcm_secret = "xoxb_audited_aes_gcm_secret_42";
    gcm.set_secret("oauth:slack", gcm_secret).unwrap();
    assert_eq!(gcm.get_secret("oauth:slack").unwrap().as_deref(), Some(gcm_secret));
    assert_eq!(gcm.list_keys().unwrap(), vec!["oauth:slack"]);

    let gcm_path = gcm_dir.path().join("vault.gcm");
    let key_path = gcm_dir.path().join("vault.key");
    let on_disk = std::fs::read_to_string(&gcm_path).unwrap();
    assert!(!on_disk.contains(gcm_secret));
    assert_eq!(std::fs::metadata(&key_path).unwrap().permissions().mode() & 0o777, 0o600);
    assert_eq!(std::fs::metadata(&gcm_path).unwrap().permissions().mode() & 0o777, 0o600);

    // Reopen from disk succeeds.
    let reopened = Aes256GcmFileVault::open_in_dir(gcm_dir.path()).unwrap();
    assert_eq!(reopened.get_secret("oauth:slack").unwrap().as_deref(), Some(gcm_secret));

    // Tampered GCM tag/ciphertext fails authentication cleanly.
    let mut raw = hex::decode(on_disk.trim()).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 0xFF;
    std::fs::write(&gcm_path, hex::encode(raw)).unwrap();
    assert!(reopened.get_secret("oauth:slack").is_err());

    // Overly permissive key file (0644) is refused on reopen.
    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Aes256GcmFileVault::open_in_dir(gcm_dir.path()).is_err());
}

#[tokio::test]
async fn graceful_shutdown_closes_open_authenticated_sse_stream_promptly() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (hub, _broker) = test_hub();
    let caller = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_sse".into(),
            session_id: "s_sse".into(),
            incarnation_id: "i_sse".into(),
            name: "sse_agent".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let sid = hub.sessions().create(&caller.caller);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let hub_serve = Arc::clone(&hub);
    let server_task = tokio::spawn(async move {
        hub_serve
            .serve_with_reap_interval(
                listener,
                async move {
                    let _ = shutdown_rx.await;
                },
                Duration::from_secs(60),
            )
            .await
            .unwrap();
    });

    // Open a real authenticated GET /mcp SSE connection over TCP and keep it open.
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nMcp-Session-Id: {sid}\r\nAccept: text/event-stream\r\n\r\n",
        caller.token
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut head_buf = [0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut head_buf))
        .await
        .expect("SSE response headers timely")
        .unwrap();
    let head = String::from_utf8_lossy(&head_buf[..n]);
    assert!(head.contains("200 OK"), "expected 200 OK SSE header, got: {head}");
    assert!(
        head.to_ascii_lowercase().contains("text/event-stream"),
        "expected text/event-stream header, got: {head}"
    );

    // Trigger shutdown WHILE the authenticated SSE connection is still open!
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(2), server_task)
        .await
        .expect("server future must complete promptly even with open SSE stream")
        .unwrap();

    // SSE stream reaches EOF cleanly once broadcast senders are dropped.
    let mut tail = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut tail))
        .await
        .expect("SSE stream must close on shutdown");
}

#[cfg(unix)]
#[tokio::test]
async fn graceful_shutdown_with_held_initialize_active_reaper_and_open_sse() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let slow_pid_file = dir.path().join("held_init_shutdown.pid");
    let slow_script = format!(
        "import os, time; open({:?}, 'w').write(str(os.getpid())); time.sleep(60)",
        slow_pid_file.to_string_lossy()
    );
    let slow_provider = Arc::new(
        ManagedStdioProvider::new(ManagedStdioConfig {
            id: "held_init_srv".into(),
            display_name: "Held Initialize Server".into(),
            command: "python3".into(),
            args: vec!["-u".into(), "-c".into(), slow_script],
            env: Default::default(),
            idle_ttl_sec: 1,
            default_timeout_ms: 30_000,
        })
        .unwrap(),
    );

    let (hub, _broker) = test_hub();
    hub.register_provider(Arc::clone(&slow_provider) as _)
        .unwrap();
    let caller = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_held".into(),
            session_id: "s_held".into(),
            incarnation_id: "i_held".into(),
            name: "held_agent".into(),
            project: "Nexus".into(),
            role: "agent".into(),
            harness: None,
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();
    let sid = hub.sessions().create(&caller.caller);

    // Start real service with an aggressively ticking 50ms background reaper.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let hub_serve = Arc::clone(&hub);
    let server_task = tokio::spawn(async move {
        hub_serve
            .serve_with_reap_interval(
                listener,
                async move {
                    let _ = shutdown_rx.await;
                },
                Duration::from_millis(50),
            )
            .await
            .unwrap();
    });

    // Hold `slow_provider.process.lock()` inside a 30s slow initialize while reaper ticks!
    let init_task = tokio::spawn({
        let p = Arc::clone(&slow_provider);
        let c = caller.caller.clone();
        async move {
            p.call_tool(ToolCallRequest {
                request_id: "req_held_init".into(),
                tool_id: "slow".into(),
                arguments: json!({}),
                caller: c,
                mcp_session_id: None,
                idempotency_key: None,
                timeout_ms: 30_000,
            })
            .await
        }
    });
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !slow_pid_file.exists() && tokio::time::Instant::now() < wait_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let slow_pid: u32 = std::fs::read_to_string(&slow_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(pid_exists(slow_pid));
    // Give the 50ms background reaper several ticks while `process.lock()` is held.
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Open an authenticated GET /mcp SSE stream concurrently.
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET /mcp HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {}\r\nMcp-Session-Id: {sid}\r\nAccept: text/event-stream\r\n\r\n",
        caller.token
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut head_buf = [0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut head_buf))
        .await
        .expect("SSE response headers timely")
        .unwrap();
    let head = String::from_utf8_lossy(&head_buf[..n]);
    assert!(head.contains("200 OK"), "expected 200 OK SSE header, got: {head}");

    // Trigger shutdown while slow initialize holds the provider lock, reaper ticks, and SSE is open.
    let shutdown_started = std::time::Instant::now();
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(2), server_task)
        .await
        .expect("server must shut down cleanly well before the 3s drain bound")
        .unwrap();
    assert!(shutdown_started.elapsed() < Duration::from_secs(2));

    let mut tail = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read_to_end(&mut tail))
        .await
        .expect("SSE stream must reach EOF cleanly");

    let init_res = tokio::time::timeout(Duration::from_secs(2), init_task)
        .await
        .expect("held initialize caller must unblock immediately on shutdown")
        .unwrap();
    assert!(matches!(init_res, Err(HubError::ProviderOffline(_))));

    let kill_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while pid_exists(slow_pid) && tokio::time::Instant::now() < kill_deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !pid_exists(slow_pid),
        "held-initialize child PID {slow_pid} must be killed before server exit"
    );
}

#[test]
fn token_registry_from_file_fails_honestly_on_corrupt_store() {
    let dir = tempfile::tempdir().unwrap();
    let corrupt = dir.path().join("tokens.json");
    std::fs::write(&corrupt, "{not valid json").unwrap();
    assert!(TokenRegistry::from_file("desk", corrupt).is_err());
}

#[tokio::test]
async fn client_notifications_return_202_accepted_with_empty_body() {
    let (hub, _broker) = test_hub();
    let issued = hub
        .tokens()
        .issue(IssueTokenRequest {
            agent_id: "a_agy_notif".into(),
            session_id: "s_agy_notif".into(),
            incarnation_id: "inc_1".into(),
            name: "anvil".into(),
            project: "default".into(),
            role: "agent".into(),
            harness: Some("agy".into()),
            client_key: None,
            tier: None,
            tier_version: None,
        })
        .unwrap();

    let (init_status, init_headers, _init_body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&issued.token),
        None,
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {}
        })),
    )
    .await;
    assert_eq!(init_status, StatusCode::OK);
    let sid = init_headers
        .get(MCP_SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .expect("Mcp-Session-Id header")
        .to_string();

    for method in [
        "notifications/initialized",
        "notifications/roots/list_changed",
        "notifications/cancelled",
        "notifications/progress",
    ] {
        let (status, _headers, body) = send_json(
            &hub,
            Method::POST,
            "/mcp",
            Some(&issued.token),
            Some(&sid),
            Some(json!({
                "jsonrpc": "2.0",
                "method": method,
                "params": {}
            })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "notification {method} must return 202 Accepted per JSON-RPC 2.0 / MCP 2025-03-26"
        );
        assert_eq!(
            body,
            Value::Null,
            "notification {method} must have an empty body, never an id:null JSON-RPC error"
        );
    }

    // Requests WITH an id for unsupported methods still return JSON-RPC -32601.
    let (status, _headers, body) = send_json(
        &hub,
        Method::POST,
        "/mcp",
        Some(&issued.token),
        Some(&sid),
        Some(json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "server/discover",
            "params": {}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], json!(99));
    assert_eq!(body["error"]["code"], json!(-32601));
}

#[test]
fn zero_client_specific_baking_in_mcp_hub_crate() {
    let src_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut stack = vec![src_dir];
    let forbidden = ["l", "e", "n", "s"].concat();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                let text = std::fs::read_to_string(&path).unwrap().to_ascii_lowercase();
                assert!(
                    !text.contains(&forbidden),
                    "client-specific coupling found in {}",
                    path.display()
                );
            }
        }
    }
}

#[test]
fn manifest_template_declares_display_summary_and_commands() {
    let manifest_path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("nexus-plugin.json.template");
    let parsed: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    assert_eq!(parsed["schemaVersion"], json!(2));
    assert_eq!(parsed["id"], json!("mcp-hub"));
    assert_eq!(parsed["displayName"], json!("MCP Hub"));
    assert!(
        parsed["summary"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty()),
        "manifest must declare non-empty summary"
    );
    assert_eq!(parsed["cliSubcommand"], json!("mcp-hub"));
    let cmds = parsed["commands"].as_array().expect("commands array");
    assert_eq!(cmds.len(), 1);
    assert_eq!(cmds[0]["name"], json!("mcp-hub"));
    let provides = parsed["provides"].as_array().expect("provides array");
    assert!(
        provides.iter().any(|p| p["point"] == json!("mcp.hub.control")),
        "manifest must provide mcp.hub.control extension point"
    );
}
