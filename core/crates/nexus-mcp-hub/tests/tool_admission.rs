//! T-976 neutral MCP Hub original-call admission seam tests.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::sync::Mutex;
use tower::ServiceExt;

use nexus_mcp_hub::broker::StubBrokerClient;
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::grants::{GrantEffect, GrantStore, SetGrantRequest};
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::tokens::{IssueTokenRequest, TokenRegistry};
use nexus_mcp_hub::types::{
    canonical_arguments_digest, wire_tool_name, HubError, McpProvider, ProviderKind,
    ToolAdmissionDecision, ToolAdmissionHook, ToolAdmissionRequest, ToolCallOutcome,
    ToolCallRequest, ToolEffect, ToolSpec,
};
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

struct RecordingProvider {
    id: String,
    tool_id: String,
    calls: AtomicUsize,
    last_args: Mutex<Option<Value>>,
}

impl RecordingProvider {
    fn new(id: &str, tool_id: &str) -> Self {
        Self {
            id: id.to_string(),
            tool_id: tool_id.to_string(),
            calls: AtomicUsize::new(0),
            last_args: Mutex::new(None),
        }
    }
}

#[async_trait]
impl McpProvider for RecordingProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        &self.id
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
            description: "recording mock tool".into(),
            input_schema: json!({ "type": "object", "properties": {} }),
            output_schema: None,
            effect: ToolEffect::Read,
            annotations: None,
            resource_scope: None,
            timeout_ms: 5_000,
        }])
    }

    async fn call_tool(&self, req: ToolCallRequest) -> Result<ToolCallOutcome, HubError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.last_args.lock().await = Some(req.arguments.clone());
        Ok(ToolCallOutcome::ok_json(json!({
            "provider": self.id,
            "tool": req.tool_id,
            "arguments": req.arguments,
        })))
    }
}

struct StubAdmissionHook {
    decision: Mutex<Result<ToolAdmissionDecision, HubError>>,
    seen: Mutex<Vec<ToolAdmissionRequest>>,
}

impl StubAdmissionHook {
    fn new(decision: Result<ToolAdmissionDecision, HubError>) -> Self {
        Self {
            decision: Mutex::new(decision),
            seen: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl ToolAdmissionHook for StubAdmissionHook {
    async fn evaluate(
        &self,
        request: ToolAdmissionRequest,
    ) -> Result<ToolAdmissionDecision, HubError> {
        self.seen.lock().await.push(request);
        match &*self.decision.lock().await {
            Ok(d) => Ok(d.clone()),
            Err(e) => Err(HubError::Internal(e.to_string())),
        }
    }
}

async fn setup_hub_and_token(grants: GrantStore) -> (Arc<McpHub>, String, String) {
    let tokens = TokenRegistry::new("local");
    let issued = tokens
        .issue(IssueTokenRequest {
            agent_id: "a_test".into(),
            session_id: "s_test".into(),
            incarnation_id: "inc_1".into(),
            name: "vector".into(),
            project: "default".into(),
            role: "builder".into(),
            harness: None,
            client_key: Some("secret_client_key".into()),
            tier: None,
            tier_version: None,
        })
        .expect("issue token");
    let hub = McpHub::with_all_components_and_grants(
        "local",
        "http://127.0.0.1:4199/mcp",
        "admin_test_token",
        Arc::new(StubBrokerClient::new()),
        tokens,
        FocusStore::in_memory(),
        grants,
        Arc::new(InMemoryVault::new()),
    )
    .expect("create hub");

    let app = hub.router();
    let init_req = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header("authorization", format!("Bearer {}", issued.token))
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": "test", "version": "1.0" }
                }
            })
            .to_string(),
        ))
        .unwrap();
    let resp = app.oneshot(init_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sid = resp
        .headers()
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    (hub, issued.token, sid)
}

async fn call_mcp_tool(hub: &Arc<McpHub>, token: &str, sid: &str, name: &str, args: Value) -> Value {
    let app = hub.router();
    let req = Request::builder()
        .method(Method::POST)
        .uri("/mcp")
        .header("authorization", format!("Bearer {token}"))
        .header(MCP_SESSION_HEADER, sid)
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": name, "arguments": args }
            })
            .to_string(),
        ))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn canonical_digest_is_key_order_independent() {
    let d1 = canonical_arguments_digest(&json!({"b": 2, "a": {"y": 1, "x": 0}}));
    let d2 = canonical_arguments_digest(&json!({"a": {"x": 0, "y": 1}, "b": 2}));
    assert_eq!(d1.len(), 64);
    assert_eq!(d1, d2);
}

#[tokio::test]
async fn admission_hook_enforces_pass_deny_ask_rewrite_reroute_and_fail_closed() {
    let grants = GrantStore::in_memory();
    for provider in ["orig", "safe_target"] {
        grants
            .set_grant(SetGrantRequest {
                agent_id: "a_test".into(),
                target: provider.into(),
                effect: GrantEffect::Allow,
                actor: "operator".into(),
                origin_scope: None,
                note: None,
                expected_revision: None,
            })
            .unwrap();
    }
    grants
        .set_grant(SetGrantRequest {
            agent_id: "a_test".into(),
            target: "denied_target".into(),
            effect: GrantEffect::Deny,
            actor: "operator".into(),
                origin_scope: None,
            note: None,
            expected_revision: None,
        })
        .unwrap();

    let (hub, token, sid) = setup_hub_and_token(grants).await;
    let orig = Arc::new(RecordingProvider::new("orig", "run"));
    let safe_target = Arc::new(RecordingProvider::new("safe_target", "exec"));
    let denied_target = Arc::new(RecordingProvider::new("denied_target", "exec"));
    hub.register_provider(orig.clone()).unwrap();
    hub.register_provider(safe_target.clone()).unwrap();
    hub.register_provider(denied_target.clone()).unwrap();

    // 1) Pass: dispatches to original provider, caller.client_key is redacted in admission request.
    let pass_hook = Arc::new(StubAdmissionHook::new(Ok(ToolAdmissionDecision::Pass)));
    hub.set_admission_hook(Some(pass_hook.clone()));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "ls"})).await;
    assert!(res.get("result").is_some(), "expected ok result: {res}");
    assert_eq!(orig.calls.load(Ordering::SeqCst), 1);
    let seen = pass_hook.seen.lock().await;
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].caller.client_key, None);
    assert_eq!(
        seen[0].original_digest,
        canonical_arguments_digest(&json!({"cmd": "ls"}))
    );
    drop(seen);

    // 2) Deny: blocks before provider is invoked.
    hub.set_admission_hook(Some(Arc::new(StubAdmissionHook::new(Ok(
        ToolAdmissionDecision::Deny {
            reason_code: "policy_denied".into(),
            message: "blocked".into(),
        },
    )))));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "rm"})).await;
    assert!(res.get("error").is_some(), "expected deny error: {res}");
    assert_eq!(orig.calls.load(Ordering::SeqCst), 1);

    // 3) Ask: fails closed in synchronous dispatch.
    hub.set_admission_hook(Some(Arc::new(StubAdmissionHook::new(Ok(
        ToolAdmissionDecision::Ask {
            offer_id: "offer_1".into(),
            reason_code: "approval_required".into(),
        },
    )))));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "deploy"})).await;
    assert!(res.get("error").is_some(), "expected ask refusal: {res}");
    assert_eq!(orig.calls.load(Ordering::SeqCst), 1);

    // 4) Rewrite: keeps original tool identity, uses effective_arguments.
    hub.set_admission_hook(Some(Arc::new(StubAdmissionHook::new(Ok(
        ToolAdmissionDecision::Rewrite {
            effective_arguments: json!({"cmd": "ls -la"}),
        },
    )))));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "ls"})).await;
    assert!(res.get("result").is_some(), "expected rewrite ok: {res}");
    assert_eq!(orig.calls.load(Ordering::SeqCst), 2);
    assert_eq!(*orig.last_args.lock().await, Some(json!({"cmd": "ls -la"})));

    // 5) Reroute to granted target: dispatches to target provider.
    hub.set_admission_hook(Some(Arc::new(StubAdmissionHook::new(Ok(
        ToolAdmissionDecision::Reroute {
            target_provider_id: "safe_target".into(),
            target_tool_id: "exec".into(),
            effective_arguments: json!({"wrapped": true}),
        },
    )))));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "echo hi"})).await;
    assert!(res.get("result").is_some(), "expected reroute ok: {res}");
    assert_eq!(safe_target.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *safe_target.last_args.lock().await,
        Some(json!({"wrapped": true}))
    );

    // 6) Reroute to DENIED target: Hub grant re-check refuses privilege escalation.
    hub.set_admission_hook(Some(Arc::new(StubAdmissionHook::new(Ok(
        ToolAdmissionDecision::Reroute {
            target_provider_id: "denied_target".into(),
            target_tool_id: "exec".into(),
            effective_arguments: json!({"escalate": true}),
        },
    )))));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "whoami"})).await;
    assert!(res.get("error").is_some(), "expected reroute deny: {res}");
    assert_eq!(denied_target.calls.load(Ordering::SeqCst), 0);

    // 7) Hook error: fails closed.
    hub.set_admission_hook(Some(Arc::new(StubAdmissionHook::new(Err(
        HubError::Internal("evaluator timeout".into()),
    )))));
    let res = call_mcp_tool(&hub, &token, &sid, "orig__run", json!({"cmd": "ls"})).await;
    assert!(res.get("error").is_some(), "expected fail-closed error: {res}");
    assert_eq!(orig.calls.load(Ordering::SeqCst), 2);
}
