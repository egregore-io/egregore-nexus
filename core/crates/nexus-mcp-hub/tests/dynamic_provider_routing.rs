//! T-896 (MCP hub 2B follow-ups from review follow-ups):
//! - MCP2B-FU-PENDING-BOUND: a total in-flight count and byte budget for `pull` invocations,
//!   beyond the 64-entry unpolled queue.
//! - MCP2B-FU-LEASE-BOUNDARY: the explicit completion rule (sweep grace): a result is accepted
//!   while its invocation is still admitted, even past the lease deadline, until the offline
//!   transition drains it; new calls check the exact deadline.
//! - MCP2B-FU-OFFLINE-CODE: a fresh `tools/call` to a just-unregistered provider answers -32004
//!   (bounded tombstone), like an in-flight call the removal interrupted; never-registered stays
//!   -32601.

use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::dynamic::{
    test_support, DynamicProvider, RegisterDynamicProviderRequest, SubmitInvocationResultRequest,
    MAX_IN_FLIGHT_PULL_BYTES, MAX_IN_FLIGHT_PULL_INVOCATIONS,
};
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::http::MCP_SESSION_HEADER;
use nexus_mcp_hub::tokens::IssueTokenRequest;
use nexus_mcp_hub::types::{
    HubError, McpProvider, ToolCallRequest, VerifiedCaller, BUILTIN_BUS_PROVIDER_ID,
};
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
    let req = match body {
        Some(b) => builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&b).unwrap()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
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

fn issue_caller(hub: &Arc<McpHub>, agent_id: &str) -> String {
    hub.tokens()
        .issue(IssueTokenRequest {
            agent_id: agent_id.into(),
            session_id: format!("s_{agent_id}"),
            incarnation_id: format!("inc_{agent_id}"),
            name: format!("{agent_id}_name"),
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

fn caller() -> VerifiedCaller {
    let hub = test_hub();
    let tok = issue_caller(&hub, "a_t896");
    hub.tokens().verify(&tok).unwrap()
}

fn pull_provider(provider_id: &str, lease_ttl_sec: u64) -> Arc<DynamicProvider> {
    let req: RegisterDynamicProviderRequest = serde_json::from_value(json!({
        "providerId": provider_id,
        "displayName": "Board",
        "leaseTtlSec": lease_ttl_sec,
        "invoke": { "transport": "pull" },
        "tools": [{ "id": "ping", "description": "Ping.", "inputSchema": { "type": "object" } }]
    }))
    .unwrap();
    DynamicProvider::from_registration(req).unwrap().0
}

fn call_req(caller: &VerifiedCaller, n: usize, arguments: Value) -> ToolCallRequest {
    ToolCallRequest {
        request_id: format!("req_t896_{n}"),
        tool_id: "ping".into(),
        arguments,
        caller: caller.clone(),
        mcp_session_id: None,
        idempotency_key: None,
        timeout_ms: 0,
    }
}

fn ok_result() -> SubmitInvocationResultRequest {
    serde_json::from_value(json!({ "content": [{ "type": "text", "text": "ok" }] })).unwrap()
}

async fn wait_until_lapsed(p: &DynamicProvider) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while p.online() {
        assert!(Instant::now() < deadline, "lease did not lapse");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn total_in_flight_count_is_bounded_beyond_the_unpolled_queue() {
    let p = pull_provider("budget_count", 60);
    let who = caller();
    let mut calls = Vec::new();
    // Admit and poll one at a time: the unpolled queue never exceeds 1, so only the total
    // in-flight bound can stop admission.
    let mut first_request_id = None;
    for n in 0..MAX_IN_FLIGHT_PULL_INVOCATIONS {
        let prov = Arc::clone(&p);
        let req = call_req(&who, n, json!({}));
        calls.push(tokio::spawn(async move { prov.call_tool(req).await }));
        let polled = p
            .poll_next_invocation(None, Some(5_000))
            .await
            .unwrap()
            .expect("admitted invocation is polled");
        first_request_id.get_or_insert(polled.request_id);
    }
    let over = p
        .call_tool(call_req(&who, 10_000, json!({})))
        .await
        .expect_err("the in-flight bound refuses one more");
    assert!(
        matches!(&over, HubError::Upstream(msg) if msg.contains("too much work in flight")),
        "{over:?}"
    );
    // Completing one frees one slot.
    assert!(p
        .submit_invocation_result(&first_request_id.unwrap(), ok_result())
        .unwrap());
    let prov = Arc::clone(&p);
    let req = call_req(&who, 10_001, json!({}));
    let again = tokio::spawn(async move { prov.call_tool(req).await });
    assert!(p
        .poll_next_invocation(None, Some(5_000))
        .await
        .unwrap()
        .is_some());
    p.mark_offline(nexus_mcp_hub::dynamic::RegistrationEnd::Shutdown);
    let _ = again.await;
    for call in calls {
        let _ = call.await;
    }
}

#[tokio::test]
async fn total_in_flight_bytes_are_bounded() {
    let p = pull_provider("budget_bytes", 60);
    let who = caller();
    // ~1.5 MiB arguments: under the 2 MiB per-payload limit; five fit in 8 MiB, a sixth does not.
    let big = "x".repeat(1_500_000);
    let mut calls = Vec::new();
    let mut admitted = 0usize;
    for n in 0..5 {
        let prov = Arc::clone(&p);
        let req = call_req(&who, n, json!({ "blob": big }));
        calls.push(tokio::spawn(async move { prov.call_tool(req).await }));
        admitted += 1;
    }
    // Let the five be admitted (queued, unpolled: far below the 64-entry queue bound).
    let polled = p
        .poll_next_invocation(None, Some(5_000))
        .await
        .unwrap()
        .expect("first admitted");
    assert!(admitted * 1_500_000 < MAX_IN_FLIGHT_PULL_BYTES);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let over = p
        .call_tool(call_req(&who, 99, json!({ "blob": big })))
        .await
        .expect_err("the byte budget refuses the sixth");
    assert!(
        matches!(&over, HubError::Upstream(msg) if msg.contains("too much work in flight")),
        "{over:?}"
    );
    // Completing one releases its bytes.
    assert!(p
        .submit_invocation_result(&polled.request_id, ok_result())
        .unwrap());
    let prov = Arc::clone(&p);
    let req = call_req(&who, 100, json!({ "blob": big }));
    let again = tokio::spawn(async move { prov.call_tool(req).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !again.is_finished(),
        "the sixth is admitted after one completes"
    );
    p.mark_offline(nexus_mcp_hub::dynamic::RegistrationEnd::Shutdown);
    let _ = again.await;
    for call in calls {
        let _ = call.await;
    }
}

#[tokio::test]
async fn a_result_is_accepted_after_the_lease_deadline_until_the_offline_transition() {
    let p = pull_provider("grace_srv", 1);
    let who = caller();
    let prov = Arc::clone(&p);
    let req = call_req(&who, 1, json!({}));
    let call = tokio::spawn(async move { prov.call_tool(req).await });
    let polled = p
        .poll_next_invocation(None, Some(5_000))
        .await
        .unwrap()
        .expect("admitted");
    wait_until_lapsed(&p).await;
    // New work checks the exact deadline.
    assert!(matches!(
        p.call_tool(call_req(&who, 2, json!({}))).await,
        Err(HubError::ProviderOffline(_))
    ));
    // The admitted invocation can still complete (sweep grace).
    assert!(p
        .submit_invocation_result(&polled.request_id, ok_result())
        .unwrap());
    assert!(call.await.unwrap().is_ok());
}

#[tokio::test]
async fn the_offline_transition_ends_the_grace_and_the_late_result_is_unknown() {
    let p = pull_provider("grace_end_srv", 1);
    let who = caller();
    let prov = Arc::clone(&p);
    let req = call_req(&who, 1, json!({}));
    let call = tokio::spawn(async move { prov.call_tool(req).await });
    let polled = p
        .poll_next_invocation(None, Some(5_000))
        .await
        .unwrap()
        .expect("admitted");
    wait_until_lapsed(&p).await;
    assert!(
        p.reap_idle().await,
        "the reaper performs the offline transition"
    );
    assert!(matches!(
        call.await.unwrap(),
        Err(HubError::ProviderOffline(_))
    ));
    assert!(!p
        .submit_invocation_result(&polled.request_id, ok_result())
        .unwrap());
}

async fn init_session(hub: &Arc<McpHub>, tok: &str) -> String {
    let (st, headers, _) = send_req(
        hub,
        Method::POST,
        "/mcp",
        Some(tok),
        None,
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    headers
        .get(MCP_SESSION_HEADER)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string()
}

async fn call_wire(hub: &Arc<McpHub>, tok: &str, sid: &str, name: &str) -> Value {
    let (st, _, resp) = send_req(
        hub,
        Method::POST,
        "/mcp",
        Some(tok),
        Some(sid),
        Some(json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": { "name": name, "arguments": {} }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    resp
}

async fn register(hub: &Arc<McpHub>, provider_id: &str) -> String {
    let (st, _, reg) = send_req(
        hub,
        Method::POST,
        "/providers/register",
        Some("admin-secret"),
        None,
        Some(json!({
            "providerId": provider_id,
            "displayName": "Board",
            "ifVacant": true,
            "invoke": { "transport": "pull" },
            "tools": [{ "id": "ping", "description": "Ping.", "inputSchema": { "type": "object" } }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{reg}");
    reg["registrationId"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn a_just_unregistered_provider_answers_offline_not_unknown_tool() {
    let hub = test_hub();
    let tok = issue_caller(&hub, "a_tomb");
    let sid = init_session(&hub, &tok).await;
    let reg_id = register(&hub, "tomb_srv").await;
    let (st, _, _) = send_req(
        &hub,
        Method::DELETE,
        &format!("/providers/tomb_srv?registrationId={reg_id}"),
        Some("admin-secret"),
        None,
        None,
    )
    .await;
    assert!(st.is_success(), "unregister: {st}");

    let resp = call_wire(&hub, &tok, &sid, "tomb_srv__ping").await;
    assert_eq!(resp["error"]["code"], -32004, "{resp}");

    // A provider that never existed is still an unknown tool.
    let resp = call_wire(&hub, &tok, &sid, "never_srv__ping").await;
    assert_eq!(resp["error"]["code"], -32601, "{resp}");

    // Re-registering clears the tombstone: the tool resolves again (the call then waits for a
    // worker, so only check that a removed-then-unknown tool on the live provider is -32601).
    register(&hub, "tomb_srv").await;
    assert!(!hub.was_recently_removed_dynamic("tomb_srv"));
    let resp = call_wire(&hub, &tok, &sid, "tomb_srv__missing").await;
    assert_eq!(resp["error"]["code"], -32601, "{resp}");
}

async fn replacement_while_old_provider_drains(id: &'static str, generic: bool) {
    let hub = test_hub();
    let token = issue_caller(&hub, "a_tomb_race");
    let session = init_session(&hub, &token).await;
    let registration = register(&hub, id).await;
    let old = hub.get_dynamic_provider(id).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(resume_rx);
    let deadline = Duration::from_secs(10);
    test_support::set_unregister_pre_drain_hook(
        id,
        Some(Arc::new(move || {
            entered_tx.send(()).unwrap();
            resume_rx.lock().unwrap().recv_timeout(deadline).unwrap();
        })),
    );
    let removal = {
        let hub = Arc::clone(&hub);
        let registration = registration.clone();
        std::thread::spawn(move || {
            if generic {
                assert!(hub.unregister_provider(id).is_some());
            } else {
                hub.unregister_dynamic_provider(id, Some(&registration))
                    .unwrap();
            }
        })
    };
    entered_rx
        .recv_timeout(deadline)
        .expect("unregister reached the old registration's drain");

    let gap = call_wire(&hub, &token, &session, &format!("{id}__ping")).await;
    let successor_id = register(&hub, id).await;
    resume_tx.send(()).unwrap();
    removal.join().unwrap();
    test_support::set_unregister_pre_drain_hook(id, None);

    assert_ne!(successor_id, registration);
    assert!(!hub.was_recently_removed_dynamic(id), "stale tombstone");
    assert_eq!(gap["error"]["code"], -32004, "{gap}");
    assert!(!old.online());
    let successor = hub.get_dynamic_provider(id).unwrap();
    assert_eq!(successor.registration_id(), successor_id);
    assert!(successor.online());
}

#[tokio::test]
async fn dynamic_unregister_cannot_stamp_a_tombstone_after_reregistration() {
    replacement_while_old_provider_drains("tomb_race_dynamic", false).await;
}

#[tokio::test]
async fn generic_unregister_cannot_stamp_a_tombstone_after_reregistration() {
    replacement_while_old_provider_drains("tomb_race_generic", true).await;
}

#[tokio::test]
async fn a_non_dynamic_successor_also_clears_the_old_dynamic_tombstone() {
    let hub = test_hub();
    let id = BUILTIN_BUS_PROVIDER_ID;
    let builtin = hub.unregister_provider(id).unwrap();
    let registration = register(&hub, id).await;
    hub.unregister_dynamic_provider(id, Some(&registration))
        .unwrap();
    assert!(hub.was_recently_removed_dynamic(id));
    hub.register_provider(builtin).unwrap();
    assert!(!hub.was_recently_removed_dynamic(id));
    assert!(hub.unregister_provider(id).is_some());
    assert!(!hub.was_recently_removed_dynamic(id));
}
