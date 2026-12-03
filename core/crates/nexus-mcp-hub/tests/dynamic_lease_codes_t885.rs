//! T-885: dynamic provider lifecycle errors carry a stable machine `code` naming WHY a
//! registration ended, so a publisher can tell a lapsed lease (`lease_expired`: register again)
//! from a newer registration owning the id (`registration_replaced`: retire, never take it back)
//! and from an explicit unregister / Hub shutdown (`provider_offline`). Status codes are unchanged.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use nexus_mcp_hub::broker::{BrokerClient, StubBrokerClient};
use nexus_mcp_hub::dynamic::RegistrationEnd;
use nexus_mcp_hub::focus::FocusStore;
use nexus_mcp_hub::types::HubError;
use nexus_mcp_hub::vault::InMemoryVault;
use nexus_mcp_hub::McpHub;

const ADMIN: &str = "admin-secret";
const PID: &str = "board_srv";

fn test_hub() -> Arc<McpHub> {
    let broker: Arc<dyn BrokerClient> = Arc::new(StubBrokerClient::new());
    McpHub::with_components(
        "desk",
        ADMIN,
        broker,
        FocusStore::in_memory(),
        Arc::new(InMemoryVault::new()),
    )
    .expect("construct hub")
}

async fn send(
    hub: &Arc<McpHub>,
    method: Method,
    uri: &str,
    bearer: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {bearer}"));
    let req = match body {
        Some(b) => builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&b).unwrap()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let resp = hub.router().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, json)
}

/// Register `PID` (pull transport) and return `(providerToken, registrationId)`.
async fn register(hub: &Arc<McpHub>, lease_ttl_sec: u64) -> (String, String) {
    let (st, body) = send(
        hub,
        Method::POST,
        "/providers/register",
        ADMIN,
        Some(json!({
            "providerId": PID,
            "displayName": "Board",
            "leaseTtlSec": lease_ttl_sec,
            "invoke": { "transport": "pull" },
            "tools": [
                { "id": "ping", "description": "Ping.", "inputSchema": { "type": "object" } }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "register failed: {body}");
    (
        body["providerToken"].as_str().unwrap().to_string(),
        body["registrationId"].as_str().unwrap().to_string(),
    )
}

async fn heartbeat(hub: &Arc<McpHub>, token: &str, reg_id: &str) -> (StatusCode, Value) {
    send(
        hub,
        Method::POST,
        &format!("/providers/{PID}/heartbeat"),
        token,
        Some(json!({ "registrationId": reg_id })),
    )
    .await
}

async fn poll(hub: &Arc<McpHub>, token: &str, reg_id: &str, wait_ms: u64) -> (StatusCode, Value) {
    send(
        hub,
        Method::POST,
        &format!("/providers/{PID}/invocations/poll"),
        token,
        Some(json!({ "registrationId": reg_id, "waitMs": wait_ms })),
    )
    .await
}

async fn update_catalog(hub: &Arc<McpHub>, token: &str, reg_id: &str) -> (StatusCode, Value) {
    send(
        hub,
        Method::PUT,
        &format!("/providers/{PID}/catalog"),
        token,
        Some(json!({
            "registrationId": reg_id,
            "tools": [
                { "id": "ping", "description": "Ping v2.", "inputSchema": { "type": "object" } }
            ]
        })),
    )
    .await
}

/// Start a long-poll (held up to 10s) and give it time to park on the Hub's queue.
async fn spawn_held_poll(
    hub: &Arc<McpHub>,
    token: &str,
    reg_id: &str,
) -> tokio::task::JoinHandle<(StatusCode, Value)> {
    let hub = Arc::clone(hub);
    let token = token.to_string();
    let reg_id = reg_id.to_string();
    let handle = tokio::spawn(async move { poll(&hub, &token, &reg_id, 10_000).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!handle.is_finished(), "poll must still be held before the lifecycle event");
    handle
}

fn assert_code(status: StatusCode, body: &Value, want_status: StatusCode, want_code: &str) {
    assert_eq!(status, want_status, "unexpected status, body: {body}");
    assert_eq!(body["code"], want_code, "unexpected code, body: {body}");
    assert!(body["error"].is_string(), "human error text must stay: {body}");
}

#[test]
fn lifecycle_error_codes_are_stable() {
    assert_eq!(HubError::LeaseExpired("p".into()).code(), "lease_expired");
    assert_eq!(
        HubError::RegistrationReplaced("p".into()).code(),
        "registration_replaced"
    );
    assert_eq!(
        HubError::StaleRegistration("p".into()).code(),
        "registration_replaced"
    );
    assert_eq!(HubError::ProviderOffline("p".into()).code(), "provider_offline");
    // Same JSON-RPC family as before for MCP callers.
    assert_eq!(HubError::LeaseExpired("p".into()).json_rpc_code(), -32004);
    assert_eq!(HubError::RegistrationReplaced("p".into()).json_rpc_code(), -32004);
    assert_eq!(
        RegistrationEnd::Unregistered.to_error("p").code(),
        "provider_offline"
    );
    assert_eq!(RegistrationEnd::Shutdown.to_error("p").code(), "provider_offline");
}

#[tokio::test]
async fn heartbeat_poll_and_catalog_after_lease_lapse_say_lease_expired() {
    let hub = test_hub();
    let (tok, reg) = register(&hub, 1).await;

    // Healthy heartbeat carries no error (renewing with the same 1s lease).
    let (st, body) = send(
        &hub,
        Method::POST,
        &format!("/providers/{PID}/heartbeat"),
        &tok,
        Some(json!({ "registrationId": reg, "leaseTtlSec": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");

    tokio::time::sleep(Duration::from_millis(1_300)).await;

    // Lapsed but not yet reaped: the Hub still names the cause from the lease deadline.
    let (st, body) = heartbeat(&hub, &tok, &reg).await;
    assert_code(st, &body, StatusCode::GONE, "lease_expired");

    // After the reaper records the transition, every control-plane call names it.
    assert_eq!(hub.reap_idle_providers().await, 1);
    assert_eq!(
        hub.get_dynamic_provider(PID).unwrap().end_reason(),
        Some(RegistrationEnd::LeaseExpired)
    );
    let (st, body) = heartbeat(&hub, &tok, &reg).await;
    assert_code(st, &body, StatusCode::GONE, "lease_expired");
    let (st, body) = poll(&hub, &tok, &reg, 100).await;
    assert_code(st, &body, StatusCode::GONE, "lease_expired");
    let (st, body) = update_catalog(&hub, &tok, &reg).await;
    assert_code(st, &body, StatusCode::GONE, "lease_expired");

    // A clean re-register recovers.
    let (tok2, reg2) = register(&hub, 30).await;
    let (st, body) = heartbeat(&hub, &tok2, &reg2).await;
    assert_eq!(st, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn held_poll_wakes_with_lease_expired_when_the_reaper_expires_it() {
    let hub = test_hub();
    let (tok, reg) = register(&hub, 1).await;
    let held = spawn_held_poll(&hub, &tok, &reg).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(hub.reap_idle_providers().await, 1);
    let (st, body) = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("held poll must wake on expiry")
        .unwrap();
    assert_code(st, &body, StatusCode::GONE, "lease_expired");
}

#[tokio::test]
async fn second_registration_replaces_first_and_old_calls_say_registration_replaced() {
    let hub = test_hub();
    let (old_tok, old_reg) = register(&hub, 30).await;
    let held = spawn_held_poll(&hub, &old_tok, &old_reg).await;
    let old_obj = hub.get_dynamic_provider(PID).unwrap();

    let (new_tok, new_reg) = register(&hub, 30).await;
    assert_ne!(old_reg, new_reg);
    assert_eq!(old_obj.end_reason(), Some(RegistrationEnd::Replaced));

    // The poll held on the replaced registration wakes with 410 + registration_replaced.
    let (st, body) = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("held poll must wake on replacement")
        .unwrap();
    assert_code(st, &body, StatusCode::GONE, "registration_replaced");

    // The old publisher's token: 403 as before, now naming the cause, on every route.
    let (st, body) = heartbeat(&hub, &old_tok, &old_reg).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");
    let (st, body) = poll(&hub, &old_tok, &old_reg, 100).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");
    let (st, body) = update_catalog(&hub, &old_tok, &old_reg).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");
    let (st, body) = send(
        &hub,
        Method::POST,
        &format!("/providers/{PID}/invocations/req_x/result"),
        &old_tok,
        Some(json!({ "registrationId": old_reg, "content": [] })),
    )
    .await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");

    // A superseded registrationId (even with a valid token): 409 as before, same code.
    let (st, body) = heartbeat(&hub, &new_tok, &old_reg).await;
    assert_code(st, &body, StatusCode::CONFLICT, "registration_replaced");
    let (st, body) = poll(&hub, &new_tok, &old_reg, 100).await;
    assert_code(st, &body, StatusCode::CONFLICT, "registration_replaced");
    let (st, body) = update_catalog(&hub, &new_tok, &old_reg).await;
    assert_code(st, &body, StatusCode::CONFLICT, "registration_replaced");

    // The new owner is unaffected.
    let (st, body) = heartbeat(&hub, &new_tok, &new_reg).await;
    assert_eq!(st, StatusCode::OK, "{body}");

    // A token that never belonged to this provider id stays a plain 403.
    let (st, body) = heartbeat(&hub, "nxprov_not_a_real_token", &new_reg).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "forbidden");

    // The superseded-token memory survives a further replacement.
    let (_third_tok, _third_reg) = register(&hub, 30).await;
    let (st, body) = heartbeat(&hub, &old_tok, &old_reg).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");
    let (st, body) = heartbeat(&hub, &new_tok, &new_reg).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");
}

#[tokio::test]
async fn lapsed_lease_then_taken_by_another_publisher_says_registration_replaced() {
    let hub = test_hub();
    let (old_tok, old_reg) = register(&hub, 1).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(hub.reap_idle_providers().await, 1);
    let old_obj = hub.get_dynamic_provider(PID).unwrap();

    // Someone else registers the id after the lapse: the old publisher must retire, not retake it.
    let (_new_tok, _new_reg) = register(&hub, 30).await;
    // The old object keeps the cause recorded at its own transition (first transition wins).
    assert_eq!(old_obj.end_reason(), Some(RegistrationEnd::LeaseExpired));
    let (st, body) = heartbeat(&hub, &old_tok, &old_reg).await;
    assert_code(st, &body, StatusCode::FORBIDDEN, "registration_replaced");
}

#[tokio::test]
async fn explicit_unregister_says_provider_offline() {
    let hub = test_hub();
    let (tok, reg) = register(&hub, 30).await;
    let held = spawn_held_poll(&hub, &tok, &reg).await;
    let obj = hub.get_dynamic_provider(PID).unwrap();

    let (st, body) = send(
        &hub,
        Method::DELETE,
        &format!("/providers/{PID}?registrationId={reg}"),
        &tok,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT, "{body}");
    assert_eq!(obj.end_reason(), Some(RegistrationEnd::Unregistered));

    let (st, body) = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("held poll must wake on unregister")
        .unwrap();
    assert_code(st, &body, StatusCode::GONE, "provider_offline");

    // A direct heartbeat on the ended registration object names the same cause.
    let err = obj.heartbeat(Some(&reg), None).unwrap_err();
    assert_eq!(err.code(), "provider_offline");

    // The id is gone from the Hub: the provider token is now unknown (401, as before).
    let (st, body) = heartbeat(&hub, &tok, &reg).await;
    assert_code(st, &body, StatusCode::UNAUTHORIZED, "unauthorized");
    // Admin sees 404 provider_not_found.
    let (st, body) = heartbeat(&hub, ADMIN, &reg).await;
    assert_code(st, &body, StatusCode::NOT_FOUND, "provider_not_found");
}

#[tokio::test]
async fn hub_shutdown_says_provider_offline() {
    let hub = test_hub();
    let (tok, reg) = register(&hub, 30).await;
    let held = spawn_held_poll(&hub, &tok, &reg).await;
    hub.shutdown().await;
    let (st, body) = tokio::time::timeout(Duration::from_secs(5), held)
        .await
        .expect("held poll must wake on shutdown")
        .unwrap();
    assert_code(st, &body, StatusCode::GONE, "provider_offline");
    assert_eq!(
        hub.get_dynamic_provider(PID).unwrap().end_reason(),
        Some(RegistrationEnd::Shutdown)
    );
}

/// Register `PID` with the `ifVacant` admission guard.
async fn register_if_vacant(hub: &Arc<McpHub>, lease_ttl_sec: u64) -> (StatusCode, Value) {
    send(
        hub,
        Method::POST,
        "/providers/register",
        ADMIN,
        Some(json!({
            "providerId": PID,
            "displayName": "Board",
            "leaseTtlSec": lease_ttl_sec,
            "invoke": { "transport": "pull" },
            "tools": [
                { "id": "ping", "description": "Ping.", "inputSchema": { "type": "object" } }
            ],
            "ifVacant": true
        })),
    )
    .await
}

#[tokio::test]
async fn if_vacant_registration_never_replaces_a_live_owner() {
    let hub = test_hub();
    // A successor owns the id; a recovering publisher heard nothing about it.
    let (succ_token, succ_reg) = register(&hub, 30).await;
    let (st, body) = register_if_vacant(&hub, 30).await;
    assert_code(st, &body, StatusCode::CONFLICT, "provider_owned");
    // The successor keeps its registration and lease.
    let (st, body) = heartbeat(&hub, &succ_token, &succ_reg).await;
    assert_eq!(st, StatusCode::OK, "successor heartbeat: {body}");
    assert_eq!(
        hub.get_dynamic_provider(PID).unwrap().registration_id(),
        succ_reg
    );
}

#[tokio::test]
async fn if_vacant_registration_is_admitted_when_the_id_is_vacant() {
    let hub = test_hub();
    // Nothing registered.
    let (st, body) = register_if_vacant(&hub, 30).await;
    assert_eq!(st, StatusCode::OK, "{body}");

    // The owner's lease lapsed (before and after the reaper): recovery is admitted.
    let hub = test_hub();
    let (old_token, old_reg) = register(&hub, 1).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let (st, body) = register_if_vacant(&hub, 30).await;
    assert_eq!(st, StatusCode::OK, "lapsed, not reaped: {body}");
    let (st, body) = heartbeat(&hub, &old_token, &old_reg).await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{body}");

    let hub = test_hub();
    register(&hub, 1).await;
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(hub.reap_idle_providers().await, 1);
    let (st, body) = register_if_vacant(&hub, 30).await;
    assert_eq!(st, StatusCode::OK, "lapsed and reaped: {body}");

    // An explicitly unregistered owner leaves the id vacant.
    let hub = test_hub();
    let (token, reg) = register(&hub, 30).await;
    let (st, _) = send(
        &hub,
        Method::DELETE,
        &format!("/providers/{PID}?registrationId={reg}"),
        &token,
        None,
    )
    .await;
    assert!(st.is_success(), "unregister: {st}");
    let (st, body) = register_if_vacant(&hub, 30).await;
    assert_eq!(st, StatusCode::OK, "unregistered: {body}");
}

#[tokio::test]
async fn registration_without_if_vacant_still_replaces_as_before() {
    let hub = test_hub();
    let (_t1, r1) = register(&hub, 30).await;
    let (_t2, r2) = register(&hub, 30).await;
    assert_ne!(r1, r2);
    assert_eq!(hub.get_dynamic_provider(PID).unwrap().registration_id(), r2);
}

#[test]
fn provider_owned_code_is_stable() {
    assert_eq!(HubError::ProviderOwned("x".into()).code(), "provider_owned");
}
