use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use nexus::daemon::mcp_hub_client::{
    issue_launch_token_with_policy, issue_launch_token_with_required, revoke_tokens_best_effort,
    HubTokenIssueParams, HubTokenRevokeParams,
};
use nexus_common::{mcp_hub_discovery_path, write_private_file_atomic, NexusError};
use serde_json::{json, Value};
use tokio::net::TcpListener;

const ADMIN_TOKEN: &str = "nxadm_test_admin_secret_001";
const ISSUED_TOKEN: &str = "nxmcp_issued_agent_token_002";

#[derive(Clone, Default)]
struct MockControlState {
    issue_bodies: Arc<Mutex<Vec<Value>>>,
    revoke_bodies: Arc<Mutex<Vec<Value>>>,
    hub_url_override: Arc<Mutex<Option<String>>>,
    issue_broker_mode_override: Arc<Mutex<Option<Option<String>>>>,
    issue_ready_override: Arc<Mutex<Option<Option<bool>>>>,
    issue_status_override: Arc<Mutex<Option<StatusCode>>>,
    issue_raw_body_override: Arc<Mutex<Option<String>>>,
}

fn check_admin_auth(headers: &HeaderMap) -> bool {
    let expected = format!("Bearer {ADMIN_TOKEN}");
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == expected)
}

async fn handle_issue(
    State(state): State<MockControlState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if !check_admin_auth(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
    }
    if let Some(status) = *state.issue_status_override.lock().unwrap() {
        return (status, Json(json!({ "error": "injected status" }))).into_response();
    }
    if let Some(raw) = state.issue_raw_body_override.lock().unwrap().clone() {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            raw,
        )
            .into_response();
    }
    state.issue_bodies.lock().unwrap().push(body);
    let hub_url = state
        .hub_url_override
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| "http://127.0.0.1:4102/mcp".to_string());
    let broker_mode = state
        .issue_broker_mode_override
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| Some("live".to_string()));
    let ready = state
        .issue_ready_override
        .lock()
        .unwrap()
        .clone()
        .unwrap_or(Some(true));
    let mut payload = json!({
        "token": ISSUED_TOKEN,
        "hubUrl": hub_url,
        "suppressedServers": ["nexus-bus", "github", "nexus"]
    });
    if let Some(mode) = broker_mode {
        payload["brokerMode"] = Value::String(mode);
    }
    if let Some(r) = ready {
        payload["ready"] = Value::Bool(r);
    }
    (StatusCode::OK, Json(payload)).into_response()
}

async fn handle_revoke(
    State(state): State<MockControlState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if !check_admin_auth(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response();
    }
    state.revoke_bodies.lock().unwrap().push(body);
    (StatusCode::OK, Json(json!({ "revokedCount": 2 }))).into_response()
}

async fn spawn_control_server() -> (SocketAddr, MockControlState, tokio::task::JoinHandle<()>) {
    let state = MockControlState::default();
    let app = Router::new()
        .route("/tokens/issue", post(handle_issue))
        .route("/tokens/revoke", post(handle_revoke))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, state, handle)
}

fn write_hub_files(home: &Path, admin_base_url: &str, mcp_url: &str) {
    write_hub_files_with_readiness(home, admin_base_url, mcp_url, Some("live"), Some(true));
}

fn write_hub_files_with_broker_mode(
    home: &Path,
    admin_base_url: &str,
    mcp_url: &str,
    broker_mode: Option<&str>,
) {
    write_hub_files_with_readiness(home, admin_base_url, mcp_url, broker_mode, Some(true));
}

fn write_hub_files_with_readiness(
    home: &Path,
    admin_base_url: &str,
    mcp_url: &str,
    broker_mode: Option<&str>,
    ready: Option<bool>,
) {
    let admin_token_path = home.join("mcp-hub").join("admin.token");
    write_private_file_atomic(&admin_token_path, &format!("{ADMIN_TOKEN}\n")).unwrap();
    let mut discovery = json!({
        "pid": std::process::id(),
        "node": "local",
        "bindAddr": "127.0.0.1:4102",
        "mcpUrl": mcp_url,
        "adminBaseUrl": admin_base_url,
        "adminTokenPath": admin_token_path,
    });
    if let Some(mode) = broker_mode {
        discovery["brokerMode"] = Value::String(mode.to_string());
    }
    if let Some(r) = ready {
        discovery["ready"] = Value::Bool(r);
    }
    write_private_file_atomic(
        &mcp_hub_discovery_path(home),
        &serde_json::to_string_pretty(&discovery).unwrap(),
    )
    .unwrap();
}

fn sample_issue_params() -> HubTokenIssueParams {
    HubTokenIssueParams {
        agent_id: "a_1".into(),
        session_id: "s_1".into(),
        incarnation_id: "inc_1".into(),
        name: "alpha".into(),
        project: "lens".into(),
        role: Some("worker".into()),
        harness: Some("codex".into()),
        client_key: Some("ck_secret_1".into()),
    }
}

#[tokio::test]
async fn issue_launch_token_returns_config_and_redacts_debug() {
    let home = tempfile::tempdir().unwrap();
    let (addr, state, handle) = spawn_control_server().await;
    write_hub_files(
        home.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
    );

    let params = sample_issue_params();
    let params_debug = format!("{params:?}");
    assert!(params_debug.contains("[REDACTED]"));
    assert!(
        !params_debug.contains("ck_secret_1"),
        "Debug output must redact client_key: {params_debug}"
    );

    let cfg = issue_launch_token_with_required(home.path(), &params, false)
        .await
        .unwrap()
        .expect("expected launch config when control server succeeds");

    assert_eq!(cfg.hub_url, "http://127.0.0.1:4102/mcp");
    assert_eq!(cfg.token, ISSUED_TOKEN);
    assert_eq!(cfg.suppressed_servers, vec!["nexus-bus", "github", "nexus"]);
    assert_eq!(
        cfg.suppressed_servers_for_launch(),
        vec!["github", "nexus"]
    );

    let debug_str = format!("{cfg:?}");
    assert!(debug_str.contains("[REDACTED]"));
    assert!(
        !debug_str.contains(ISSUED_TOKEN),
        "Debug output must redact bearer token: {debug_str}"
    );

    let recorded = state.issue_bodies.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["agentId"], "a_1");
    assert_eq!(recorded[0]["sessionId"], "s_1");
    assert_eq!(recorded[0]["incarnationId"], "inc_1");
    assert_eq!(recorded[0]["name"], "alpha");
    assert_eq!(recorded[0]["project"], "lens");
    assert_eq!(recorded[0]["role"], "worker");
    assert_eq!(recorded[0]["harness"], "codex");
    assert_eq!(recorded[0]["clientKey"], "ck_secret_1");

    handle.abort();
}

#[tokio::test]
async fn revoke_tokens_best_effort_posts_camelcase_and_returns_count() {
    let home = tempfile::tempdir().unwrap();
    let (addr, state, handle) = spawn_control_server().await;
    write_hub_files(
        home.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
    );

    let count = revoke_tokens_best_effort(
        home.path(),
        &HubTokenRevokeParams {
            session_id: Some("s_1".into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(count, 2);

    let recorded = state.revoke_bodies.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0], json!({ "sessionId": "s_1" }));

    handle.abort();
}

#[tokio::test]
async fn absent_hub_json_honors_required_flag() {
    let home = tempfile::tempdir().unwrap();
    let params = sample_issue_params();

    let optional = issue_launch_token_with_required(home.path(), &params, false)
        .await
        .unwrap();
    assert!(optional.is_none());

    let err = issue_launch_token_with_required(home.path(), &params, true)
        .await
        .unwrap_err();
    assert!(matches!(err, NexusError::Internal(_)));

    let revoked = revoke_tokens_best_effort(
        home.path(),
        &HubTokenRevokeParams {
            session_id: Some("s_1".into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(revoked, 0);
}

#[tokio::test]
async fn unreachable_hub_port_honors_required_flag() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = listener.local_addr().unwrap();
    drop(listener);

    write_hub_files(
        home.path(),
        &format!("http://{dead_addr}"),
        "http://127.0.0.1:4102/mcp",
    );
    let params = sample_issue_params();

    let optional = issue_launch_token_with_required(home.path(), &params, false)
        .await
        .unwrap();
    assert!(optional.is_none());

    let err = issue_launch_token_with_required(home.path(), &params, true)
        .await
        .unwrap_err();
    assert!(matches!(err, NexusError::Internal(_)));

    let revoked = revoke_tokens_best_effort(
        home.path(),
        &HubTokenRevokeParams {
            session_id: Some("s_1".into()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(revoked, 0);
}

#[tokio::test]
async fn non_loopback_discovery_urls_fail_closed_even_when_not_required() {
    let params = sample_issue_params();

    let home1 = tempfile::tempdir().unwrap();
    write_hub_files(
        home1.path(),
        "http://10.0.0.5:4103",
        "http://127.0.0.1:4102/mcp",
    );
    let err1 = issue_launch_token_with_required(home1.path(), &params, false)
        .await
        .unwrap_err();
    assert!(matches!(err1, NexusError::Invalid(_)));

    let home2 = tempfile::tempdir().unwrap();
    write_hub_files(
        home2.path(),
        "http://127.0.0.1:4103",
        "https://evil.example.com/mcp",
    );
    let err2 = issue_launch_token_with_required(home2.path(), &params, false)
        .await
        .unwrap_err();
    assert!(matches!(err2, NexusError::Invalid(_)));

    // Also fail closed if the control server tries to return a non-loopback hubUrl.
    let home3 = tempfile::tempdir().unwrap();
    let (addr, state, handle) = spawn_control_server().await;
    *state.hub_url_override.lock().unwrap() = Some("http://192.168.1.1:4102/mcp".into());
    write_hub_files(
        home3.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
    );
    let err3 = issue_launch_token_with_required(home3.path(), &params, false)
        .await
        .unwrap_err();
    assert!(matches!(err3, NexusError::Invalid(_)));

    handle.abort();
}

#[tokio::test]
async fn stub_and_missing_broker_mode_refuse_default_cutover_and_fail_closed_when_required() {
    let params = sample_issue_params();
    let (addr, state, handle) = spawn_control_server().await;
    *state.issue_broker_mode_override.lock().unwrap() = Some(Some("stub".into()));

    // 1. Stub brokerMode refuses default cutover (returns Ok(None) -> legacy fallback) without
    //    even calling /tokens/issue.
    let home_stub = tempfile::tempdir().unwrap();
    write_hub_files_with_broker_mode(
        home_stub.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
        Some("stub"),
    );
    let optional_stub = issue_launch_token_with_policy(home_stub.path(), &params, false, false)
        .await
        .unwrap();
    assert!(optional_stub.is_none());
    assert!(state.issue_bodies.lock().unwrap().is_empty());

    // 2. REQUIRED mode fails honestly (never silently downgrades).
    let req_stub_err = issue_launch_token_with_policy(home_stub.path(), &params, true, false)
        .await
        .unwrap_err();
    assert!(matches!(req_stub_err, NexusError::Internal(_)));

    // 3. Explicit disposable override (allow_stub = true) permits consistent "stub" cutover.
    let allowed_stub = issue_launch_token_with_policy(home_stub.path(), &params, false, true)
        .await
        .unwrap()
        .expect("allow_stub=true should allow consistent stub hub");
    assert_eq!(allowed_stub.token, ISSUED_TOKEN);

    // 4. Missing brokerMode (old/pre-R4 hub.json) refuses default cutover even with allow_stub=true,
    //    and fails closed when required=true.
    let home_missing = tempfile::tempdir().unwrap();
    write_hub_files_with_broker_mode(
        home_missing.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
        None,
    );
    assert!(
        issue_launch_token_with_policy(home_missing.path(), &params, false, false)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        issue_launch_token_with_policy(home_missing.path(), &params, false, true)
            .await
            .unwrap()
            .is_none()
    );
    let req_missing_err = issue_launch_token_with_policy(home_missing.path(), &params, true, false)
        .await
        .unwrap_err();
    assert!(matches!(req_missing_err, NexusError::Internal(_)));

    handle.abort();
}

#[tokio::test]
async fn discovery_and_issue_broker_mode_mismatch_or_unknown_fails_closed() {
    let params = sample_issue_params();
    let (addr, state, handle) = spawn_control_server().await;

    // 1. Unknown brokerMode in hub.json fails closed with Invalid.
    let home_unknown = tempfile::tempdir().unwrap();
    write_hub_files_with_broker_mode(
        home_unknown.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
        Some("experimental"),
    );
    let err_unknown = issue_launch_token_with_policy(home_unknown.path(), &params, false, false)
        .await
        .unwrap_err();
    assert!(matches!(err_unknown, NexusError::Invalid(_)));

    // 2. hub.json says "live", but /tokens/issue responds "stub" -> fail closed and revoke issued token.
    let home_mismatch = tempfile::tempdir().unwrap();
    write_hub_files_with_broker_mode(
        home_mismatch.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
        Some("live"),
    );
    *state.issue_broker_mode_override.lock().unwrap() = Some(Some("stub".into()));
    let err_mismatch = issue_launch_token_with_policy(home_mismatch.path(), &params, false, false)
        .await
        .unwrap_err();
    assert!(matches!(err_mismatch, NexusError::Invalid(_)));
    assert_eq!(state.revoke_bodies.lock().unwrap().len(), 1);
    assert_eq!(state.revoke_bodies.lock().unwrap()[0]["token"], ISSUED_TOKEN);

    // 3. hub.json says "live", but /tokens/issue omits brokerMode -> fail closed and revoke.
    *state.issue_broker_mode_override.lock().unwrap() = Some(None);
    let err_omitted = issue_launch_token_with_policy(home_mismatch.path(), &params, false, false)
        .await
        .unwrap_err();
    assert!(matches!(err_omitted, NexusError::Invalid(_)));
    assert_eq!(state.revoke_bodies.lock().unwrap().len(), 2);

    // 4. hub.json says ready=false -> refuses cutover (Ok(None) optional, Internal when required).
    let home_unready = tempfile::tempdir().unwrap();
    write_hub_files_with_readiness(
        home_unready.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
        Some("live"),
        Some(false),
    );
    assert!(
        issue_launch_token_with_policy(home_unready.path(), &params, false, false)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        issue_launch_token_with_policy(home_unready.path(), &params, true, false)
            .await
            .unwrap_err(),
        NexusError::Internal(_)
    ));

    // 5. hub.json says live+ready=true, but /tokens/issue returns ready=false -> fail closed + revoke.
    *state.issue_broker_mode_override.lock().unwrap() = Some(Some("live".into()));
    *state.issue_ready_override.lock().unwrap() = Some(Some(false));
    let err_issue_unready =
        issue_launch_token_with_policy(home_mismatch.path(), &params, false, false)
            .await
            .unwrap_err();
    assert!(matches!(err_issue_unready, NexusError::Invalid(_)));
    assert_eq!(state.revoke_bodies.lock().unwrap().len(), 3);

    // 6. /tokens/issue returns an unknown brokerMode -> MUST revoke the minted token before
    //    returning NexusError::Invalid (no leaked token via early `?`).
    *state.issue_broker_mode_override.lock().unwrap() = Some(Some("mystery-mode".into()));
    *state.issue_ready_override.lock().unwrap() = Some(Some(true));
    let err_unknown_mode =
        issue_launch_token_with_policy(home_mismatch.path(), &params, false, false)
            .await
            .unwrap_err();
    assert!(matches!(err_unknown_mode, NexusError::Invalid(_)));
    assert_eq!(state.revoke_bodies.lock().unwrap().len(), 4);

    // 7. Owned RAII IssuedHubTokenGuard: dropping without disarm (simulating future abort or
    //    early return) revokes the token automatically; disarm() suppresses revocation.
    *state.issue_broker_mode_override.lock().unwrap() = Some(Some("live".into()));
    *state.issue_ready_override.lock().unwrap() = Some(Some(true));
    let cfg = issue_launch_token_with_policy(home_mismatch.path(), &params, false, false)
        .await
        .unwrap()
        .expect("live ready hub issues config");
    {
        let mut disarmed =
            nexus::daemon::mcp_hub_client::IssuedHubTokenGuard::arm(home_mismatch.path(), Some(&cfg));
        assert!(disarmed.is_armed());
        disarmed.disarm();
        assert!(!disarmed.is_armed());
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        state.revoke_bodies.lock().unwrap().len(),
        4,
        "disarmed guard must not revoke on drop"
    );

    {
        let armed =
            nexus::daemon::mcp_hub_client::IssuedHubTokenGuard::arm(home_mismatch.path(), Some(&cfg));
        let rendered = format!("{armed:?}");
        assert!(!rendered.contains(&cfg.token), "guard Debug must redact token");
        // Dropped while armed -> spawns best-effort revoke!
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if state.revoke_bodies.lock().unwrap().len() >= 5 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("dropped armed IssuedHubTokenGuard must revoke minted token");
    assert_eq!(
        state.revoke_bodies.lock().unwrap().last().unwrap()["token"],
        json!(cfg.token)
    );

    handle.abort();
}

#[tokio::test]
async fn optional_fallback_distinguishes_auth_config_protocol_rejections_from_connectivity() {
    let params = sample_issue_params();
    let (addr, state, handle) = spawn_control_server().await;

    // 1. Malformed hub.json fails closed with Invalid even in optional mode.
    let home_bad_json = tempfile::tempdir().unwrap();
    write_private_file_atomic(&mcp_hub_discovery_path(home_bad_json.path()), "{not json")
        .unwrap();
    let err_bad_json = issue_launch_token_with_policy(home_bad_json.path(), &params, false, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err_bad_json, NexusError::Invalid(_)),
        "malformed hub.json must fail closed in optional mode, got {err_bad_json:?}"
    );

    // 2. Wrong admin token -> HTTP 401 fails closed with Invalid in optional mode.
    let home_bad_auth = tempfile::tempdir().unwrap();
    write_hub_files(
        home_bad_auth.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
    );
    write_private_file_atomic(
        &home_bad_auth.path().join("mcp-hub").join("admin.token"),
        "nxadm_wrong_secret\n",
    )
    .unwrap();
    let err_401 = issue_launch_token_with_policy(home_bad_auth.path(), &params, false, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err_401, NexusError::Invalid(_)),
        "HTTP 401 must fail closed in optional mode, got {err_401:?}"
    );

    // 3. Valid discovery/token, but hub responds 403 / 400 / 422 / 500 -> fail closed in optional mode.
    let home_ok = tempfile::tempdir().unwrap();
    write_hub_files(
        home_ok.path(),
        &format!("http://{addr}"),
        "http://127.0.0.1:4102/mcp",
    );
    for status in [
        StatusCode::FORBIDDEN,
        StatusCode::BAD_REQUEST,
        StatusCode::UNPROCESSABLE_ENTITY,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        *state.issue_status_override.lock().unwrap() = Some(status);
        let err = issue_launch_token_with_policy(home_ok.path(), &params, false, false)
            .await
            .unwrap_err();
        assert!(
            matches!(err, NexusError::Invalid(_)),
            "HTTP {status} must fail closed in optional mode, got {err:?}"
        );
    }
    *state.issue_status_override.lock().unwrap() = None;

    // 4. HTTP 200 with malformed JSON payload fails closed with Invalid in optional mode.
    *state.issue_raw_body_override.lock().unwrap() = Some("{not valid issue payload".into());
    let err_malformed = issue_launch_token_with_policy(home_ok.path(), &params, false, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err_malformed, NexusError::Invalid(_)),
        "malformed /tokens/issue JSON must fail closed in optional mode, got {err_malformed:?}"
    );
    *state.issue_raw_body_override.lock().unwrap() = None;

    // 5. Transient 503 Service Unavailable falls back in optional mode and fails closed when required.
    *state.issue_status_override.lock().unwrap() = Some(StatusCode::SERVICE_UNAVAILABLE);
    let optional_503 = issue_launch_token_with_policy(home_ok.path(), &params, false, false)
        .await
        .unwrap();
    assert!(
        optional_503.is_none(),
        "HTTP 503 should preserve connectivity fallback in optional mode"
    );
    let required_503 = issue_launch_token_with_policy(home_ok.path(), &params, true, false)
        .await
        .unwrap_err();
    assert!(matches!(required_503, NexusError::Internal(_)));

    handle.abort();
}

#[test]
fn revoke_params_debug_redacts_token() {
    let params = HubTokenRevokeParams {
        token: Some(ISSUED_TOKEN.into()),
        session_id: Some("s_1".into()),
        ..Default::default()
    };
    let rendered = format!("{params:?}");
    assert!(rendered.contains("[REDACTED]"));
    assert!(!rendered.contains(ISSUED_TOKEN));
}
