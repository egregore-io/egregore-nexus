use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use nexus::cli::read_client::ReadClient;
use nexus_contracts::{
    codes, AgentId, HarnessId, HistoryRequest, Locality, RegisterRequest, SearchMode,
    SearchRequest, Tier,
};
use serde_json::json;

#[derive(Clone, Default)]
struct RecordedReadAuth {
    calls: Arc<
        Mutex<
            Vec<(
                String,
                Option<String>,
                Option<String>,
                Option<String>,
                Option<String>,
            )>,
        >,
    >,
}

fn record_auth(
    recorded: &RecordedReadAuth,
    path: &str,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
) {
    let hdr = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(ToString::to_string)
    };
    recorded.calls.lock().unwrap().push((
        path.to_string(),
        hdr("x-nexus-local-ipc-token"),
        hdr("x-nexus-client-key"),
        hdr("x-nexus-operator-token"),
        query.get("me").cloned(),
    ));
}

fn has_valid_read_auth(headers: &HeaderMap) -> bool {
    let has_ipc = headers
        .get("x-nexus-local-ipc-token")
        .and_then(|v| v.to_str().ok())
        == Some("gw-bus-test-token");
    let has_op = headers.get("x-nexus-operator-token").is_some();
    !(has_ipc && has_op) && (has_ipc || has_op)
}

async fn search(
    State(recorded): State<RecordedReadAuth>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    record_auth(&recorded, "/api/v1/search", &headers, &query);
    if !has_valid_read_auth(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "not logged in" } })),
        )
            .into_response();
    }
    Json(json!([{
        "messageId": "m_search",
        "from": "alpha",
        "when": 41,
        "snippet": "gateway-owned result",
        "score": 1.0
    }]))
    .into_response()
}

async fn history(
    State(recorded): State<RecordedReadAuth>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    record_auth(&recorded, "/api/v1/history", &headers, &query);
    if !has_valid_read_auth(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "not logged in" } })),
        )
            .into_response();
    }
    Json(json!([{
        "messageId": "m_history",
        "from": "alpha",
        "when": 42,
        "body": "gateway-owned history"
    }]))
    .into_response()
}

async fn message(
    State(recorded): State<RecordedReadAuth>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    record_auth(&recorded, "/api/v1/messages", &headers, &query);
    if !has_valid_read_auth(&headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "code": "unauthorized", "message": "not logged in" } })),
        )
            .into_response();
    }
    Json(json!({
        "id": id,
        "project": "default",
        "from": "alpha",
        "scope": "dm",
        "body": "gateway-owned message",
        "provenance": { "from": "alpha", "kind": "agent" },
        "createdAt": 43
    }))
    .into_response()
}

async fn serve_gateway(home: &Path) -> (RecordedReadAuth, tokio::task::JoinHandle<()>) {
    let recorded = RecordedReadAuth::default();
    let app = Router::new()
        .route("/api/v1/search", get(search))
        .route("/api/v1/history", get(history))
        .route("/api/v1/messages/:id", get(message))
        .with_state(recorded.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    std::fs::write(
        home.join("gateway.json"),
        serde_json::to_vec(&json!({
            "pid": std::process::id(),
            "url": format!("http://{address}"),
            "localBusToken": "gw-bus-test-token"
        }))
        .unwrap(),
    )
    .unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (recorded, handle)
}

#[tokio::test]
async fn memory_reads_use_the_discovered_gateway_instead_of_daemon_query() {
    let home = tempfile::tempdir().unwrap();
    let (recorded, server) = serve_gateway(home.path()).await;
    let client = ReadClient::from_daemon_for_tests(home.path().to_path_buf());

    let search = client
        .search(SearchRequest {
            query: "gateway".into(),
            mode: SearchMode::Fts,
            limit: Some(10),
            thread: None,
            with: None,
            since: None,
        })
        .await
        .unwrap();
    assert_eq!(search.hits.len(), 1);
    assert_eq!(search.hits[0].message_id.0, "m_search");

    let history = client
        .history(HistoryRequest {
            thread: Some("design".into()),
            with: None,
            topic: None,
            limit: Some(10),
            before: None,
        })
        .await
        .unwrap();
    assert_eq!(history.entries.len(), 1);
    assert_eq!(history.entries[0].body, "gateway-owned history");

    let message = client.message("m_full").await.unwrap();
    assert_eq!(message.id.0, "m_full");
    assert_eq!(message.body, "gateway-owned message");

    // Agent caller attaches local-ipc token + client key on search/history/message without me=.
    let agent_client = ReadClient::from_daemon_with_identity_for_tests(
        home.path().to_path_buf(),
        RegisterRequest {
            agent_id: Some(AgentId("a_alpha".into())),
            name: Some("alpha".into()),
            harness: HarnessId::new("claude").unwrap(),
            harness_session_id: "s_alpha".into(),
            project: "default".into(),
            client_key: "ck_alpha".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: None,
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        },
    );
    let _ = agent_client
        .search(SearchRequest {
            query: "gateway".into(),
            mode: SearchMode::Fts,
            limit: Some(10),
            thread: None,
            with: None,
            since: None,
        })
        .await
        .unwrap();
    let _ = agent_client
        .history(HistoryRequest {
            thread: Some("design".into()),
            with: None,
            topic: None,
            limit: Some(10),
            before: None,
        })
        .await
        .unwrap();
    let _ = agent_client.message("m_full").await.unwrap();

    let calls = recorded.calls.lock().unwrap();
    assert_eq!(calls.len(), 6);
    for (_, ipc, key, op, me) in &calls[..3] {
        assert!(
            ipc.is_some() ^ op.is_some(),
            "operator read must send one auth header"
        );
        assert!(key.is_none());
        assert!(me.is_none(), "authenticated read must omit me");
    }
    for (_, ipc, key, op, me) in &calls[3..] {
        assert_eq!(ipc.as_deref(), Some("gw-bus-test-token"));
        assert_eq!(key.as_deref(), Some("ck_alpha"));
        assert!(op.is_none());
        assert!(me.is_none(), "agent read must omit me");
    }
    server.abort();
}

#[tokio::test]
async fn memory_reads_report_gateway_unavailable_without_falling_back_to_daemon() {
    let home = tempfile::tempdir().unwrap();
    let client = ReadClient::from_daemon_for_tests(home.path().to_path_buf());
    let error = client
        .history(HistoryRequest {
            thread: Some("design".into()),
            with: None,
            topic: None,
            limit: Some(10),
            before: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, codes::INTERNAL_ERROR);
    assert!(error.message.contains("Gateway unavailable"), "{error}");
}
