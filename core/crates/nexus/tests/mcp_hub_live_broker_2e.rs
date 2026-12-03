//! Integration tests for Slice 2E [`LiveBrokerClient`]:
//! - Rejects missing/blank `client_key` and non-`Local` caller origin fail-closed (`PermissionDenied`)
//! - Executes real `dm`, `post`, `members`, `threads`, `inbox`, `history`, `read`, `search`, and
//!   `rename` calls over a real Nexus daemon IPC socket with authenticated `client_key` attribution
//!   and post-`rename` canonical name reflection.

#[cfg(unix)]
use std::collections::HashMap;
#[cfg(unix)]
use std::path::Path;
use std::sync::Arc;

#[cfg(unix)]
use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use nexus::cli::commands::mcp_hub_broker::LiveBrokerClient;
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::{now, Config};
use nexus_contracts::{HarnessId, Kind, Locality, RegisterRequest, ThreadId, Tier};
#[cfg(unix)]
use nexus_contracts::MessageId;
use nexus_mcp_hub::broker::{
    BrokerClient, BrokerMode, BusDmRequest, BusHistoryRequest, BusInboxRequest, BusPostRequest,
    BusPublishRequest, BusReplyRequest, BusSearchRequest,
};
use nexus_mcp_hub::types::{CallerOrigin, HubError, VerifiedCaller};
use nexus_store::repos::{DaemonState, Threads, Topics};
#[cfg(unix)]
use nexus_store::repos::Messages;
use nexus_store::Store;
#[cfg(unix)]
use serde_json::{json, Value};
#[cfg(unix)]
use tokio::sync::Mutex;

fn sample_verified_caller(
    agent_id: &str,
    session_id: &str,
    name: &str,
    origin: CallerOrigin,
    client_key: Option<&str>,
) -> VerifiedCaller {
    VerifiedCaller {
        agent_id: agent_id.to_string(),
        session_id: session_id.to_string(),
        incarnation_id: format!("inc_{session_id}"),
        name: name.to_string(),
        project: "default".to_string(),
        role: "agent".to_string(),
        origin,
        node: "local".to_string(),
        client_key: client_key.map(str::to_string),
    }
}

#[tokio::test]
async fn live_broker_rejects_missing_client_key_and_remote_origin_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let broker = LiveBrokerClient::new(dir.path().to_path_buf());
    assert_eq!(broker.broker_mode(), BrokerMode::Live);

    let remote_caller =
        sample_verified_caller("a_1", "s_1", "alpha", CallerOrigin::Remote, Some("ck_1"));
    let err = broker
        .members(&remote_caller)
        .await
        .expect_err("remote caller must be rejected fail-closed");
    assert!(
        matches!(err, HubError::PermissionDenied(_)),
        "expected PermissionDenied for remote caller, got: {err:?}"
    );

    let missing_key = sample_verified_caller("a_1", "s_1", "alpha", CallerOrigin::Local, None);
    let err = broker
        .dm(
            &missing_key,
            BusDmRequest {
                to: "beta".into(),
                message: "hello".into(),
                summary: None,
                idempotency_key: None,
            },
        )
        .await
        .expect_err("missing client_key must be rejected fail-closed");
    assert!(
        matches!(err, HubError::PermissionDenied(_)),
        "expected PermissionDenied for missing client_key, got: {err:?}"
    );

    let blank_key =
        sample_verified_caller("a_1", "s_1", "alpha", CallerOrigin::Local, Some("   "));
    let err = broker
        .threads(&blank_key)
        .await
        .expect_err("blank client_key must be rejected fail-closed");
    assert!(
        matches!(err, HubError::PermissionDenied(_)),
        "expected PermissionDenied for blank client_key, got: {err:?}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn live_broker_round_trips_commands_and_queries_over_real_daemon_ipc() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    DaemonState::new(&state.store)
        .set_boot_epoch("boot-live-2e", now())
        .await
        .unwrap();

    let alpha_reg = state
        .identity
        .register(RegisterRequest {
            name: Some("alpha".into()),
            agent_id: None,
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "hs_alpha".into(),
            project: "default".into(),
            client_key: "ck_alpha".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: Some("worker".into()),
            cwd: None,
        })
        .await
        .unwrap();

    let beta_reg = state
        .identity
        .register(RegisterRequest {
            name: Some("beta".into()),
            agent_id: None,
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "hs_beta".into(),
            project: "default".into(),
            client_key: "ck_beta".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: Some("reviewer".into()),
            cwd: None,
        })
        .await
        .unwrap();

    let thread_id = ThreadId("thread-live-2e".into());
    Threads::new(&state.store)
        .create(&thread_id, "live-thread", "default", "alpha")
        .await
        .unwrap();
    Threads::new(&state.store)
        .add_member(&thread_id, "alpha")
        .await
        .unwrap();
    Threads::new(&state.store)
        .add_member(&thread_id, "beta")
        .await
        .unwrap();

    let worker = command_worker::spawn(state.clone());
    let home = tempfile::tempdir().unwrap();
    let handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-live-2e".into(), home.path()).unwrap();

    let broker = LiveBrokerClient::new(home.path().to_path_buf());
    let alpha = sample_verified_caller(
        alpha_reg
            .agent_id
            .as_ref()
            .map(|id| id.0.as_str())
            .unwrap_or("a_alpha"),
        &alpha_reg.session_id.0,
        "alpha",
        CallerOrigin::Local,
        Some("ck_alpha"),
    );
    let beta = sample_verified_caller(
        beta_reg
            .agent_id
            .as_ref()
            .map(|id| id.0.as_str())
            .unwrap_or("a_beta"),
        &beta_reg.session_id.0,
        "beta",
        CallerOrigin::Local,
        Some("ck_beta"),
    );

    // 1. members() returns both registered agents.
    let members = broker.members(&alpha).await.unwrap();
    let member_list = members["members"].as_array().unwrap();
    assert!(member_list.iter().any(|m| m["name"] == "alpha"));
    assert!(member_list.iter().any(|m| m["name"] == "beta"));

    // 2. dm() from alpha -> beta, attributed via alpha's client_key.
    let dm_ack = broker
        .dm(
            &alpha,
            BusDmRequest {
                to: "beta".into(),
                message: "hello beta over live ipc".into(),
                summary: Some("greeting".into()),
                idempotency_key: Some("idem-dm-1".into()),
            },
        )
        .await
        .unwrap();
    let dm_msg_id = dm_ack["messageId"].as_str().unwrap().to_string();
    assert!(!dm_msg_id.is_empty());

    // 3. post() from alpha -> live-thread, then threads() lists live-thread.
    let post_ack = broker
        .post(
            &alpha,
            BusPostRequest {
                thread: "live-thread".into(),
                message: "thread update from alpha".into(),
                summary: None,
                mention: vec!["beta".into()],
                idempotency_key: Some("idem-post-1".into()),
            },
        )
        .await
        .unwrap();
    let post_msg_id = post_ack["messageId"].as_str().unwrap().to_string();

    let threads = broker.threads(&beta).await.unwrap();
    assert!(threads["threads"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["name"] == "live-thread"));

    // 4. inbox() on beta drains both messages (1 DM + 1 thread) attributed to alpha.
    let drained = broker
        .inbox(
            &beta,
            BusInboxRequest {
                timeout_ms: Some(100),
                max: Some(10),
            },
        )
        .await
        .unwrap();
    let dms = drained["dms"].as_array().unwrap();
    let thread_msgs = drained["threads"].as_array().unwrap();
    assert_eq!(dms.len(), 1);
    assert_eq!(dms[0]["from"], "alpha");
    assert_eq!(dms[0]["body"], "hello beta over live ipc");
    assert_eq!(thread_msgs.len(), 1);
    assert_eq!(thread_msgs[0]["from"], "alpha");
    assert_eq!(thread_msgs[0]["body"], "thread update from alpha");

    // 5. history(), read(), and search() fall back cleanly to daemon_query without gateway.json.
    let history = broker
        .history(
            &beta,
            BusHistoryRequest {
                thread: None,
                with: Some("alpha".into()),
                topic: None,
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert!(history["entries"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["body"] == "hello beta over live ipc"));

    let read_msg = broker.read(&beta, &post_msg_id).await.unwrap();
    assert_eq!(read_msg["body"], "thread update from alpha");

    let search_res = broker
        .search(
            &beta,
            BusSearchRequest {
                query: "live ipc".into(),
                mode: Some("fts".into()),
                limit: Some(10),
                thread: None,
                with: None,
            },
        )
        .await
        .unwrap();
    assert!(search_res["hits"]
        .as_array()
        .unwrap()
        .iter()
        .any(|h| h["messageId"] == dm_msg_id));

    // 6. rename() updates canonical identity; subsequent dm() and history() reflect the new name
    // even when VerifiedCaller.name still holds the pre-rename token label.
    let renamed = broker.rename(&alpha, "alpha-renamed").await.unwrap();
    assert_eq!(renamed["name"], "alpha-renamed");
    assert_eq!(renamed["previous"], "alpha");

    let post_rename_dm_ack = broker
        .dm(
            &alpha,
            BusDmRequest {
                to: "beta".into(),
                message: "after rename".into(),
                summary: None,
                idempotency_key: Some("idem-dm-2".into()),
            },
        )
        .await
        .unwrap();
    let post_rename_dm_id = post_rename_dm_ack["messageId"].as_str().unwrap().to_string();

    let post_rename_inbox = broker
        .inbox(
            &beta,
            BusInboxRequest {
                timeout_ms: Some(100),
                max: Some(10),
            },
        )
        .await
        .unwrap();
    let dms = post_rename_inbox["dms"].as_array().unwrap();
    // `inbox()` (`inbox.consume`) returns pending rows without acking them, so beta's
    // un-acked pre-rename DM remains present alongside the new post-rename DM.
    assert_eq!(dms.len(), 2, "unexpected post-rename DMs: {dms:?}");
    let pre_rename_dm = dms
        .iter()
        .find(|d| d["id"] == dm_msg_id)
        .expect("pre-rename DM still pending in un-acked inbox");
    assert_eq!(pre_rename_dm["from"], "alpha");
    assert_eq!(pre_rename_dm["body"], "hello beta over live ipc");
    let post_rename_dm = dms
        .iter()
        .find(|d| d["id"] == post_rename_dm_id)
        .expect("post-rename DM present in inbox");
    assert_eq!(post_rename_dm["from"], "alpha-renamed");
    assert_eq!(post_rename_dm["body"], "after rename");

    let alpha_history = broker
        .history(
            &alpha,
            BusHistoryRequest {
                thread: None,
                with: Some("beta".into()),
                topic: None,
                limit: Some(10),
            },
        )
        .await
        .unwrap();
    assert!(alpha_history["entries"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["body"] == "after rename"));

    drop(handle);
    worker.abort();
}

#[cfg(unix)]
#[derive(Clone, Default)]
struct MockGatewayState {
    posts: Arc<Mutex<Vec<RecordedGatewayPost>>>,
    read_queries: Arc<Mutex<Vec<(String, HashMap<String, String>, ReadAuth)>>>,
}

/// Credentials a Gateway read arrived with: (local IPC token, client key, Authorization).
#[cfg(unix)]
type ReadAuth = (Option<String>, Option<String>, Option<String>);

#[cfg(unix)]
fn read_auth(headers: &HeaderMap) -> ReadAuth {
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
    (header("x-nexus-local-ipc-token"), header("x-nexus-client-key"), header("authorization"))
}

#[cfg(unix)]
#[derive(Debug, Clone)]
struct RecordedGatewayPost {
    ipc_token: Option<String>,
    client_key: Option<String>,
    authorization: Option<String>,
    idempotency_key: Option<String>,
    body: Value,
}

#[cfg(unix)]
async fn mock_post_message(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    state.posts.lock().await.push(RecordedGatewayPost {
        ipc_token: header("x-nexus-local-ipc-token"),
        client_key: header("x-nexus-client-key"),
        authorization: header("authorization"),
        idempotency_key: header("idempotency-key"),
        body,
    });
    (StatusCode::CREATED, Json(json!({ "messageId": "m_gw_2e_1" })))
}

#[cfg(unix)]
async fn mock_get_history(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    state
        .read_queries
        .lock()
        .await
        .push(("history".to_string(), query, read_auth(&headers)));
    Json(json!([{
        "from": "alpha-renamed",
        "when": 1700000001,
        "summary": "gw-summary",
        "body": "gw history body"
    }]))
}

#[cfg(unix)]
async fn mock_get_message(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    state
        .read_queries
        .lock()
        .await
        .push((format!("read:{id}"), query, read_auth(&headers)));
    Json(json!({
        "id": id,
        "project": "default",
        "from": "alpha-renamed",
        "scope": "dm",
        "body": "gw full body",
        "provenance": { "from": "alpha-renamed", "kind": "agent" },
        "createdAt": 1700000002
    }))
}

#[cfg(unix)]
async fn mock_get_search(
    State(state): State<MockGatewayState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> impl IntoResponse {
    state
        .read_queries
        .lock()
        .await
        .push(("search".to_string(), query, read_auth(&headers)));
    Json(json!([{
        "messageId": "m_gw_search_1",
        "from": "alpha-renamed",
        "when": 1700000003,
        "snippet": "gw search snippet",
        "score": 0.95
    }]))
}

#[cfg(unix)]
async fn spawn_mock_gateway(
    home: &Path,
    local_bus_token: &str,
) -> (MockGatewayState, tokio::task::JoinHandle<()>) {
    let gw_state = MockGatewayState::default();
    let app = Router::new()
        .route("/api/v1/messages", post(mock_post_message))
        .route("/api/v1/history", get(mock_get_history))
        .route("/api/v1/messages/:id", get(mock_get_message))
        .route("/api/v1/search", get(mock_get_search))
        .with_state(gw_state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let gateway_path = home.join("gateway.json");
    std::fs::write(
        &gateway_path,
        serde_json::to_vec(&json!({
            "pid": std::process::id(),
            "url": format!("http://{address}"),
            "localBusToken": local_bus_token
        }))
        .unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&gateway_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (gw_state, handle)
}

#[cfg(unix)]
#[tokio::test]
async fn live_broker_routes_owner_link_writes_and_reads_via_gateway() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    DaemonState::new(&state.store)
        .set_boot_epoch("boot-gw-2e", now())
        .await
        .unwrap();

    let alpha_reg = state
        .identity
        .register(RegisterRequest {
            name: Some("alpha".into()),
            agent_id: None,
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "hs_alpha_gw".into(),
            project: "default".into(),
            client_key: "ck_alpha".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: Some("worker".into()),
            cwd: None,
        })
        .await
        .unwrap();

    let beta_reg = state
        .identity
        .register(RegisterRequest {
            name: Some("beta".into()),
            agent_id: None,
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "hs_beta_gw".into(),
            project: "default".into(),
            client_key: "ck_beta".into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: Some("reviewer".into()),
            cwd: None,
        })
        .await
        .unwrap();

    let thread_id = ThreadId("thread-shared-ops".into());
    Threads::new(&state.store)
        .create(&thread_id, "shared-ops", "default", "alpha")
        .await
        .unwrap();
    Threads::new(&state.store)
        .add_member(&thread_id, "alpha")
        .await
        .unwrap();
    Threads::new(&state.store)
        .add_member(&thread_id, "beta")
        .await
        .unwrap();
    Topics::new(&state.store)
        .ensure("updates", "default")
        .await
        .unwrap();
    Topics::new(&state.store)
        .subscribe("updates", &beta_reg.session_id.0, None)
        .await
        .unwrap();

    let worker = command_worker::spawn(state.clone());
    let home = tempfile::tempdir().unwrap();
    let handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-gw-2e".into(), home.path()).unwrap();

    let broker = LiveBrokerClient::new(home.path().to_path_buf());
    let alpha_agent_id = alpha_reg
        .agent_id
        .as_ref()
        .map(|id| id.0.as_str())
        .unwrap_or("a_alpha");
    let alpha = sample_verified_caller(
        alpha_agent_id,
        &alpha_reg.session_id.0,
        "alpha",
        CallerOrigin::Local,
        Some("ck_alpha"),
    );
    let beta = sample_verified_caller(
        beta_reg
            .agent_id
            .as_ref()
            .map(|id| id.0.as_str())
            .unwrap_or("a_beta"),
        &beta_reg.session_id.0,
        "beta",
        CallerOrigin::Local,
        Some("ck_beta"),
    );

    // 1. Remote DM without gateway.json must fail closed (never fall back to local daemon IPC).
    let no_gw_err = broker
        .dm(
            &alpha,
            BusDmRequest {
                to: "claude@box2".into(),
                message: "should fail without gateway".into(),
                summary: None,
                idempotency_key: None,
            },
        )
        .await
        .expect_err("remote DM without gateway.json must fail closed");
    assert!(
        matches!(no_gw_err, HubError::Upstream(_)),
        "expected HubError::Upstream when gateway.json is absent, got: {no_gw_err:?}"
    );

    // Seed an inbound shared-ops post for alpha while gateway.json is absent so alpha's
    // `local.reply.target` resolves to `shared-ops`.
    broker
        .post(
            &beta,
            BusPostRequest {
                thread: "shared-ops".into(),
                message: "inbound shared thread message".into(),
                summary: None,
                mention: vec![],
                idempotency_key: Some("idem-seed-thread".into()),
            },
        )
        .await
        .unwrap();

    // 2. Start mock Gateway and write gateway.json.
    let (gw_state, gw_server) = spawn_mock_gateway(home.path(), "gw-bus-secret-2e").await;

    // 3. Remote DM routes through Gateway POST /api/v1/messages with caller client_key auth.
    let remote_dm_ack = broker
        .dm(
            &alpha,
            BusDmRequest {
                to: "claude@box2".into(),
                message: "hello remote claude".into(),
                summary: Some("remote".into()),
                idempotency_key: Some("idem-gw-dm-1".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(remote_dm_ack["messageId"], "m_gw_2e_1");

    // 4. Shared-thread post routes through Gateway POST /api/v1/messages for mirroring.
    let shared_post_ack = broker
        .post(
            &alpha,
            BusPostRequest {
                thread: "shared-ops".into(),
                message: "shared thread update".into(),
                summary: None,
                mention: vec!["claude@box2".into()],
                idempotency_key: Some("idem-gw-post-1".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(shared_post_ack["messageId"], "m_gw_2e_1");

    // 5. Implicit reply resolves `local.reply.target` -> shared-ops and routes through Gateway.
    let thread_reply_ack = broker
        .reply(
            &alpha,
            BusReplyRequest {
                message: "replying to shared-ops".into(),
                summary: None,
                mention: vec![],
                idempotency_key: Some("idem-gw-reply-thread".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(thread_reply_ack["messageId"], "m_gw_2e_1");

    // 6. Seed reply_contexts for an inbound remote DM from claude@box2 and verify reply routes
    //    concrete `dm: claude@box2` through Gateway.
    state
        .store
        .conn
        .execute(
            "INSERT INTO reply_contexts (recipient_key, recipient_session, recipient_agent_id, scope, from_name, from_agent_id, thread_id, message_id, updated_at) \
             VALUES (?1, ?2, ?3, 'dm', 'claude@box2', NULL, NULL, 'm_remote_in_1', 9999999999)",
            libsql::params![
                alpha_agent_id.to_string(),
                alpha_reg.session_id.0.clone(),
                alpha_agent_id.to_string()
            ],
        )
        .await
        .unwrap();

    let dm_reply_ack = broker
        .reply(
            &alpha,
            BusReplyRequest {
                message: "replying to remote dm".into(),
                summary: None,
                mention: vec![],
                idempotency_key: Some("idem-gw-reply-dm".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(dm_reply_ack["messageId"], "m_gw_2e_1");

    {
        let posts = gw_state.posts.lock().await;
        assert_eq!(posts.len(), 4);
        for post in posts.iter() {
            assert_eq!(post.ipc_token.as_deref(), Some("gw-bus-secret-2e"));
            assert_eq!(post.client_key.as_deref(), Some("ck_alpha"));
            assert_eq!(post.authorization, None);
        }
        assert_eq!(posts[0].idempotency_key.as_deref(), Some("idem-gw-dm-1"));
        assert_eq!(
            posts[0].body["to"],
            json!({ "verb": "dm", "name": "claude@box2" })
        );
        assert_eq!(posts[0].body["body"], "hello remote claude");

        assert_eq!(posts[1].idempotency_key.as_deref(), Some("idem-gw-post-1"));
        assert_eq!(
            posts[1].body["to"],
            json!({ "verb": "post", "thread": "shared-ops" })
        );
        assert_eq!(posts[1].body["body"], "shared thread update");
        assert_eq!(posts[1].body["mention"], json!(["claude@box2"]));

        assert_eq!(
            posts[2].idempotency_key.as_deref(),
            Some("idem-gw-reply-thread")
        );
        assert_eq!(
            posts[2].body["to"],
            json!({ "verb": "post", "thread": "shared-ops" })
        );
        assert_eq!(posts[2].body["body"], "replying to shared-ops");

        assert_eq!(
            posts[3].idempotency_key.as_deref(),
            Some("idem-gw-reply-dm")
        );
        assert_eq!(
            posts[3].body["to"],
            json!({ "verb": "dm", "name": "claude@box2" })
        );
        assert_eq!(posts[3].body["body"], "replying to remote dm");
    }

    // 7. Local DM and publish still route over local daemon IPC even when gateway.json exists.
    let local_dm_ack = broker
        .dm(
            &alpha,
            BusDmRequest {
                to: "beta".into(),
                message: "local dm with gateway present".into(),
                summary: None,
                idempotency_key: Some("idem-local-dm-gw".into()),
            },
        )
        .await
        .unwrap();
    assert!(!local_dm_ack["messageId"].as_str().unwrap().is_empty());

    let local_pub_ack = broker
        .publish(
            &alpha,
            BusPublishRequest {
                topic: "updates".into(),
                message: "local publish with gateway present".into(),
                summary: None,
                idempotency_key: Some("idem-local-pub-gw".into()),
            },
        )
        .await
        .unwrap();
    assert!(!local_pub_ack["messageId"].as_str().unwrap().is_empty());
    assert_eq!(
        gw_state.posts.lock().await.len(),
        4,
        "local DM and publish must not be routed to Gateway"
    );

    let beta_inbox = broker
        .inbox(
            &beta,
            BusInboxRequest {
                timeout_ms: Some(100),
                max: Some(10),
            },
        )
        .await
        .unwrap();
    assert!(beta_inbox["dms"]
        .as_array()
        .unwrap()
        .iter()
        .any(|d| d["body"] == "local dm with gateway present"));
    let pub_msg = Messages::new(&state.store)
        .get(
            "default",
            &MessageId(local_pub_ack["messageId"].as_str().unwrap().to_string()),
        )
        .await
        .unwrap()
        .expect("published topic message stored locally");
    assert_eq!(pub_msg.body, "local publish with gateway present");

    // 8. Rename alpha -> alpha-renamed; Gateway history/read/search run AS the caller (its client
    // key with the local bus token), never as the ambient operator plus a `me` parameter.
    let renamed = broker.rename(&alpha, "alpha-renamed").await.unwrap();
    assert_eq!(renamed["name"], "alpha-renamed");

    let gw_history = broker
        .history(
            &alpha,
            BusHistoryRequest {
                thread: Some("shared-ops".into()),
                with: None,
                topic: None,
                limit: Some(5),
            },
        )
        .await
        .unwrap();
    assert_eq!(gw_history["entries"][0]["body"], "gw history body");

    let gw_read = broker.read(&alpha, "m_gw_read_1").await.unwrap();
    assert_eq!(gw_read["id"], "m_gw_read_1");
    assert_eq!(gw_read["body"], "gw full body");

    let gw_search = broker
        .search(
            &alpha,
            BusSearchRequest {
                query: "snippet".into(),
                mode: Some("fts".into()),
                limit: Some(5),
                thread: None,
                with: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(gw_search["hits"][0]["messageId"], "m_gw_search_1");

    {
        let reads = gw_state.read_queries.lock().await;
        assert_eq!(reads.len(), 3);
        assert_eq!(reads[0].0, "history");
        assert_eq!(reads[1].0, "read:m_gw_read_1");
        assert_eq!(reads[2].0, "search");
        for (route, query, (ipc_token, client_key, authorization)) in reads.iter() {
            assert!(query.get("me").is_none(), "{route} must not send a me parameter");
            assert_eq!(ipc_token.as_deref(), Some("gw-bus-secret-2e"), "{route}");
            assert_eq!(client_key.as_deref(), Some("ck_alpha"), "{route}");
            assert!(authorization.is_none(), "{route} must not send the ambient bearer");
        }
    }

    gw_server.abort();
    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
    drop(handle);
}
