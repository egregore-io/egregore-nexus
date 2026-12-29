use std::path::Path;
use std::sync::Arc;

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use nexus::cli::commands::mcp::{mcp_identity, tools};
use nexus::cli::read_client::ReadClient;
use nexus::cli::store_client::StoreClient;
use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::{now, Config};
use nexus_contracts::{
    codes, is_remote_qualified_name, AgentId, Caller, CreateThreadRequest, DaemonIpcCall,
    DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, MemberListRequest, MemberListResponse,
    Presence, SendRequest, SendTarget, SessionId, ThreadMemberRequest, ThreadMembersRequest,
    ThreadMembersResponse, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::{Agents, DaemonState, NewAgent, NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::sync::Mutex;

#[derive(Clone, Default)]
struct RecordedGateway {
    posts: Arc<Mutex<Vec<RecordedPost>>>,
    member_auth_headers: Arc<Mutex<Vec<(Option<String>, Option<String>)>>>,
    next_post_status: Arc<Mutex<(StatusCode, Value)>>,
}

#[derive(Debug, Clone)]
struct RecordedPost {
    ipc_token: Option<String>,
    client_key: Option<String>,
    authorization: Option<String>,
    idempotency_key: Option<String>,
    body: Value,
}

async fn handle_post_message(
    State(state): State<RecordedGateway>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    state.posts.lock().await.push(RecordedPost {
        ipc_token: header("x-nexus-local-ipc-token"),
        client_key: header("x-nexus-client-key"),
        authorization: header("authorization"),
        idempotency_key: header("idempotency-key"),
        body,
    });
    let (status, payload) = state.next_post_status.lock().await.clone();
    (status, Json(payload))
}

async fn handle_get_members(
    State(state): State<RecordedGateway>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    state.member_auth_headers.lock().await.push((
        header("x-nexus-local-ipc-token"),
        header("x-nexus-client-key"),
    ));
    Json(json!([
        {
            "name": "alpha",
            "sessionId": "s_alpha",
            "agentId": "a_alpha",
            "agent": "claude",
            "presence": "online",
            "remote": false
        },
        {
            "name": "claude@box2",
            "sessionId": "s_box2_claude",
            "agentId": "a_box2_claude",
            "agent": "claude",
            "presence": "online",
            "currentWork": "reviewing PR",
            "remote": true,
            "node": "box2",
            "remoteName": "claude"
        }
    ]))
}

fn write_ipc_endpoint(home: &Path, token: &str) {
    let socket = home.join("daemon-ipc.sock");
    std::fs::write(
        home.join("daemon-ipc-endpoint.json"),
        serde_json::to_vec(&json!({
            "version": DAEMON_IPC_PROTOCOL_VERSION,
            "path": socket.to_string_lossy(),
            "token": token,
            "daemonBootId": "boot_test_1",
            "createdAt": 1
        }))
        .unwrap(),
    )
    .unwrap();
}

async fn serve_mock_gateway(
    home: &Path,
    local_bus_token: Option<&str>,
    status: StatusCode,
    payload: Value,
) -> (RecordedGateway, tokio::task::JoinHandle<()>) {
    let recorded = RecordedGateway {
        posts: Arc::new(Mutex::new(Vec::new())),
        member_auth_headers: Arc::new(Mutex::new(Vec::new())),
        next_post_status: Arc::new(Mutex::new((status, payload))),
    };
    let app = Router::new()
        .route("/api/v1/messages", post(handle_post_message))
        .route("/api/v1/members", get(handle_get_members))
        .with_state(recorded.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut discovery = json!({
        "pid": std::process::id(),
        "url": format!("http://{address}")
    });
    if let Some(token) = local_bus_token {
        discovery["localBusToken"] = Value::String(token.to_string());
    }
    let gateway_path = home.join("gateway.json");
    std::fs::write(&gateway_path, serde_json::to_vec(&discovery).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&gateway_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (recorded, handle)
}

async fn app_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

async fn spawn_daemon_ipc_with_boot_epoch(
    state: AppState,
    boot_epoch: &str,
    home: &Path,
) -> daemon_ipc::DaemonIpcHandle {
    DaemonState::new(&state.store)
        .set_boot_epoch(boot_epoch, now())
        .await
        .expect("seed daemon boot epoch");
    daemon_ipc::spawn_daemon_ipc(state, boot_epoch.to_string(), home).expect("spawn daemon ipc")
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        runtime_id: Some("local-operator".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

#[test]
fn remote_qualified_name_contract_matches_gateway() {
    assert!(is_remote_qualified_name("claude@box2"));
    assert!(is_remote_qualified_name(" claude@box2.home-1 "));
    assert!(!is_remote_qualified_name("claude"));
    assert!(!is_remote_qualified_name("@box2"));
    assert!(!is_remote_qualified_name("claude@"));
    assert!(!is_remote_qualified_name("a@b@box2"));
    assert!(!is_remote_qualified_name("claude@BOX2"));
    assert!(!is_remote_qualified_name("bad name@box2"));
}

#[tokio::test]
async fn daemon_local_caller_resolve_returns_canonical_agent_and_rejects_spoofing() {
    let state = app_state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_alpha".into(),
            project: "proj-alpha".into(),
            name: Some("alpha-renamed".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_alpha".into()),
            name: Some("alpha-stale".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_alpha".into()),
            client_key: Some("ck_alpha".into()),
            cwd: None,
            project: "proj-alpha".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_alpha".into()), "a_alpha")
        .await
        .unwrap();

    // Valid local-operator lookup returns the live canonical agent identity (including rename).
    let ok = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "req-1".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.caller.resolve".into(),
                params: json!({ "clientKey": "ck_alpha" }),
            },
        },
    )
    .await;
    assert!(ok.error.is_none(), "unexpected error: {:?}", ok.error);
    let result = ok.result.unwrap();
    assert_eq!(result["agentId"], "a_alpha");
    assert_eq!(result["name"], "alpha-renamed");
    assert_eq!(result["project"], "proj-alpha");
    assert_eq!(result["sessionId"], "s_alpha");
    assert_eq!(result["kind"], "agent");
    assert_eq!(result["locality"], "local");
    assert_eq!(result["tier"], "agent");

    // Unregistered clientKey fails closed with UNAUTHORIZED.
    let missing = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "req-2".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "local.caller.resolve".into(),
                params: json!({ "clientKey": "ck_unknown" }),
            },
        },
    )
    .await;
    assert_eq!(missing.error.unwrap().code, codes::UNAUTHORIZED);

    // Non-operator caller cannot invoke local.caller.resolve.
    let forbidden = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "req-3".into(),
            caller: Some(DaemonIpcCaller {
                name: Some("alpha".into()),
                project: "proj-alpha".into(),
                session_id: None,
                runtime_id: None,
                agent_id: None,
                client_key: Some("ck_alpha".into()),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                principal_id: None,
                tier: Tier::Agent,
                device_authority: None,
            }),
            call: DaemonIpcCall::Query {
                method: "local.caller.resolve".into(),
                params: json!({ "clientKey": "ck_alpha" }),
            },
        },
    )
    .await;
    assert_eq!(forbidden.error.unwrap().code, codes::UNAUTHORIZED);
}

#[tokio::test]
async fn mcp_dm_to_remote_qualified_name_forwards_authenticated_agent_request_to_gateway() {
    let home = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home.path(), "daemon-ipc-secret-42");
    let (recorded, server) = serve_mock_gateway(
        home.path(),
        Some("gw-bus-secret-42"),
        StatusCode::CREATED,
        json!({ "messageId": "m_remote_dm_1" }),
    )
    .await;

    let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));
    let store_client =
        StoreClient::from_daemon_with_identity_for_tests(home.path().to_path_buf(), identity);

    let out = tools::dispatch_with_idempotency(
        None,
        Some(&store_client),
        "dm",
        &json!({
            "to": "claude@box2",
            "message": "hello across nodes",
            "summary": "greeting"
        }),
        Some("mcp:alpha:req-7"),
    )
    .await
    .unwrap();
    assert_eq!(out["messageId"], "m_remote_dm_1");

    let posts = recorded.posts.lock().await;
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].ipc_token.as_deref(), Some("gw-bus-secret-42"));
    assert_ne!(
        posts[0].ipc_token.as_deref(),
        Some("daemon-ipc-secret-42"),
        "daemon IPC boot secret must NEVER be sent over HTTP"
    );
    assert_eq!(posts[0].client_key.as_deref(), Some("ck_alpha"));
    assert!(
        posts[0].authorization.is_none(),
        "local IPC auth must suppress ambient Authorization header"
    );
    assert_eq!(posts[0].idempotency_key.as_deref(), Some("mcp:alpha:req-7"));
    assert_eq!(posts[0].body["to"]["verb"], "dm");
    assert_eq!(posts[0].body["to"]["name"], "claude@box2");
    assert_eq!(posts[0].body["body"], "hello across nodes");
    assert_eq!(posts[0].body["summary"], "greeting");

    server.abort();
}

#[tokio::test]
async fn mcp_dm_to_remote_qualified_name_fails_closed_when_gateway_down_or_peer_unreachable() {
    // 1. Gateway missing -> fails closed (no local false ACK).
    let home_no_gw = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home_no_gw.path(), "ipc-secret-99");
    let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));
    let client_no_gw = StoreClient::from_daemon_with_identity_for_tests(
        home_no_gw.path().to_path_buf(),
        identity.clone(),
    );
    let err = tools::dispatch_with_idempotency(
        None,
        Some(&client_no_gw),
        "dm",
        &json!({ "to": "claude@box2", "message": "offline test" }),
        Some("mcp:alpha:offline-1"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, codes::INTERNAL_ERROR);
    assert!(err.message.contains("Gateway unavailable"), "{err}");

    // 2. Gateway returns 503 peer_unreachable -> fails closed with honest error.
    let home_503 = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home_503.path(), "ipc-secret-503");
    let (_recorded, server) = serve_mock_gateway(
        home_503.path(),
        Some("gw-bus-secret-503"),
        StatusCode::SERVICE_UNAVAILABLE,
        json!({ "error": { "code": "peer_unreachable", "message": "peer node box2 is currently unreachable" } }),
    )
    .await;
    let client_503 = StoreClient::from_daemon_with_identity_for_tests(
        home_503.path().to_path_buf(),
        identity.clone(),
    );
    let err = tools::dispatch_with_idempotency(
        None,
        Some(&client_503),
        "dm",
        &json!({ "to": "claude@box2", "message": "unreachable peer" }),
        Some("mcp:alpha:offline-2"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, codes::INTERNAL_ERROR);
    assert!(err.message.contains("unreachable"), "{err}");
    server.abort();

    // 3. Gateway returns 403 forbidden (e.g. Talk-only DM not granted) -> maps to UNAUTHORIZED.
    let home_403 = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home_403.path(), "ipc-secret-403");
    let (_recorded, server) = serve_mock_gateway(
        home_403.path(),
        Some("gw-bus-secret-403"),
        StatusCode::FORBIDDEN,
        json!({ "error": { "code": "forbidden", "message": "peer is not granted dm access" } }),
    )
    .await;
    let client_403 =
        StoreClient::from_daemon_with_identity_for_tests(home_403.path().to_path_buf(), identity);
    let err = tools::dispatch_with_idempotency(
        None,
        Some(&client_403),
        "dm",
        &json!({ "to": "claude@box2", "message": "denied dm" }),
        Some("mcp:alpha:denied-1"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, codes::UNAUTHORIZED);
    assert!(err.message.contains("not granted"), "{err}");
    server.abort();
}

#[tokio::test]
async fn mcp_dm_local_target_does_not_hit_gateway() {
    let home = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home.path(), "ipc-secret-local");
    let (recorded, server) = serve_mock_gateway(
        home.path(),
        Some("gw-bus-secret-local"),
        StatusCode::CREATED,
        json!({ "messageId": "m_should_not_be_used" }),
    )
    .await;

    // No daemon socket is listening, so a local DM fails on daemon IPC and NEVER posts to Gateway.
    let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));
    let store_client =
        StoreClient::from_daemon_with_identity_for_tests(home.path().to_path_buf(), identity);
    let err = tools::dispatch_with_idempotency(
        None,
        Some(&store_client),
        "dm",
        &json!({ "to": "bravo", "message": "local only" }),
        Some("mcp:alpha:local-1"),
    )
    .await
    .unwrap_err();
    assert!(
        err.message.contains("daemon IPC error"),
        "expected local DM to stay on daemon IPC, got: {err}"
    );
    assert!(recorded.posts.lock().await.is_empty());

    server.abort();
}

#[tokio::test]
async fn mcp_members_merges_projected_remote_agents_from_gateway() {
    let home = tempfile::tempdir().unwrap();
    let state = app_state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_alpha".into(),
            project: "default".into(),
            name: Some("alpha".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_alpha".into()),
            name: Some("alpha".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("hs_alpha".into()),
            client_key: Some("ck_alpha".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_alpha".into()), "a_alpha")
        .await
        .unwrap();

    let daemon_ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot_test_members".into(), home.path())
            .expect("spawn daemon ipc");
    let (recorded, gw_server) = serve_mock_gateway(
        home.path(),
        Some("gw-bus-secret-members"),
        StatusCode::CREATED,
        json!({ "messageId": "m_unused" }),
    )
    .await;

    let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));
    let read_client =
        ReadClient::from_daemon_with_identity_for_tests(home.path().to_path_buf(), identity);
    let response: MemberListResponse = read_client
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        })
        .await
        .unwrap();

    let names: Vec<Option<&str>> = response.members.iter().map(|m| m.name.as_deref()).collect();
    assert!(
        names.contains(&Some("alpha")),
        "local member missing: {names:?}"
    );
    assert!(
        names.contains(&Some("claude@box2")),
        "remote projected member missing: {names:?}"
    );
    let remote = response
        .members
        .iter()
        .find(|m| m.name.as_deref() == Some("claude@box2"))
        .unwrap();
    assert_eq!(remote.locality, Locality::Trusted);
    assert_eq!(remote.presence, Presence::Online);
    assert_eq!(remote.agent.as_deref(), Some("claude"));
    assert_eq!(remote.current_work.as_deref(), Some("reviewing PR"));

    let auths = recorded.member_auth_headers.lock().await;
    assert_eq!(auths.len(), 1);
    assert_eq!(auths[0].0.as_deref(), Some("gw-bus-secret-members"));
    assert_eq!(auths[0].1.as_deref(), Some("ck_alpha"));

    // Stopping Gateway leaves local daemon members working cleanly.
    gw_server.abort();
    std::fs::remove_file(home.path().join("gateway.json")).unwrap();
    let local_only = read_client
        .members(MemberListRequest {
            project: None,
            include_offline: Some(true),
            include_dead: None,
        })
        .await
        .unwrap();
    assert!(local_only
        .members
        .iter()
        .any(|m| m.name.as_deref() == Some("alpha")));
    assert!(!local_only
        .members
        .iter()
        .any(|m| m.name.as_deref() == Some("claude@box2")));

    daemon_ipc_handle.shutdown().await;
}

#[tokio::test]
async fn non_loopback_gateway_url_refuses_sending_local_ipc_credentials() {
    let home = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home.path(), "ipc-secret-nonloopback");
    std::fs::write(
        home.path().join("gateway.json"),
        serde_json::to_vec(&json!({
            "pid": 12345,
            "url": "http://10.0.0.5:4100"
        }))
        .unwrap(),
    )
    .unwrap();

    let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));
    let store_client =
        StoreClient::from_daemon_with_identity_for_tests(home.path().to_path_buf(), identity);

    let err = tools::dispatch_with_idempotency(
        None,
        Some(&store_client),
        "dm",
        &json!({ "to": "claude@box2", "message": "must not leak local IPC headers" }),
        Some("mcp:alpha:nonloopback-1"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, codes::UNAUTHORIZED);
    assert!(err.message.contains("non-loopback"), "{err}");
}

#[tokio::test]
async fn gateway_missing_local_bus_token_refuses_sending_remote_dm() {
    let home = tempfile::tempdir().unwrap();
    write_ipc_endpoint(home.path(), "daemon-ipc-secret-must-not-leak");
    let (recorded, server) = serve_mock_gateway(
        home.path(),
        None,
        StatusCode::CREATED,
        json!({ "messageId": "m_should_never_send" }),
    )
    .await;

    let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));
    let store_client =
        StoreClient::from_daemon_with_identity_for_tests(home.path().to_path_buf(), identity);

    let err = tools::dispatch_with_idempotency(
        None,
        Some(&store_client),
        "dm",
        &json!({ "to": "claude@box2", "message": "must refuse missing localBusToken" }),
        Some("mcp:alpha:missing-bus-token-1"),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, codes::UNAUTHORIZED);
    assert!(err.message.contains("localBusToken"), "{err}");
    assert!(recorded.posts.lock().await.is_empty());

    server.abort();
}

#[test]
fn store_client_idempotency_scope_hashes_client_key_without_leaking_credential() {
    let home = tempfile::tempdir().unwrap();
    let client_a = StoreClient::from_daemon_with_identity_for_tests(
        home.path().to_path_buf(),
        mcp_identity(
            "alpha",
            "default",
            Some("ck_secret_alpha_123"),
            Some("claude"),
        ),
    );
    let client_a_repeat = StoreClient::from_daemon_with_identity_for_tests(
        home.path().to_path_buf(),
        mcp_identity(
            "alpha",
            "default",
            Some("ck_secret_alpha_123"),
            Some("claude"),
        ),
    );
    let client_b = StoreClient::from_daemon_with_identity_for_tests(
        home.path().to_path_buf(),
        mcp_identity(
            "alpha",
            "default",
            Some("ck_secret_alpha_456"),
            Some("claude"),
        ),
    );

    let scope_a = client_a.idempotency_scope();
    assert!(
        scope_a.starts_with("ckh_"),
        "expected ckh_ prefix, got {scope_a}"
    );
    assert_eq!(scope_a.len(), 28);
    assert!(
        !scope_a.contains("ck_secret_alpha_123"),
        "idempotency scope must never expose raw client_key: {scope_a}"
    );
    assert_eq!(scope_a, client_a_repeat.idempotency_scope());
    assert_ne!(scope_a, client_b.idempotency_scope());
}

#[tokio::test]
async fn daemon_thread_add_member_accepts_remote_qualified_name_without_local_dm_error() {
    let home = tempfile::tempdir().unwrap();
    let state = app_state().await;
    let daemon_ipc_handle =
        daemon_ipc::spawn_daemon_ipc(state.clone(), "boot_test_thread_add".into(), home.path())
            .expect("spawn daemon ipc");
    let worker = command_worker::spawn(state.clone());

    let operator_client = StoreClient::from_daemon_for_tests(home.path().to_path_buf());
    operator_client
        .command::<_, serde_json::Value>(
            command_kinds::thread::CREATE,
            &CreateThreadRequest {
                name: "proj".into(),
                members: vec![],
            },
        )
        .await
        .expect("thread.create must succeed");

    operator_client
        .command::<_, serde_json::Value>(
            command_kinds::thread::ADD_MEMBER,
            &ThreadMemberRequest {
                name: "proj".into(),
                member: "claude@box2".into(),
            },
        )
        .await
        .expect("thread.addMember with remote name@node must not fail on local notify_thread_add");

    let members_resp = daemon_ipc::handle_request(
        &state,
        &daemon_ipc_handle.endpoint().token,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: daemon_ipc_handle.endpoint().token.clone(),
            request_id: "req-thread-members".into(),
            caller: Some(local_operator_caller()),
            call: DaemonIpcCall::Query {
                method: "thread.members".into(),
                params: serde_json::to_value(ThreadMembersRequest {
                    name: "proj".into(),
                })
                .unwrap(),
            },
        },
    )
    .await;
    assert!(
        members_resp.error.is_none(),
        "unexpected thread.members error: {:?}",
        members_resp.error
    );
    let members: ThreadMembersResponse =
        serde_json::from_value(members_resp.result.unwrap()).unwrap();
    assert!(
        members.members.iter().any(|member| member == "claude@box2"),
        "expected claude@box2 in thread members, got {:?}",
        members.members
    );

    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
    daemon_ipc_handle.shutdown().await;
}

async fn setup_sender_agent_daemon(
    home: &Path,
    boot_epoch: &str,
) -> (
    AppState,
    daemon_ipc::DaemonIpcHandle,
    tokio::task::JoinHandle<()>,
) {
    let state = app_state().await;
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: "a_alpha".into(),
            project: "default".into(),
            name: Some("alpha".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId("s_alpha".into()),
            name: Some("alpha".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: Some("ck_alpha".into()),
            client_key: Some("ck_alpha".into()),
            cwd: None,
            project: "default".into(),
            transport: Some("pty".into()),
        })
        .await
        .unwrap();
    Sessions::new(&state.store)
        .set_agent_id(&SessionId("s_alpha".into()), "a_alpha")
        .await
        .unwrap();
    let daemon_ipc_handle = spawn_daemon_ipc_with_boot_epoch(state.clone(), boot_epoch, home).await;
    let worker = command_worker::spawn(state.clone());
    (state, daemon_ipc_handle, worker)
}

fn run_on_16mib_stack<F>(name: &str, make_future: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    // Unoptimized debug futures in `tools::dispatch_with_idempotency` + `daemon_ipc` exceed
    // Rust's default 2 MiB test thread stack; run the current-thread Tokio runtime on a 16 MiB
    // stack with the root future boxed.
    std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build tokio runtime")
                .block_on(Box::pin(make_future()));
        })
        .expect("spawn test thread")
        .join()
        .expect("test thread panicked");
}

#[test]
fn mcp_post_and_reply_forward_to_gateway_propagate_503_and_fallback_when_gateway_absent() {
    run_on_16mib_stack("mcp_post_and_reply_gateway_test", || async {
        let identity = mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude"));

        // 1. With gateway.json present, `mcp post` and `mcp reply` forward concrete
        //    targets to Gateway `/api/v1/messages` with localBusToken +
        //    X-Nexus-Client-Key + Idempotency-Key. `mcp reply` resolves its
        //    authoritative target from daemon IPC `local.reply.target` first.
        Box::pin(run_gateway_post_and_reply_forward(identity.clone())).await;

        // 2. When Gateway returns 503 peer_unreachable, `post` and `reply` MUST
        //    propagate the error and NEVER fall back to the running local daemon IPC!
        // 3. When no gateway.json exists, `mcp post` and `mcp reply` continue using
        //    daemon IPC cleanly.
        Box::pin(run_gateway_503_and_daemon_fallback(identity)).await;
    });
}

async fn run_gateway_post_and_reply_forward(identity: nexus_contracts::RegisterRequest) {
    let home = tempfile::tempdir().unwrap();
    let (state_p1, daemon_ipc_p1, worker_p1) =
        setup_sender_agent_daemon(home.path(), "boot_test_p1").await;
    let daemon_secret_p1 = daemon_ipc_p1.endpoint().token.clone();

    let operator_p1 = StoreClient::from_daemon_for_tests(home.path().to_path_buf());
    operator_p1
        .command::<_, serde_json::Value>(
            command_kinds::thread::CREATE,
            &CreateThreadRequest {
                name: "proj".into(),
                members: vec!["alpha".into()],
            },
        )
        .await
        .unwrap();
    let inbound_ack = operator_p1
        .message_post_send(&SendRequest {
            to: SendTarget::Post {
                thread: "proj".into(),
            },
            summary: None,
            body: "seed thread context".into(),
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        })
        .await
        .unwrap();
    state_p1
        .store
        .conn
        .execute(
            "UPDATE in_flight SET state = 'injecting' WHERE message_id = ?1",
            libsql::params![inbound_ack.message_id.0.clone()],
        )
        .await
        .unwrap();

    let (recorded, server) = serve_mock_gateway(
        home.path(),
        Some("gw-bus-secret-post"),
        StatusCode::CREATED,
        json!({ "messageId": "m_gw_post_1" }),
    )
    .await;

    let store_client =
        StoreClient::from_daemon_with_identity_for_tests(home.path().to_path_buf(), identity);

    let post_out = tools::dispatch_with_idempotency(
        None,
        Some(&store_client),
        "post",
        &json!({
            "thread": "proj",
            "message": "hello shared thread",
            "summary": "s1"
        }),
        Some("mcp:alpha:post-1"),
    )
    .await
    .unwrap();
    assert_eq!(post_out["messageId"], "m_gw_post_1");

    let reply_out = tools::dispatch_with_idempotency(
        None,
        Some(&store_client),
        "reply",
        &json!({
            "message": "reply via mcp"
        }),
        Some("mcp:alpha:reply-1"),
    )
    .await
    .unwrap();
    assert_eq!(reply_out["messageId"], "m_gw_post_1");

    {
        let posts = recorded.posts.lock().await;
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0].ipc_token.as_deref(), Some("gw-bus-secret-post"));
        assert_ne!(
            posts[0].ipc_token.as_deref(),
            Some(daemon_secret_p1.as_str())
        );
        assert_eq!(posts[0].client_key.as_deref(), Some("ck_alpha"));
        assert_eq!(
            posts[0].idempotency_key.as_deref(),
            Some("mcp:alpha:post-1")
        );
        assert_eq!(posts[0].body["to"]["verb"], "post");
        assert_eq!(posts[0].body["to"]["thread"], "proj");
        assert_eq!(posts[0].body["body"], "hello shared thread");

        assert_eq!(posts[1].ipc_token.as_deref(), Some("gw-bus-secret-post"));
        assert_ne!(
            posts[1].ipc_token.as_deref(),
            Some(daemon_secret_p1.as_str())
        );
        assert_eq!(posts[1].client_key.as_deref(), Some("ck_alpha"));
        assert_eq!(
            posts[1].idempotency_key.as_deref(),
            Some("mcp:alpha:reply-1")
        );
        assert_eq!(posts[1].body["to"]["verb"], "post");
        assert_eq!(posts[1].body["to"]["thread"], "proj");
        assert_eq!(posts[1].body["body"], "reply via mcp");
    }

    server.abort();
    command_worker::begin_shutdown(&state_p1).await;
    let _ = worker_p1.await;
    daemon_ipc_p1.shutdown().await;
}

async fn run_gateway_503_and_daemon_fallback(identity: nexus_contracts::RegisterRequest) {
    let home_live = tempfile::tempdir().unwrap();
    let (state, daemon_ipc_handle, worker) =
        setup_sender_agent_daemon(home_live.path(), "boot_test_post_reply").await;

    let operator_client = StoreClient::from_daemon_for_tests(home_live.path().to_path_buf());
    operator_client
        .command::<_, serde_json::Value>(
            command_kinds::thread::CREATE,
            &CreateThreadRequest {
                name: "proj".into(),
                members: vec!["alpha".into()],
            },
        )
        .await
        .unwrap();
    // Seed an inbound DM to `alpha` from canonical `"operator"` so `reply_contexts` and local
    // daemon `SendTarget::Reply` do not depend on host `operator.json` / `$USER`.
    state
        .bus
        .send(
            &Caller {
                agent_id: None,
                session: SessionId("local-operator".into()),
                name: "operator".into(),
                project: "default".into(),
                tier: Tier::Admin,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            },
            SendRequest {
                to: SendTarget::dm_name("alpha"),
                summary: None,
                body: "inbound context".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    let (_recorded_503, server_503) = serve_mock_gateway(
        home_live.path(),
        Some("gw-bus-secret-503"),
        StatusCode::SERVICE_UNAVAILABLE,
        json!({ "error": { "code": "peer_unreachable", "message": "peer node box2 is unreachable; message not delivered" } }),
    )
    .await;

    let live_client =
        StoreClient::from_daemon_with_identity_for_tests(home_live.path().to_path_buf(), identity);

    let err_post = tools::dispatch_with_idempotency(
        None,
        Some(&live_client),
        "post",
        &json!({ "thread": "proj", "message": "must fail 503" }),
        Some("mcp:alpha:503-post"),
    )
    .await
    .unwrap_err();
    assert_eq!(err_post.code, codes::INTERNAL_ERROR);
    assert!(err_post.message.contains("unreachable"), "{err_post}");

    let err_reply = tools::dispatch_with_idempotency(
        None,
        Some(&live_client),
        "reply",
        &json!({ "message": "must fail 503" }),
        Some("mcp:alpha:503-reply"),
    )
    .await
    .unwrap_err();
    assert_eq!(err_reply.code, codes::INTERNAL_ERROR);
    assert!(err_reply.message.contains("unreachable"), "{err_reply}");

    let mut intent_rows = state
        .store
        .conn
        .query(
            "SELECT COUNT(*) FROM command_intents WHERE kind = ?1 AND caller_name = 'alpha'",
            libsql::params![command_kinds::message_post::SEND],
        )
        .await
        .unwrap();
    let sender_agent_daemon_sends = intent_rows
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap();
    assert_eq!(
        sender_agent_daemon_sends, 0,
        "Gateway 503 must NEVER fall back to local daemon IPC"
    );

    // 3. When no gateway.json exists, `mcp post` and `mcp reply` continue using daemon IPC cleanly.
    server_503.abort();
    std::fs::remove_file(home_live.path().join("gateway.json")).unwrap();

    let daemon_post = tools::dispatch_with_idempotency(
        None,
        Some(&live_client),
        "post",
        &json!({ "thread": "proj", "message": "daemon ipc post" }),
        Some("mcp:alpha:daemon-post"),
    )
    .await
    .unwrap();
    assert!(daemon_post["messageId"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));

    let daemon_reply = tools::dispatch_with_idempotency(
        None,
        Some(&live_client),
        "reply",
        &json!({ "message": "daemon ipc reply" }),
        Some("mcp:alpha:daemon-reply"),
    )
    .await
    .unwrap();
    assert!(daemon_reply["messageId"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));

    command_worker::begin_shutdown(&state).await;
    let _ = worker.await;
    daemon_ipc_handle.shutdown().await;
}

#[test]
fn store_client_implicit_reply_obeys_reply_contexts_over_newer_queue_messages() {
    run_on_16mib_stack("store_client_implicit_reply_test", || async {
        let home = tempfile::tempdir().unwrap();
        let state = app_state().await;
        for (agent_id, name, session_id, client_key) in [
            ("a_alpha", "alpha", "s_alpha", "ck_alpha"),
            ("a_bravo", "bravo", "s_bravo", "ck_bravo"),
        ] {
            Agents::new(&state.store)
                .create(NewAgent {
                    agent_id: agent_id.into(),
                    project: "default".into(),
                    name: Some(name.into()),
                    default_harness: Some("claude".into()),
                    role: None,
                    tier: Some("agent".into()),
                    owner: None,
                })
                .await
                .unwrap();
            Sessions::new(&state.store)
                .create(NewSession {
                    session_id: SessionId(session_id.into()),
                    name: Some(name.into()),
                    agent: Some("claude".into()),
                    kind: "agent".into(),
                    role: None,
                    tier: "agent".into(),
                    harness_session_id: Some(client_key.into()),
                    client_key: Some(client_key.into()),
                    cwd: None,
                    project: "default".into(),
                    transport: Some("pty".into()),
                })
                .await
                .unwrap();
            Sessions::new(&state.store)
                .set_agent_id(&SessionId(session_id.into()), agent_id)
                .await
                .unwrap();
        }

        let daemon_ipc_handle =
            spawn_daemon_ipc_with_boot_epoch(state.clone(), "boot_test_reply_context", home.path())
                .await;
        let worker = command_worker::spawn(state.clone());

        let operator_client = StoreClient::from_daemon_for_tests(home.path().to_path_buf());
        for thread in ["thread-a", "thread-b"] {
            operator_client
                .command::<_, serde_json::Value>(
                    command_kinds::thread::CREATE,
                    &CreateThreadRequest {
                        name: thread.into(),
                        members: vec!["alpha".into()],
                    },
                )
                .await
                .unwrap();
        }

        // Inject thread-a into alpha's `reply_contexts` via `in_flight` -> `injecting`.
        let thread_a_ack = operator_client
            .message_post_send(&SendRequest {
                to: SendTarget::Post {
                    thread: "thread-a".into(),
                },
                summary: None,
                body: "first injected thread".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            })
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting' WHERE message_id = ?1",
                libsql::params![thread_a_ack.message_id.0.clone()],
            )
            .await
            .unwrap();

        // Enqueue newer messages to thread-b and a newer DM from bravo WITHOUT injecting them.
        // `reply_contexts` MUST still point to thread-a (never overridden by pending queue rows).
        operator_client
            .message_post_send(&SendRequest {
                to: SendTarget::Post {
                    thread: "thread-b".into(),
                },
                summary: None,
                body: "newer uninjected thread-b".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            })
            .await
            .unwrap();
        let peer_agent_client = StoreClient::from_daemon_with_identity_for_tests(
            home.path().to_path_buf(),
            mcp_identity("bravo", "default", Some("ck_bravo"), Some("claude")),
        );
        peer_agent_client
            .message_post_send(&SendRequest {
                to: SendTarget::dm_name("alpha"),
                summary: None,
                body: "newer uninjected dm from bravo".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            })
            .await
            .unwrap();

        // Authorization checks on `local.reply.target`.
        let unauth = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-unauth".into(),
                caller: None,
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({}),
                },
            },
        )
        .await;
        assert_eq!(unauth.error.unwrap().code, codes::UNAUTHORIZED);

        let spoof = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-spoof".into(),
                caller: Some(DaemonIpcCaller {
                    name: Some("alpha".into()),
                    project: "default".into(),
                    session_id: None,
                    runtime_id: None,
                    agent_id: None,
                    client_key: Some("ck_alpha".into()),
                    kind: Kind::Agent,
                    locality: Locality::Local,
                    access: None,
                    principal_id: None,
                    tier: Tier::Agent,
                    device_authority: None,
                }),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({ "clientKey": "ck_bravo" }),
                },
            },
        )
        .await;
        assert_eq!(spoof.error.unwrap().code, codes::UNAUTHORIZED);

        let op_for_sender_agent = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-op".into(),
                caller: Some(local_operator_caller()),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({ "clientKey": "ck_alpha" }),
                },
            },
        )
        .await;
        assert!(
            op_for_sender_agent.error.is_none(),
            "unexpected error: {:?}",
            op_for_sender_agent.error
        );
        let op_target = op_for_sender_agent.result.unwrap();
        assert_eq!(op_target["kind"], "post");
        assert_eq!(op_target["thread"], "thread-a");
        assert_eq!(op_target["messageId"], thread_a_ack.message_id.0);

        // Non-operator callers MUST be rejected UNAUTHORIZED when passing `params.caller`.
        let spoof_caller = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-spoof-caller".into(),
                caller: Some(DaemonIpcCaller {
                    name: Some("alpha".into()),
                    project: "default".into(),
                    session_id: None,
                    runtime_id: None,
                    agent_id: None,
                    client_key: Some("ck_alpha".into()),
                    kind: Kind::Agent,
                    locality: Locality::Local,
                    access: None,
                    principal_id: None,
                    tier: Tier::Agent,
                    device_authority: None,
                }),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({
                        "caller": {
                            "name": "bravo",
                            "project": "default",
                            "sessionId": "s_bravo",
                            "runtimeId": "s_bravo",
                            "agentId": "a_bravo",
                            "clientKey": "ck_bravo",
                            "kind": "agent",
                            "locality": "local",
                            "tier": "agent"
                        }
                    }),
                },
            },
        )
        .await;
        assert_eq!(spoof_caller.error.unwrap().code, codes::UNAUTHORIZED);

        // Gateway (`local-operator`) querying `local.reply.target` via `params.caller` (with clientKey)
        // honors alpha's `reply_contexts` even after bravo's newer uninjected DM arrived.
        let op_for_sender_agent_caller = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-op-caller".into(),
                caller: Some(local_operator_caller()),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({
                        "caller": {
                            "name": "alpha",
                            "project": "default",
                            "sessionId": "s_alpha",
                            "runtimeId": "s_alpha",
                            "agentId": "a_alpha",
                            "clientKey": "ck_alpha",
                            "kind": "agent",
                            "locality": "local",
                            "tier": "agent"
                        }
                    }),
                },
            },
        )
        .await;
        assert!(
            op_for_sender_agent_caller.error.is_none(),
            "unexpected error: {:?}",
            op_for_sender_agent_caller.error
        );
        let op_caller_target = op_for_sender_agent_caller.result.unwrap();
        assert_eq!(op_caller_target["kind"], "post");
        assert_eq!(op_caller_target["thread"], "thread-a");
        assert_eq!(op_caller_target["messageId"], thread_a_ack.message_id.0);

        // Gateway (`local-operator`) querying `local.reply.target` via `params.caller` WITHOUT `clientKey`
        // (bearer/REST principal) also resolves alpha's authoritative `reply_contexts` target.
        let op_for_sender_agent_bearer = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-op-bearer".into(),
                caller: Some(local_operator_caller()),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({
                        "caller": {
                            "name": "alpha",
                            "project": "default",
                            "sessionId": "s_alpha",
                            "runtimeId": "s_alpha",
                            "agentId": "a_alpha",
                            "kind": "agent",
                            "locality": "local",
                            "tier": "agent"
                        }
                    }),
                },
            },
        )
        .await;
        assert!(
            op_for_sender_agent_bearer.error.is_none(),
            "unexpected error: {:?}",
            op_for_sender_agent_bearer.error
        );
        let op_bearer_target = op_for_sender_agent_bearer.result.unwrap();
        assert_eq!(op_bearer_target["kind"], "post");
        assert_eq!(op_bearer_target["thread"], "thread-a");
        assert_eq!(op_bearer_target["messageId"], thread_a_ack.message_id.0);

        // Caller with no inbound reply context returns NOT_FOUND so Gateway maps cleanly to 404.
        let op_for_peer_agent_none = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-op-bravo-none".into(),
                caller: Some(local_operator_caller()),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({
                        "caller": {
                            "name": "bravo",
                            "project": "default",
                            "sessionId": "s_bravo",
                            "runtimeId": "s_bravo",
                            "agentId": "a_bravo",
                            "clientKey": "ck_bravo",
                            "kind": "agent",
                            "locality": "local",
                            "tier": "agent"
                        }
                    }),
                },
            },
        )
        .await;
        assert_eq!(op_for_peer_agent_none.error.unwrap().code, codes::NOT_FOUND);

        // Seed a `reply_contexts` cursor for `local-operator` to verify that identity-less
        // Human+Admin delegated callers only inherit `local-operator` when `locality == local`.
        state
        .store
        .conn
        .execute(
            "INSERT INTO reply_contexts (recipient_key, recipient_session, recipient_agent_id, scope, from_name, from_agent_id, thread_id, message_id, updated_at) \
             VALUES ('local-operator', 'local-operator', NULL, 'dm', 'alpha', 'a_alpha', NULL, 'm_op_ctx_1', 9999999999)",
            (),
        )
        .await
        .unwrap();

        for locality in ["external", "trusted"] {
            let non_local_admin = daemon_ipc::handle_request(
                &state,
                &daemon_ipc_handle.endpoint().token,
                DaemonIpcRequest {
                    version: DAEMON_IPC_PROTOCOL_VERSION,
                    token: daemon_ipc_handle.endpoint().token.clone(),
                    request_id: format!("req-reply-op-nonlocal-{locality}"),
                    caller: Some(local_operator_caller()),
                    call: DaemonIpcCall::Query {
                        method: "local.reply.target".into(),
                        params: json!({
                            "caller": {
                                "name": "remote-admin",
                                "project": "default",
                                "kind": "human",
                                "locality": locality,
                                "tier": "admin"
                            }
                        }),
                    },
                },
            )
            .await;
            assert_eq!(
            non_local_admin.error.unwrap().code,
            codes::INVALID_PARAMS,
            "non-local ({locality}) Human+Admin caller without identity must not inherit local-operator reply_contexts"
        );
        }

        let local_admin = daemon_ipc::handle_request(
            &state,
            &daemon_ipc_handle.endpoint().token,
            DaemonIpcRequest {
                version: DAEMON_IPC_PROTOCOL_VERSION,
                token: daemon_ipc_handle.endpoint().token.clone(),
                request_id: "req-reply-op-local-fallback".into(),
                caller: Some(local_operator_caller()),
                call: DaemonIpcCall::Query {
                    method: "local.reply.target".into(),
                    params: json!({
                        "caller": {
                            "name": "operator",
                            "project": "default",
                            "kind": "human",
                            "locality": "local",
                            "tier": "admin"
                        }
                    }),
                },
            },
        )
        .await;
        assert!(
            local_admin.error.is_none(),
            "unexpected error: {:?}",
            local_admin.error
        );
        let local_admin_target = local_admin.result.unwrap();
        assert_eq!(local_admin_target["kind"], "dm");
        assert_eq!(local_admin_target["toName"], "alpha");
        assert_eq!(local_admin_target["toAgentId"], "a_alpha");
        assert_eq!(local_admin_target["messageId"], "m_op_ctx_1");

        let (recorded, gw_server) = serve_mock_gateway(
            home.path(),
            Some("gw-bus-secret-ctx"),
            StatusCode::CREATED,
            json!({ "messageId": "m_gw_ctx_1" }),
        )
        .await;

        let sender_agent_client = StoreClient::from_daemon_with_identity_for_tests(
            home.path().to_path_buf(),
            mcp_identity("alpha", "default", Some("ck_alpha"), Some("claude")),
        );
        let thread_reply = tools::dispatch_with_idempotency(
            None,
            Some(&sender_agent_client),
            "reply",
            &json!({ "message": "answering thread-a" }),
            Some("mcp:alpha:ctx-thread-a"),
        )
        .await
        .unwrap();
        assert_eq!(thread_reply["messageId"], "m_gw_ctx_1");

        // Now inject an inbound remote DM from `Owner@desk` -> updates `reply_contexts` to DM `Owner@desk`.
        let remote_dm_ack = state
            .bus
            .send(
                &Caller {
                    agent_id: None,
                    session: SessionId("peer:desk:Owner".into()),
                    name: "Owner@desk".into(),
                    project: "default".into(),
                    tier: Tier::Agent,
                    locality: Locality::Trusted,
                    access: Some("peer".into()),
                    principal_id: Some("peer:desk:Owner".into()),
                },
                SendRequest {
                    to: SendTarget::dm_agent(AgentId("a_alpha".into()), Some("alpha".into())),
                    summary: None,
                    body: "hello from Owner@desk".into(),
                    mention: vec![],
                    metadata: None,
                    idempotency_key: None,
                    auto_reply: false,
                },
            )
            .await
            .unwrap();
        state
            .store
            .conn
            .execute(
                "UPDATE in_flight SET state = 'injecting' WHERE message_id = ?1",
                libsql::params![remote_dm_ack.message_id.0.clone()],
            )
            .await
            .unwrap();

        let dm_reply = tools::dispatch_with_idempotency(
            None,
            Some(&sender_agent_client),
            "reply",
            &json!({ "message": "answering Owner@desk" }),
            Some("mcp:alpha:ctx-remote-dm"),
        )
        .await
        .unwrap();
        assert_eq!(dm_reply["messageId"], "m_gw_ctx_1");

        {
            let posts = recorded.posts.lock().await;
            assert_eq!(posts.len(), 2);
            assert_eq!(
                posts[0].idempotency_key.as_deref(),
                Some("mcp:alpha:ctx-thread-a")
            );
            assert_eq!(
                posts[0].body["to"],
                json!({ "verb": "post", "thread": "thread-a" })
            );
            assert_eq!(posts[0].body["body"], "answering thread-a");

            assert_eq!(
                posts[1].idempotency_key.as_deref(),
                Some("mcp:alpha:ctx-remote-dm")
            );
            assert_eq!(
                posts[1].body["to"],
                json!({ "verb": "dm", "name": "Owner@desk" })
            );
            assert_eq!(posts[1].body["body"], "answering Owner@desk");
        }

        gw_server.abort();
        command_worker::begin_shutdown(&state).await;
        let _ = worker.await;
        daemon_ipc_handle.shutdown().await;
    });
}
