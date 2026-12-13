//! Actual local query ingress over existing admin-group repositories; no peer/server or writes API.
use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, AgentId, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind,
    Locality, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::AgentGroups;
use nexus_store::{DaemonStore, Store};
use serde_json::{json, Value};
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;

async fn state(store: Arc<Store>) -> AppState {
    let state = AppState::wire(store, &Config::default());
    state.wait_for_runtime_identity_ready().await.unwrap();
    state
}
async fn fixture() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    state(store).await
}
fn operator() -> DaemonIpcCaller {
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
async fn query(
    state: &AppState,
    token: &str,
    caller: Option<DaemonIpcCaller>,
    params: Value,
) -> DaemonIpcResponse {
    daemon_ipc::handle_request(
        state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.into(),
            request_id: "group-query".into(),
            caller,
            call: DaemonIpcCall::Query {
                method: "local.peerVisibility.resolveGroup".into(),
                params,
            },
        },
    )
    .await
}
async fn read(state: &AppState, group: &str) -> Value {
    let response = query(
        state,
        "boot-token",
        Some(operator()),
        json!({"group":group}),
    )
    .await;
    assert!(response.error.is_none(), "{response:?}");
    response.result.unwrap()
}

#[tokio::test]
async fn reads_current_exact_admin_groups_across_projects_without_name_authority() {
    let state = fixture().await;
    assert_eq!(
        read(&state, "missing").await,
        json!({"exists":false,"agentIds":[]})
    );
    state
        .store
        .conn
        .execute(
            "INSERT INTO agent_groups(project,group_name,created_at) VALUES('default','empty',1)",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        read(&state, "empty").await,
        json!({"exists":true,"agentIds":[]})
    );
    for (project, id, name) in [
        ("p1", "a_b", "old-name"),
        ("p2", "a_a", "another-name"),
        ("p2", "a_b", "renamed"),
    ] {
        AgentGroups::new(&state.store)
            .assign(project, "team", &AgentId(id.into()), name)
            .await
            .unwrap();
    }
    assert_eq!(
        read(&state, "team").await,
        json!({"exists":true,"agentIds":["a_a","a_b"]})
    );
    assert_eq!(
        read(&state, "Team").await,
        json!({"exists":false,"agentIds":[]})
    );
    state
        .store
        .conn
        .execute("DELETE FROM agent_group_members WHERE agent_id='a_a'", ())
        .await
        .unwrap();
    assert_eq!(
        read(&state, "team").await,
        json!({"exists":true,"agentIds":["a_b"]})
    );
    assert_eq!(
        AgentGroups::new(&state.store)
            .members_any_project("team")
            .await
            .unwrap()[0]
            .0
             .0,
        "a_b"
    );
}

#[tokio::test]
async fn rejects_bad_token_agent_peer_cookie_and_missing_operator_evidence() {
    let state = fixture().await;
    for (token, caller) in [
        ("stale", Some(operator())),
        ("boot-token", None),
        (
            "boot-token",
            Some(DaemonIpcCaller {
                kind: Kind::Agent,
                client_key: Some("agent-key".into()),
                ..operator()
            }),
        ),
        (
            "boot-token",
            Some(DaemonIpcCaller {
                locality: Locality::Trusted,
                principal_id: Some("peer:remote:user".into()),
                ..operator()
            }),
        ),
        (
            "boot-token",
            Some(DaemonIpcCaller {
                session_id: Some("cookie-session".into()),
                ..operator()
            }),
        ),
        (
            "boot-token",
            Some(DaemonIpcCaller {
                agent_id: Some("a_agent".into()),
                ..operator()
            }),
        ),
        (
            "boot-token",
            Some(DaemonIpcCaller {
                tier: Tier::Agent,
                ..operator()
            }),
        ),
    ] {
        let response = query(&state, token, caller, json!({"group":"team"})).await;
        assert!(response.result.is_none());
        assert_eq!(response.error.unwrap().code, codes::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn closes_params_and_bounds_group_and_member_output_without_truncation() {
    let state = fixture().await;
    for params in [
        json!({}),
        json!({"group":1}),
        json!({"group":""}),
        json!({"group":"  "}),
        json!({"group":"x".repeat(129)}),
        json!({"group":"x\ny"}),
        json!({"group":"team","project":"p1"}),
    ] {
        let response = query(&state, "boot-token", Some(operator()), params).await;
        assert!(response.result.is_none());
        assert_eq!(response.error.unwrap().code, codes::INVALID_PARAMS);
    }
    state
        .store
        .conn
        .execute_batch(
            "INSERT INTO agent_groups(project,group_name,created_at) VALUES('p','large',1);
      WITH RECURSIVE members(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM members WHERE n<512)
      INSERT INTO agent_group_members(project,group_name,agent_id,agent_name,assigned_at)
      SELECT 'p','large','a_'||n,'ignored',1 FROM members;",
        )
        .await
        .unwrap();
    assert_eq!(
        read(&state, "large").await["agentIds"]
            .as_array()
            .unwrap()
            .len(),
        512
    );
    AgentGroups::new(&state.store)
        .assign("p", "large", &AgentId("a_overflow".into()), "ignored")
        .await
        .unwrap();
    let response = query(
        &state,
        "boot-token",
        Some(operator()),
        json!({"group":"large"}),
    )
    .await;
    assert!(response.result.is_none());
    assert_eq!(response.error.unwrap().code, codes::INVALID_PARAMS);
}

#[tokio::test]
async fn split_store_query_waits_for_transport_group_writer_and_reads_committed_members() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = DaemonStore::open(dir.path().join("identity.db").to_str().unwrap())
        .await
        .unwrap();
    let state = state(Arc::new(daemon.compatibility_store())).await;
    let writer = state
        .store
        .begin_write_txn("visibility-group-test")
        .await
        .unwrap();
    let pending = query(
        &state,
        "boot-token",
        Some(operator()),
        json!({"group":"team"}),
    );
    tokio::pin!(pending);
    std::future::poll_fn(|cx| match pending.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(response) => panic!("bypassed group writer: {response:?}"),
    })
    .await;
    writer
        .execute(
            "INSERT INTO agent_groups(project,group_name,created_at) VALUES('p','team',1)",
            (),
        )
        .await
        .unwrap();
    writer.execute("INSERT INTO agent_group_members(project,group_name,agent_id,agent_name,assigned_at) VALUES('p','team','a_current','old-name',1)",()).await.unwrap();
    writer.commit().await.unwrap();
    let response = pending.await;
    assert!(response.error.is_none(), "{response:?}");
    assert_eq!(
        response.result.unwrap(),
        json!({"exists":true,"agentIds":["a_current"]})
    );
    state.teardown_owned_transports_for_shutdown().await;
}
