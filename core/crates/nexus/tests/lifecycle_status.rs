//! T-795: the Gateway reads operator lifecycle command status through `local.lifecycle.status`.
//! Production daemons run on the split identity/transport store, where `local.store.read` is
//! refused, so the status read must work there and expose only the three lifecycle kinds.

use std::sync::Arc;

use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::{CommandIntents, NewCommandIntent};
use nexus_store::DaemonStore;
use serde_json::json;

async fn split_store_state(dir: &std::path::Path) -> AppState {
    let stores = DaemonStore::open(dir.join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let store = Arc::new(stores.compatibility_store());
    assert!(store.has_split_authority(), "production store shape");
    let state = AppState::wire_pty(store, &Config::default())
        .with_nexus_home(dir.to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn caller(kind: Kind, session: &str, agent: Option<&str>) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
        project: "default".into(),
        session_id: Some(session.into()),
        runtime_id: Some(session.into()),
        agent_id: agent.map(Into::into),
        client_key: agent.map(|_| "nexus_ck_agent".into()),
        kind,
        locality: Locality::Local,
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn query(caller: DaemonIpcCaller, method: &str, params: serde_json::Value) -> DaemonIpcRequest {
    DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: "test-token".into(),
        request_id: "req-1".into(),
        caller: Some(caller),
        call: DaemonIpcCall::Query {
            method: method.into(),
            params,
        },
    }
}

async fn insert(state: &AppState, command_id: &str, kind: &str, session: &str) {
    CommandIntents::new(&state.store)
        .insert_pending(NewCommandIntent {
            command_id: command_id.into(),
            kind: kind.into(),
            project: "default".into(),
            caller_name: "operator".into(),
            caller_session_id: Some("local-operator".into()),
            caller_agent_id: None,
            caller_runtime_id: Some("local-operator".into()),
            caller_client_key: None,
            caller_principal_id: None,
            caller_kind: Some("human".into()),
            caller_tier: Some("admin".into()),
            idempotency_key: None,
            request_json: json!({ "sessionId": session }).to_string(),
            created_at: 1,
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn lifecycle_status_reads_exact_lifecycle_commands_on_the_split_store() {
    let dir = tempfile::tempdir().unwrap();
    let state = split_store_state(dir.path()).await;
    let operator = caller(Kind::Human, "local-operator", None);
    insert(&state, "cmd_stop", "harness.stop", "s_ben").await;
    insert(&state, "cmd_restart", "harness.restart", "s_ben").await;
    insert(&state, "cmd_resume", "harness.revive", "s_ben").await;
    insert(&state, "cmd_prompt", "harness.prompt", "s_ben").await;

    // The generic store read is refused on the production store shape.
    let generic = daemon_ipc::handle_request(
        &state,
        "test-token",
        query(
            operator.clone(),
            "local.store.read",
            json!({ "sql": "SELECT 1", "args": [] }),
        ),
    )
    .await;
    assert_eq!(generic.error.map(|e| e.code), Some(codes::METHOD_NOT_FOUND));

    for (id, kind) in [
        ("cmd_stop", "harness.stop"),
        ("cmd_restart", "harness.restart"),
        ("cmd_resume", "harness.revive"),
    ] {
        let resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            query(
                operator.clone(),
                "local.lifecycle.status",
                json!({ "commandId": id }),
            ),
        )
        .await;
        assert!(resp.error.is_none(), "{id}: {:?}", resp.error);
        let command = &resp.result.unwrap()["command"];
        assert_eq!(command["commandId"], id);
        assert_eq!(command["kind"], kind);
        assert_eq!(command["status"], "pending");
        assert_eq!(command["sessionId"], "s_ben");
    }

    for id in ["cmd_prompt", "cmd_missing"] {
        let resp = daemon_ipc::handle_request(
            &state,
            "test-token",
            query(
                operator.clone(),
                "local.lifecycle.status",
                json!({ "commandId": id }),
            ),
        )
        .await;
        assert_eq!(
            resp.result.unwrap()["command"],
            serde_json::Value::Null,
            "{id}"
        );
    }

    let bad = daemon_ipc::handle_request(
        &state,
        "test-token",
        query(
            operator,
            "local.lifecycle.status",
            json!({ "commandId": "" }),
        ),
    )
    .await;
    assert_eq!(bad.error.map(|e| e.code), Some(codes::INVALID_PARAMS));

    let agent = daemon_ipc::handle_request(
        &state,
        "test-token",
        query(
            caller(Kind::Agent, "s_agent", Some("a_agent")),
            "local.lifecycle.status",
            json!({ "commandId": "cmd_stop" }),
        ),
    )
    .await;
    assert_eq!(agent.error.map(|e| e.code), Some(codes::UNAUTHORIZED));
}
