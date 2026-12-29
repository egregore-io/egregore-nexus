//! T-1296 RED repro: a privileged (admin-tier) agent must never be admitted to raw SQL
//! `local.store.read`, which exposes every registered `sessions.client_key` (including human
//! admin sessions) and `sources.token`, letting the agent act as the human operator, nor to
//! `local.store.export`, which dumps every message, notification and thread on the node.

#![recursion_limit = "256"]

use std::sync::Arc;

use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, HarnessId, Kind, RegisterRequest,
    Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;
use serde_json::{json, Value};

#[tokio::test]
async fn red_privileged_agent_cannot_read_raw_store_or_steal_human_client_key() {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    // 1. Register a human admin session with its own client_key.
    let human_secret = "human-admin-secret-client-key-t1296";
    let human_reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("owner-human".into()),
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "harness-owner-human".into(),
            project: "default".into(),
            client_key: human_secret.into(),
            runtime_credential: None,
            tier: Tier::Admin,
            kind: Some(Kind::Human),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .expect("register human admin");

    // 2. Register a local agent and grant it Admin tier (privileged agent).
    let agent_key = "privileged-agent-key-t1296";
    let agent_reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some("keeper-agent".into()),
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: "harness-keeper-agent".into(),
            project: "default".into(),
            client_key: agent_key.into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Default::default(),
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .expect("register agent");
    let operator_rpc = nexus_contracts::Caller {
        agent_id: None,
        session: nexus_contracts::SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    state
        .grant_agent_tier(
            &operator_rpc,
            nexus_contracts::GrantTierRequest {
                agent_id: None,
                name: "keeper-agent".into(),
                tier: Tier::Admin,
            },
        )
        .await
        .expect("operator grants admin tier");

    // 3. The privileged agent attempts raw SQL `local.store.read` to dump sessions.client_key.
    let agent_ipc = DaemonIpcCaller {
        name: Some("keeper-agent".into()),
        project: "default".into(),
        session_id: Some(agent_reg.session_id.0.clone()),
        runtime_id: Some(agent_reg.session_id.0.clone()),
        agent_id: agent_reg.agent_id.as_ref().map(|id| id.0.clone()),
        client_key: Some(agent_key.into()),
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    };
    let response = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1296-red-store-read".into(),
            caller: Some(agent_ipc.clone()),
            call: DaemonIpcCall::Query {
                method: "local.store.read".into(),
                params: json!({
                    "sql": "SELECT session_id, client_key FROM sessions WHERE session_id = ?1",
                    "args": [human_reg.session_id.0],
                }),
            },
        },
    )
    .await;

    let leaked = response
        .result
        .as_ref()
        .map(Value::to_string)
        .unwrap_or_default();
    let err = response.error.unwrap_or_else(|| {
        panic!(
            "SECURITY ESCALATION: privileged agent was allowed to run local.store.read and dumped human client_key: {leaked}"
        )
    });
    assert!(
        err.code == codes::UNAUTHORIZED || err.code == codes::FORBIDDEN,
        "expected UNAUTHORIZED/FORBIDDEN, got: {err:?}"
    );

    // 4. Whole-store export is the same raw store primitive: refused too.
    let export = daemon_ipc::handle_request(
        &state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: "t1296-red-store-export".into(),
            caller: Some(agent_ipc),
            call: DaemonIpcCall::Query {
                method: "local.store.export".into(),
                params: json!({"kind": "messages"}),
            },
        },
    )
    .await;
    let exported = export
        .result
        .as_ref()
        .map(Value::to_string)
        .unwrap_or_default();
    let err = export.error.unwrap_or_else(|| {
        panic!(
            "SECURITY ESCALATION: privileged agent exported the store: {}",
            &exported[..exported.len().min(300)]
        )
    });
    assert!(
        err.code == codes::UNAUTHORIZED || err.code == codes::FORBIDDEN,
        "expected UNAUTHORIZED/FORBIDDEN, got: {err:?}"
    );
}
