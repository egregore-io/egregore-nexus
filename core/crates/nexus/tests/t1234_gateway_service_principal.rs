//! T-1234 (ACL, Earl: "we should always be able to tell what type of thing is trying to access
//! us"). The Gateway's own background calls reach the daemon as an explicit gateway service
//! principal (kind app, session `gateway-service`), not as the human local operator. The daemon
//! admits it only for the Gateway-internal methods; it never passes a human or operator check.

use std::sync::Arc;

use nexus::daemon::{daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, Kind, Locality, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::Store;
use serde_json::json;

const UNAUTHORIZED: i32 = -32001;
const FORBIDDEN: i32 = -32015;

async fn state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn gateway_service() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Nexus Gateway".into()),
        project: "default".into(),
        session_id: Some("gateway-service".into()),
        runtime_id: Some("gateway-service".into()),
        agent_id: None,
        client_key: None,
        kind: Kind::App,
        locality: Locality::Local,
        access: Some("gateway".into()),
        principal_id: Some("gateway".into()),
        tier: Tier::Admin,
        device_authority: None,
    }
}

async fn query(state: &AppState, method: &str, params: serde_json::Value) -> Option<i32> {
    let response = daemon_ipc::handle_request(
        state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: format!("t1234-{method}"),
            caller: Some(gateway_service()),
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
    )
    .await;
    response.error.map(|e| e.code)
}

fn refused(code: Option<i32>) -> bool {
    matches!(code, Some(UNAUTHORIZED) | Some(FORBIDDEN))
}

#[tokio::test]
async fn t1234_gateway_service_reaches_gateway_internal_methods() {
    let state = state().await;
    for (method, params) in [
        ("local.runtime.subagents", json!({})),
        ("local.daemon.agentAvatarCapability", json!({})),
        ("local.daemon.storeStatus", json!({})),
        (
            "local.store.export",
            json!({"kind": "identities", "limit": 1}),
        ),
        ("local.deviceAuthority.getState", json!({})),
        ("source.list", serde_json::Value::Null),
    ] {
        let code = query(&state, method, params).await;
        assert!(
            !refused(code),
            "{method}: the Gateway service was refused ({code:?})"
        );
    }
}

#[tokio::test]
async fn t1234_gateway_service_is_never_the_operator() {
    let state = state().await;
    for (method, params) in [
        ("send_now", json!({"name": "a_target"})),
        ("local.settings.agentMemory.get", json!({})),
        ("local.lifecycle.status", json!({"commandId": "cmd_1"})),
        ("local.daemon.shutdown", json!({"processId": 1})),
        ("local.system.list", json!({})),
        (
            "local.gateway.deliveryMode.set",
            json!({"mode": "best_effort"}),
        ),
        ("agents.update", json!({"agent": "a_target", "patch": {}})),
    ] {
        let code = query(&state, method, params).await;
        assert!(
            refused(code),
            "{method}: the Gateway service was admitted ({code:?})"
        );
    }
}
