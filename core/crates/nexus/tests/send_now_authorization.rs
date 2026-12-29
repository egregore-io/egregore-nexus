//! T-539: send_now presses a harness key in an agent's terminal; only the verified local operator may use it.
use std::sync::Arc;

use nexus::daemon::{routing::route_request, AppState};
use nexus_common::Config;
use nexus_contracts::{Caller, SessionId, Tier};
use nexus_store::Store;

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    AppState::wire(store, &Config::default())
}

fn caller(session: &str, tier: Tier) -> Caller {
    Caller {
        session: SessionId(session.into()),
        agent_id: None,
        name: "x".into(),
        project: "default".into(),
        tier,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn send_now() -> nexus_contracts::rpc::Request {
    nexus_contracts::rpc::Request {
        jsonrpc: "2.0".into(),
        id: None,
        method: "send_now".into(),
        params: Some(
            serde_json::json!({ "name": "osprey", "expectedSessionId": "s_osprey", "agentId": "a_osprey" }),
        ),
    }
}

fn is_unauthorized(resp: &nexus_contracts::rpc::Response) -> bool {
    resp.error
        .as_ref()
        .is_some_and(|e| e.message.contains("operator control"))
}

#[tokio::test]
async fn agents_and_non_operator_admins_cannot_send_now() {
    let state = test_state().await;
    for c in [
        caller("s_agent", Tier::Agent),
        caller("s_admin_agent", Tier::Admin),
    ] {
        let resp = route_request(&state, Some(c), send_now()).await;
        assert!(is_unauthorized(&resp), "{resp:?}");
    }
    let resp = route_request(&state, None, send_now()).await;
    assert!(resp.error.is_some());
}

#[tokio::test]
async fn the_local_operator_passes_the_authorization_check() {
    let state = test_state().await;
    let resp = route_request(
        &state,
        Some(caller("local-operator", Tier::Admin)),
        send_now(),
    )
    .await;
    // The target does not exist here, so it fails later — but never on authorization.
    assert!(!is_unauthorized(&resp), "{resp:?}");
}
