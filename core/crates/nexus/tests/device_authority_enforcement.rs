#![recursion_limit = "256"]

use std::sync::Arc;

use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::Config;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DeviceCallerAuthority, HarnessId,
    Kind, Locality, RegisterRequest, SendRequest, SendTarget, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::CommandIntents;
use nexus_store::Store;
use serde_json::json;

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn local_operator() -> DaemonIpcCaller {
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

fn device_caller(
    device_id: &str,
    session_id: &str,
    key_epoch: i64,
    policy_revision: i64,
    grant_revision: i64,
) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Owner Phone".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        runtime_id: Some(session_id.into()),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::External,
        access: Some("device".into()),
        principal_id: Some(format!("device:{device_id}")),
        tier: Tier::Agent,
        device_authority: Some(DeviceCallerAuthority {
            device_id: device_id.into(),
            session_id: session_id.into(),
            key_epoch,
            policy_revision,
            grant_revision,
            operation_id: Some("op_1".into()),
        }),
    }
}

async fn register_target_agent(state: &AppState, name: &str, client_key: &str) -> (String, String) {
    let reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(name.into()),
            harness: HarnessId::new("other").unwrap(),
            harness_session_id: format!("hs_{client_key}"),
            project: "default".into(),
            client_key: client_key.into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: None,
        })
        .await
        .unwrap();
    (reg.agent_id.unwrap().0, reg.session_id.0)
}

async fn ipc_query(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: serde_json::Value,
) -> nexus_contracts::DaemonIpcResponse {
    daemon_ipc::handle_request(
        state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: format!("req_{}", uuid::Uuid::new_v4()),
            caller,
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
    )
    .await
}

async fn ipc_enqueue(
    state: &AppState,
    caller: Option<DaemonIpcCaller>,
    command_id: &str,
    kind: &str,
    params: serde_json::Value,
) -> nexus_contracts::DaemonIpcResponse {
    daemon_ipc::handle_request(
        state,
        "boot-token",
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: "boot-token".into(),
            request_id: format!("req_{command_id}"),
            caller,
            call: DaemonIpcCall::Enqueue {
                command_id: command_id.into(),
                kind: kind.into(),
                params,
                idempotency_key: None,
                retry_failed: false,
            },
        },
    )
    .await
}

async fn message_count(store: &Store) -> i64 {
    let mut rows = store
        .conn
        .query("SELECT COUNT(*) FROM messages", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap()
}

#[tokio::test]
async fn real_dm_roundtrip_commits_with_non_admin_remote_human_attribution() {
    let state = test_state().await;
    let (target_agent_id, target_session_id) =
        register_target_agent(&state, "nova", "ck_nova_1").await;

    let sync_pol = ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": true, "policyRevision": 1 }),
    )
    .await;
    assert!(sync_pol.error.is_none(), "{sync_pol:?}");

    let sync_dev = ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_iphone",
            "label": "Owner Phone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": {
                "agentIds": [target_agent_id.clone()],
            },
        }),
    )
    .await;
    assert!(sync_dev.error.is_none(), "{sync_dev:?}");

    let send_params = serde_json::to_value(SendRequest {
        to: SendTarget::Dm {
            name: Some("nova".into()),
            agent_id: Some(nexus_contracts::AgentId(target_agent_id.clone())),
        },
        summary: Some("from phone".into()),
        body: "hello nova from remote device".into(),
        mention: vec![],
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    })
    .unwrap();

    let enq = ipc_enqueue(
        &state,
        Some(device_caller("dev_iphone", "dvs_sess_1", 1, 1, 1)),
        "cmd_dm_ok",
        "message.post.send",
        send_params,
    )
    .await;
    assert!(enq.error.is_none(), "expected IPC admission, got {enq:?}");

    assert!(command_worker::process_next(&state).await.unwrap());

    let row = CommandIntents::new(&state.store)
        .get("cmd_dm_ok")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.status, "done",
        "expected done, error={:?}",
        row.error_json
    );
    assert_eq!(row.caller_tier.as_deref(), Some("agent"));
    assert_eq!(
        row.caller_principal_id.as_deref(),
        Some("device:dev_iphone")
    );

    assert_eq!(message_count(&state.store).await, 1);

    let mut msg_rows = state
        .store
        .conn
        .query(
            "SELECT from_name, body, provenance, from_agent_id, to_agent_id, sender_session_id \
             FROM messages",
            (),
        )
        .await
        .unwrap();
    let msg_row = msg_rows.next().await.unwrap().unwrap();
    assert_eq!(msg_row.get::<String>(0).unwrap(), "Owner Phone");
    assert_eq!(
        msg_row.get::<String>(1).unwrap(),
        "hello nova from remote device"
    );
    let provenance_raw = msg_row.get::<String>(2).unwrap();
    let provenance: nexus_contracts::message::Provenance =
        serde_json::from_str(&provenance_raw).unwrap();
    assert_eq!(provenance.kind, Kind::Human);
    assert_eq!(provenance.locality, Locality::External);
    assert_eq!(provenance.access.as_deref(), Some("device"));
    assert!(msg_row.get::<Option<String>>(3).unwrap().is_none());
    assert_eq!(
        msg_row.get::<Option<String>>(4).unwrap().as_deref(),
        Some(target_agent_id.as_str())
    );
    assert_eq!(
        msg_row.get::<Option<String>>(5).unwrap().as_deref(),
        Some("dvs_sess_1")
    );

    let mut flight_rows = state
        .store
        .conn
        .query(
            "SELECT recipient_session, recipient_agent_id FROM in_flight",
            (),
        )
        .await
        .unwrap();
    let flight_row = flight_rows.next().await.unwrap().unwrap();
    assert_eq!(flight_row.get::<String>(0).unwrap(), target_session_id);
    assert_eq!(flight_row.get::<String>(1).unwrap(), target_agent_id);
}

/// T-1084 Gateway boundary rule: outside device policy/ACL/revocation lives strictly in Gateway.
/// The daemon trusts the boot-token-authenticated local Gateway without re-checking device policy
/// tables, while still rejecting structurally malformed or admin-escalated device caller frames.
#[tokio::test]
async fn daemon_enforces_structural_device_caller_shape_and_trusts_gateway_policy_boundary() {
    let state = test_state().await;
    let (target_agent_id, _) = register_target_agent(&state, "nova", "ck_nova_boundary").await;

    let send_params = serde_json::to_value(SendRequest {
        to: SendTarget::Dm {
            name: Some("nova".into()),
            agent_id: Some(nexus_contracts::AgentId(target_agent_id)),
        },
        summary: None,
        body: "gateway-verified without daemon policy mirror".into(),
        mention: vec![],
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    })
    .unwrap();

    // 1. Valid structural device caller passes without any `remote_device_policy` DB sync.
    let ok_enq = ipc_enqueue(
        &state,
        Some(device_caller(
            "dev_unmirrored",
            "dvs_sess_boundary",
            1,
            1,
            1,
        )),
        "cmd_boundary_ok",
        "message.post.send",
        send_params.clone(),
    )
    .await;
    assert!(
        ok_enq.error.is_none(),
        "expected gateway-boundary admission, got {ok_enq:?}"
    );
    assert!(command_worker::process_next(&state).await.unwrap());
    assert_eq!(message_count(&state.store).await, 1);

    // 2. Structurally invalid or privilege-escalated device callers still fail closed with FORBIDDEN.
    let valid = device_caller("dev_bad", "dvs_sess_bad", 1, 1, 1);
    for (idx, bad) in [
        DaemonIpcCaller {
            tier: Tier::Admin,
            ..valid.clone()
        },
        DaemonIpcCaller {
            client_key: Some("ck_spoof".into()),
            ..valid.clone()
        },
        DaemonIpcCaller {
            agent_id: Some("a_spoof".into()),
            ..valid.clone()
        },
        DaemonIpcCaller {
            locality: Locality::Local,
            ..valid.clone()
        },
        DaemonIpcCaller {
            principal_id: Some("device:other".into()),
            ..valid.clone()
        },
        DaemonIpcCaller {
            session_id: Some("not_dvs".into()),
            runtime_id: Some("not_dvs".into()),
            device_authority: Some(DeviceCallerAuthority {
                device_id: "dev_bad".into(),
                session_id: "not_dvs".into(),
                key_epoch: 1,
                policy_revision: 1,
                grant_revision: 1,
                operation_id: None,
            }),
            ..valid.clone()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let res = ipc_enqueue(
            &state,
            Some(bad),
            &format!("cmd_bad_{idx}"),
            "message.post.send",
            send_params.clone(),
        )
        .await;
        let err = res.error.expect("malformed device caller must be rejected");
        assert_eq!(err.code, codes::FORBIDDEN, "case {idx}: {err:?}");
    }
}
