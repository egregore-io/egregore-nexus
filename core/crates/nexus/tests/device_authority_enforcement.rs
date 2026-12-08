#![recursion_limit = "256"]

use std::sync::Arc;

use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::{now, Config};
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
        name: Some("Earl Phone".into()),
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
            "label": "Earl Phone",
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
    assert_eq!(row.status, "done", "expected done, error={:?}", row.error_json);
    assert_eq!(row.caller_tier.as_deref(), Some("agent"));
    assert_eq!(row.caller_principal_id.as_deref(), Some("device:dev_iphone"));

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
    assert_eq!(msg_row.get::<String>(0).unwrap(), "Earl Phone");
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

#[tokio::test]
async fn queued_revoke_before_effect_refuses_execution_with_zero_messages() {
    let state = test_state().await;
    let (target_agent_id, _) = register_target_agent(&state, "nova", "ck_nova_2").await;

    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": true, "policyRevision": 1 }),
    )
    .await;
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_revoke",
            "label": "Phone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": { "agentIds": [target_agent_id.clone()] },
        }),
    )
    .await;

    let enq = ipc_enqueue(
        &state,
        Some(device_caller("dev_revoke", "dvs_rev_1", 1, 1, 1)),
        "cmd_revoked",
        "message.post.send",
        json!({
            "to": { "verb": "dm", "name": "nova", "agentId": target_agent_id },
            "body": "should not deliver after revoke",
        }),
    )
    .await;
    assert!(enq.error.is_none(), "{enq:?}");

    let revoke_res = ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_revoke",
            "label": "Phone",
            "status": "revoked",
            "keyEpoch": 1,
            "grantRevision": 2,
            "scopes": ["read", "message"],
            "resources": { "agentIds": [target_agent_id] },
        }),
    )
    .await;
    assert!(revoke_res.error.is_none(), "{revoke_res:?}");

    assert!(command_worker::process_next(&state).await.unwrap());

    let row = CommandIntents::new(&state.store)
        .get("cmd_revoked")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "error");
    let err = row.error_json.unwrap();
    assert!(err.contains("device_revoked"), "unexpected error: {err}");
    assert_eq!(message_count(&state.store).await, 0);
}

#[tokio::test]
async fn queued_remote_access_off_refuses_execution_with_zero_messages() {
    let state = test_state().await;
    let (target_agent_id, _) = register_target_agent(&state, "nova", "ck_nova_3").await;

    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": true, "policyRevision": 1 }),
    )
    .await;
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_off",
            "label": "Phone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": { "agentIds": [target_agent_id.clone()] },
        }),
    )
    .await;

    let enq = ipc_enqueue(
        &state,
        Some(device_caller("dev_off", "dvs_off_1", 1, 1, 1)),
        "cmd_off",
        "message.post.send",
        json!({
            "to": { "verb": "dm", "name": "nova", "agentId": target_agent_id },
            "body": "should not deliver when remote access off",
        }),
    )
    .await;
    assert!(enq.error.is_none(), "{enq:?}");

    let off_res = ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": false, "policyRevision": 2 }),
    )
    .await;
    assert!(off_res.error.is_none(), "{off_res:?}");

    assert!(command_worker::process_next(&state).await.unwrap());

    let row = CommandIntents::new(&state.store)
        .get("cmd_off")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "error");
    let err = row.error_json.unwrap();
    assert!(
        err.contains("remote_access_disabled"),
        "unexpected error: {err}"
    );
    assert_eq!(message_count(&state.store).await, 0);
}

#[tokio::test]
async fn queued_grant_removal_refuses_execution_with_zero_messages() {
    let state = test_state().await;
    let (target_agent_id, _) = register_target_agent(&state, "nova", "ck_nova_4").await;

    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": true, "policyRevision": 1 }),
    )
    .await;
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_grant",
            "label": "Phone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": { "agentIds": [target_agent_id.clone()] },
        }),
    )
    .await;

    let enq = ipc_enqueue(
        &state,
        Some(device_caller("dev_grant", "dvs_grant_1", 1, 1, 1)),
        "cmd_grant_removed",
        "message.post.send",
        json!({
            "to": { "verb": "dm", "name": "nova", "agentId": target_agent_id },
            "body": "should not deliver after grant removal",
        }),
    )
    .await;
    assert!(enq.error.is_none(), "{enq:?}");

    let update_res = ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_grant",
            "label": "Phone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 2,
            "scopes": ["read"],
            "resources": { "agentIds": [] },
        }),
    )
    .await;
    assert!(update_res.error.is_none(), "{update_res:?}");

    assert!(command_worker::process_next(&state).await.unwrap());

    let row = CommandIntents::new(&state.store)
        .get("cmd_grant_removed")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "error");
    let err = row.error_json.unwrap();
    assert!(
        err.contains("grant_revision_mismatch"),
        "unexpected error: {err}"
    );
    assert_eq!(message_count(&state.store).await, 0);
}

#[tokio::test]
async fn r4_action_resource_and_privilege_escalation_enforced_in_core() {
    let state = test_state().await;
    let (target_agent_id, target_session_id) =
        register_target_agent(&state, "nova", "ck_nova_5").await;
    let (other_agent_id, _) = register_target_agent(&state, "orion", "ck_orion_5").await;

    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": true, "policyRevision": 1 }),
    )
    .await;

    // 1. Message-only device cannot invoke harness.prompt or harness.steer
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_r4",
            "label": "Phone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": { "agentIds": [target_agent_id.clone()] },
        }),
    )
    .await;

    for kind in ["harness.prompt", "harness.steer"] {
        let res = ipc_enqueue(
            &state,
            Some(device_caller("dev_r4", "dvs_r4", 1, 1, 1)),
            &format!("cmd_{kind}"),
            kind,
            json!({
                "name": "nova",
                "agentId": target_agent_id,
                "expectedSessionId": target_session_id,
                "text": "direct prompt bypass",
            }),
        )
        .await;
        let err = res.error.expect("direct harness input must be rejected");
        assert_eq!(err.code, codes::FORBIDDEN);
        assert!(
            err.message.contains("direct_harness_input_forbidden"),
            "{err:?}"
        );
    }

    // 2. Empty agentIds -> resource_not_granted (never means "all")
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_empty",
            "label": "Empty",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": { "agentIds": [] },
        }),
    )
    .await;
    let empty_res = ipc_enqueue(
        &state,
        Some(device_caller("dev_empty", "dvs_empty", 1, 1, 1)),
        "cmd_empty",
        "message.post.send",
        json!({
            "to": { "verb": "dm", "name": "nova", "agentId": target_agent_id },
            "body": "hi",
        }),
    )
    .await;
    let err = empty_res.error.expect("empty agentIds must reject");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(err.message.contains("resource_not_granted"), "{err:?}");

    // 3. Explicit denyAgentIds always wins over agentIds
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_deny",
            "label": "DenyWins",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "message"],
            "resources": {
                "agentIds": [target_agent_id.clone(), other_agent_id.clone()],
                "denyAgentIds": [target_agent_id.clone()],
            },
        }),
    )
    .await;
    let deny_res = ipc_enqueue(
        &state,
        Some(device_caller("dev_deny", "dvs_deny", 1, 1, 1)),
        "cmd_deny",
        "message.post.send",
        json!({
            "to": { "verb": "dm", "name": "nova", "agentId": target_agent_id },
            "body": "hi",
        }),
    )
    .await;
    let err = deny_res.error.expect("denyAgentIds must win");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(err.message.contains("resource_not_granted"), "{err:?}");

    // 4. Non-local-operator / device caller trying to syncPolicy or spoof Tier::Admin -> FORBIDDEN
    let sync_as_device = ipc_query(
        &state,
        Some(device_caller("dev_r4", "dvs_r4", 1, 1, 1)),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": false, "policyRevision": 2 }),
    )
    .await;
    assert_eq!(sync_as_device.error.as_ref().unwrap().code, codes::FORBIDDEN);

    let mut spoofed_admin = device_caller("dev_r4", "dvs_r4", 1, 1, 1);
    spoofed_admin.tier = Tier::Admin;
    let spoof_res = ipc_enqueue(
        &state,
        Some(spoofed_admin),
        "cmd_spoof_admin",
        "message.post.send",
        json!({
            "to": { "verb": "dm", "name": "nova", "agentId": target_agent_id },
            "body": "spoof",
        }),
    )
    .await;
    let err = spoof_res.error.expect("Tier::Admin device caller must be rejected");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(
        err.message.contains("device_admin_tier_forbidden"),
        "{err:?}"
    );

    let sync_spoof_admin = ipc_query(
        &state,
        Some(DaemonIpcCaller {
            name: Some("rogue".into()),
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
            device_authority: Some(DeviceCallerAuthority {
                device_id: "dev_r4".into(),
                session_id: "dvs_r4".into(),
                key_epoch: 1,
                policy_revision: 1,
                grant_revision: 1,
                operation_id: None,
            }),
        }),
        "local.deviceAuthority.syncPolicy",
        json!({ "enabled": false, "policyRevision": 2 }),
    )
    .await;
    assert_eq!(
        sync_spoof_admin.error.as_ref().unwrap().code,
        codes::FORBIDDEN
    );

    // 5. Operate action, expired TTL, and ACP permission-approval refusal
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_op",
            "label": "OpPhone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "operate"],
            "resources": {
                "agentIds": [target_agent_id.clone()],
                "operateActions": ["stop"],
            },
            "operateExpiresAt": now() + 60_000,
        }),
    )
    .await;

    let acp_perm = ipc_query(
        &state,
        Some(device_caller("dev_op", "dvs_op", 1, 1, 1)),
        "agent.acp.call",
        json!({
            "agentId": target_agent_id,
            "expectedSessionId": target_session_id,
            "method": "session/request_permission/respond",
            "params": { "sessionId": target_session_id },
        }),
    )
    .await;
    let err = acp_perm
        .error
        .expect("remote permission approval must be forbidden");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(
        err.message.contains("remote_permission_approval_disabled"),
        "{err:?}"
    );

    let resume_denied = ipc_enqueue(
        &state,
        Some(device_caller("dev_op", "dvs_op", 1, 1, 1)),
        "cmd_resume_denied",
        "harness.revive",
        json!({
            "agentId": target_agent_id,
            "sessionId": target_session_id,
        }),
    )
    .await;
    let err = resume_denied
        .error
        .expect("missing resume operate action must be rejected");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(
        err.message.contains("operate_action_not_granted"),
        "{err:?}"
    );

    // Expired operate TTL -> operate_expired
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_op",
            "label": "OpPhone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 2,
            "scopes": ["read", "operate"],
            "resources": {
                "agentIds": [target_agent_id.clone()],
                "operateActions": ["stop"],
            },
            "operateExpiresAt": now() - 1_000,
        }),
    )
    .await;
    let expired_res = ipc_enqueue(
        &state,
        Some(device_caller("dev_op", "dvs_op", 1, 1, 2)),
        "cmd_expired_op",
        "harness.interrupt",
        json!({
            "agentId": target_agent_id,
            "name": "nova",
            "expectedSessionId": target_session_id,
        }),
    )
    .await;
    let err = expired_res.error.expect("expired operate TTL must reject");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(err.message.contains("operate_expired"), "{err:?}");

    // 6. R4 strict operate action enforcement: stop-only device allows interrupt/cancel/session-cancel,
    //    refuses set_config_option / set_mode / set_model / queued model switch / unknown action with FORBIDDEN,
    //    and scoped resume/launch positives pass authority.
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_stop_only",
            "label": "StopOnlyPhone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "operate"],
            "resources": {
                "agentIds": [target_agent_id.clone()],
                "operateActions": ["stop"],
            },
            "operateExpiresAt": now() + 60_000,
        }),
    )
    .await;

    let interrupt_ok = ipc_enqueue(
        &state,
        Some(device_caller("dev_stop_only", "dvs_stop_1", 1, 1, 1)),
        "cmd_stop_interrupt_ok",
        "harness.interrupt",
        json!({
            "agentId": target_agent_id,
            "name": "nova",
            "expectedSessionId": target_session_id,
        }),
    )
    .await;
    assert!(interrupt_ok.error.is_none(), "stop-only interrupt must pass: {interrupt_ok:?}");

    let cancel_queue_ok = ipc_query(
        &state,
        Some(device_caller("dev_stop_only", "dvs_stop_1", 1, 1, 1)),
        "local.sessionQueue.mutate",
        json!({
            "project": "default",
            "now": now(),
            "request": {
                "action": "cancel",
                "agentId": target_agent_id,
                "expectedSessionId": target_session_id,
                "commandId": "cmd_nonexistent",
                "expectedRevision": 1,
                "clientMutationId": "cm_stop_ok",
            }
        }),
    )
    .await;
    if let Some(err) = &cancel_queue_ok.error {
        assert_ne!(
            err.code,
            codes::FORBIDDEN,
            "stop-only queue cancel must pass authority: {cancel_queue_ok:?}"
        );
    }

    let session_cancel_ok = ipc_query(
        &state,
        Some(device_caller("dev_stop_only", "dvs_stop_1", 1, 1, 1)),
        "agent.acp.call",
        json!({
            "agentId": target_agent_id,
            "expectedSessionId": target_session_id,
            "method": "session/cancel",
            "params": { "sessionId": target_session_id },
        }),
    )
    .await;
    if let Some(err) = &session_cancel_ok.error {
        assert_ne!(
            err.code,
            codes::FORBIDDEN,
            "stop-only session/cancel must pass authority: {session_cancel_ok:?}"
        );
    }

    for undeclared_acp in [
        "session/set_config_option",
        "session/set_mode",
        "session/set_model",
        nexus_contracts::headed_models::QUEUE_MODEL_SWITCH,
        "session/unknown_action",
    ] {
        let denied = ipc_query(
            &state,
            Some(device_caller("dev_stop_only", "dvs_stop_1", 1, 1, 1)),
            "agent.acp.call",
            json!({
                "agentId": target_agent_id,
                "expectedSessionId": target_session_id,
                "method": undeclared_acp,
                "params": { "sessionId": target_session_id },
            }),
        )
        .await;
        let err = denied
            .error
            .unwrap_or_else(|| panic!("expected FORBIDDEN for {undeclared_acp}"));
        assert_eq!(err.code, codes::FORBIDDEN, "{undeclared_acp}: {err:?}");
        assert!(
            err.message.contains("operate_action_not_granted"),
            "{undeclared_acp}: {err:?}"
        );
    }

    let launch_denied = ipc_enqueue(
        &state,
        Some(device_caller("dev_stop_only", "dvs_stop_1", 1, 1, 1)),
        "cmd_stop_only_launch_denied",
        "harness.launch",
        json!({
            "agentId": target_agent_id,
            "name": "nova",
        }),
    )
    .await;
    let err = launch_denied
        .error
        .expect("stop-only device must be refused harness.launch");
    assert_eq!(err.code, codes::FORBIDDEN);
    assert!(err.message.contains("operate_action_not_granted"), "{err:?}");

    // Scoped resume and launch positives pass authority when explicitly granted.
    ipc_query(
        &state,
        Some(local_operator()),
        "local.deviceAuthority.syncDevice",
        json!({
            "deviceId": "dev_resume_launch",
            "label": "ResumeLaunchPhone",
            "status": "active",
            "keyEpoch": 1,
            "grantRevision": 1,
            "scopes": ["read", "operate"],
            "resources": {
                "agentIds": [target_agent_id.clone()],
                "operateActions": ["resume", "launch"],
            },
            "operateExpiresAt": now() + 60_000,
        }),
    )
    .await;

    let resume_ok = ipc_enqueue(
        &state,
        Some(device_caller("dev_resume_launch", "dvs_rl_1", 1, 1, 1)),
        "cmd_resume_ok",
        "harness.revive",
        json!({
            "agentId": target_agent_id,
            "sessionId": target_session_id,
        }),
    )
    .await;
    assert!(resume_ok.error.is_none(), "scoped resume must pass: {resume_ok:?}");

    let launch_ok = ipc_enqueue(
        &state,
        Some(device_caller("dev_resume_launch", "dvs_rl_1", 1, 1, 1)),
        "cmd_launch_ok",
        "harness.launch",
        json!({
            "agentId": target_agent_id,
            "name": "nova",
        }),
    )
    .await;
    assert!(launch_ok.error.is_none(), "scoped launch must pass: {launch_ok:?}");

    assert_eq!(message_count(&state.store).await, 0);
}
