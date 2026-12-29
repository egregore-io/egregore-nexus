#![recursion_limit = "256"]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nexus::daemon::{command_worker, daemon_ipc, AppState};
use nexus_common::{now, Config};
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DeviceCallerAuthority, HarnessId,
    Kind, Locality, RegisterRequest, Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::DaemonState;
use nexus_store::Store;
use serde_json::{json, Value};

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

fn peer_caller(access: &str, link_namespace: &str, link_label: &str, sender: &str) -> DaemonIpcCaller {
    let identity = format!("peer:{link_namespace}:{sender}");
    DaemonIpcCaller {
        name: Some(format!("{sender}@{link_label}")),
        project: "default".into(),
        session_id: Some(identity.clone()),
        runtime_id: Some(identity.clone()),
        principal_id: Some(identity),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::Trusted,
        access: Some(access.into()),
        tier: Tier::Agent,
        device_authority: None,
    }
}

fn device_caller(device_id: &str, session_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Owner Phone".into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        runtime_id: Some(session_id.into()),
        principal_id: Some(format!("device:{device_id}")),
        agent_id: None,
        client_key: None,
        kind: Kind::Human,
        locality: Locality::External,
        access: Some("device".into()),
        tier: Tier::Agent,
        device_authority: Some(DeviceCallerAuthority {
            device_id: device_id.into(),
            session_id: session_id.into(),
            key_epoch: 1,
            policy_revision: 1,
            grant_revision: 1,
            operation_id: None,
        }),
    }
}

async fn register_agent(state: &AppState, name: &str, key: &str) -> (String, String) {
    let reg = state
        .identity
        .register(RegisterRequest {
            agent_id: None,
            name: Some(name.into()),
            harness: HarnessId::new("claude").unwrap(),
            harness_session_id: format!("h_{key}"),
            project: "default".into(),
            client_key: key.into(),
            runtime_credential: None,
            tier: Tier::Agent,
            kind: Some(Kind::Agent),
            locality: Locality::Local,
            access: None,
            role: None,
            cwd: Some("/tmp".into()),
        })
        .await
        .expect("register agent");
    (reg.agent_id.expect("agent id").0, reg.session_id.0)
}

async fn call_query(
    home: &Path,
    caller: DaemonIpcCaller,
    method: &str,
    params: Value,
) -> Result<Value, (i32, String)> {
    let resp = daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("req-{}", uuid::Uuid::new_v4()),
            caller: Some(caller),
            call: DaemonIpcCall::Query {
                method: method.into(),
                params,
            },
        },
        Duration::from_secs(5),
    )
    .await
    .expect("ipc transport");
    match (resp.result, resp.error) {
        (Some(result), None) => Ok(result),
        (_, Some(err)) => Err((err.code, err.message)),
        _ => panic!("empty daemon ipc response"),
    }
}

async fn call_command(
    home: &Path,
    caller: DaemonIpcCaller,
    kind: &str,
    params: Value,
) -> Result<Value, (i32, String)> {
    let resp = daemon_ipc::call_daemon_ipc(
        home,
        DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: String::new(),
            request_id: format!("req-{}", uuid::Uuid::new_v4()),
            caller: Some(caller),
            call: DaemonIpcCall::Command {
                command_id: format!("cmd_{}", uuid::Uuid::new_v4()),
                kind: kind.into(),
                params,
                idempotency_key: None,
            },
        },
        Duration::from_secs(5),
    )
    .await
    .expect("ipc transport");
    match (resp.result, resp.error) {
        (Some(result), None) => Ok(result),
        (_, Some(err)) => Err((err.code, err.message)),
        _ => panic!("empty daemon ipc response"),
    }
}

#[tokio::test]
async fn daemon_trusts_gateway_boundary_for_owner_peer_and_device_acp_queries() {
    let state = app_state().await;
    let home = tempfile::tempdir().unwrap();
    let ipc = spawn_daemon_ipc_with_boot_epoch(state.clone(), "boot-t1084-acp", home.path()).await;

    let (agent_id, session_id) = register_agent(&state, "alpha", "ck_alpha_parity").await;

    let owner = peer_caller("peer:owner", "lnk_owner_1", "desk", "owner");
    // Notice: NO remote_device_policy / remote_devices rows exist in nexus.db!
    // Under Owner's Gateway-boundary rule, Gateway owns all outside device auth/ACL;
    // the daemon only validates boot-token IPC + structural caller attribution.
    let device = device_caller("dev_phone_1", "dvs_session_1");

    for (label, caller) in [("owner_peer", owner.clone()), ("gateway_device", device.clone())] {
        let state_res = call_query(
            home.path(),
            caller.clone(),
            "agent.acp.state",
            json!({ "agentId": agent_id, "sessionId": session_id }),
        )
        .await;
        if let Err((code, msg)) = state_res {
            assert_ne!(
                code,
                codes::UNAUTHORIZED,
                "{label} must not be rejected with UNAUTHORIZED by daemon on agent.acp.state: {msg}"
            );
            assert_ne!(
                code,
                codes::FORBIDDEN,
                "{label} must not be rejected with FORBIDDEN by daemon on agent.acp.state: {msg}"
            );
        }
    }

    let owner_call = call_query(
        home.path(),
        owner,
        "agent.acp.call",
        json!({
            "agentId": agent_id,
            "sessionId": session_id,
            "method": "session/set_model",
            "params": { "modelId": "claude-sonnet-4-6" }
        }),
    )
    .await;
    if let Err((code, msg)) = owner_call {
        assert_ne!(
            code,
            codes::UNAUTHORIZED,
            "owner peer must be authorized for agent.acp.call, got ({code}): {msg}"
        );
        assert!(
            !msg.contains("authority_revoked"),
            "owner peer must pass check_requesting_principal, got: {msg}"
        );
    }

    // Malformed peer caller (bad identity shape) must still fail closed.
    let mut bad_peer = peer_caller("peer:owner", "lnk_owner_1", "desk", "owner");
    bad_peer.principal_id = Some("not-a-peer-id".into());
    let bad_res = call_query(
        home.path(),
        bad_peer,
        "agent.acp.state",
        json!({ "agentId": agent_id, "sessionId": session_id }),
    )
    .await
    .expect_err("malformed peer caller must be rejected");
    assert_eq!(bad_res.0, codes::UNAUTHORIZED);

    ipc.shutdown().await;
}

#[tokio::test]
async fn daemon_trusts_gateway_boundary_for_owner_peer_and_device_commands() {
    let state = app_state().await;
    let home = tempfile::tempdir().unwrap();
    let ipc = spawn_daemon_ipc_with_boot_epoch(state.clone(), "boot-t1084-cmd", home.path()).await;
    let worker = command_worker::spawn(state.clone());

    let (alpha_id, alpha_sid) = register_agent(&state, "alpha", "ck_alpha_cmd").await;
    let (bravo_id, _bravo_sid) = register_agent(&state, "bravo", "ck_bravo_cmd").await;

    let owner = peer_caller("peer:owner", "lnk_owner_2", "desk", "owner");
    let device = device_caller("dev_phone_2", "dvs_session_2");

    // 1. Gateway-verified device caller works without daemon-side remote_device_policy DB re-check.
    let dm = call_command(
        home.path(),
        device,
        command_kinds::message_post::SEND,
        json!({
            "to": { "verb": "dm", "agentId": alpha_id, "name": "alpha" },
            "body": "hello from gateway-verified device"
        }),
    )
    .await
    .expect("daemon must trust boot-token Gateway device caller without re-checking device DB");
    assert!(dm.get("messageId").and_then(Value::as_str).is_some());

    // 2. Owner peer passes authorization on switch_mode, steer, compact, revive.
    for (kind, params) in [
        (
            command_kinds::harness::SWITCH_MODE,
            json!({ "sessionId": alpha_sid, "headless": true }),
        ),
        (
            command_kinds::harness::STEER,
            json!({ "agentId": alpha_id, "name": "alpha", "expectedSessionId": alpha_sid, "text": "check status" }),
        ),
        (
            command_kinds::harness::COMPACT,
            json!({ "agentId": alpha_id, "name": "alpha", "expectedSessionId": alpha_sid }),
        ),
        (
            command_kinds::harness::REVIVE,
            json!({ "sessionId": alpha_sid }),
        ),
    ] {
        if let Err((code, msg)) = call_command(home.path(), owner.clone(), kind, params).await {
            assert_ne!(
                code,
                codes::UNAUTHORIZED,
                "owner peer must be admitted for {kind}, got UNAUTHORIZED: {msg}"
            );
        }
    }

    // 3. Owner peer succeeds end-to-end on admin.evict, admin.remove, admin.delete.
    let evict = call_command(
        home.path(),
        owner.clone(),
        command_kinds::admin::EVICT,
        json!({ "agentId": alpha_id, "name": "alpha" }),
    )
    .await
    .expect("owner peer admin.evict must succeed");
    assert_eq!(evict["status"], "evicted");

    let remove = call_command(
        home.path(),
        owner.clone(),
        command_kinds::admin::REMOVE,
        json!({ "agentId": alpha_id, "name": "alpha", "kill": false }),
    )
    .await
    .expect("owner peer admin.remove must succeed");
    assert_eq!(remove["status"], "removed");

    let delete = call_command(
        home.path(),
        owner,
        command_kinds::admin::DELETE,
        json!({ "agentId": bravo_id, "name": "bravo" }),
    )
    .await
    .expect("owner peer admin.delete must succeed");
    assert_eq!(delete["status"], "deleted");

    command_worker::begin_shutdown(&state).await;
    let _ = tokio::time::timeout(Duration::from_secs(3), worker).await;
    ipc.shutdown().await;
}

#[tokio::test]
async fn owner_peer_can_open_acp_channel_while_talk_peer_stays_rejected() {
    let state = app_state().await;
    let (agent_id, session_id) = register_agent(&state, "acp-target", "ck_acp_target").await;
    let params = json!({
        "protocolVersion": 1,
        "agentId": agent_id,
        "runtimeId": session_id,
        "sessionId": session_id,
        "access": "control",
    });

    // Verified owner-peer caller passes ACP channel caller resolution and session authorization
    // (failing only because this in-memory test has no live harness attached).
    let owner = peer_caller("peer:owner", "lnk_owner_acp", "desk", "owner");
    let owner_err = nexus::daemon::services::acp_channel::open(&state, Some(owner), params.clone())
        .await
        .err()
        .expect("no live harness is attached in unit fixture");
    assert_ne!(
        owner_err.code,
        codes::UNAUTHORIZED,
        "owner peer must pass ACP channel caller auth: {}",
        owner_err.message
    );
    assert_ne!(
        owner_err.code,
        codes::FORBIDDEN,
        "owner peer must pass ACP channel session authorization: {}",
        owner_err.message
    );
    assert!(
        owner_err.code == codes::NOT_FOUND || owner_err.code == codes::METHOD_NOT_FOUND,
        "expected NOT_FOUND/METHOD_NOT_FOUND after passing ACP auth, got ({}): {}",
        owner_err.code,
        owner_err.message
    );

    // Talk-link peer caller (access = "peer") must stay rejected.
    let talk = peer_caller("peer", "lnk_talk_acp", "desk", "peer");
    let talk_err = nexus::daemon::services::acp_channel::open(&state, Some(talk), params.clone())
        .await
        .err()
        .expect("talk peer must be rejected on ACP channel open");
    assert!(
        talk_err.code == codes::UNAUTHORIZED || talk_err.code == codes::FORBIDDEN,
        "expected UNAUTHORIZED/FORBIDDEN for talk peer, got ({}): {}",
        talk_err.code,
        talk_err.message
    );

    // Owner-peer caller claiming Tier::Admin must fail closed.
    let mut escalated = peer_caller("peer:owner", "lnk_owner_acp", "desk", "owner");
    escalated.tier = Tier::Admin;
    let escalated_err =
        nexus::daemon::services::acp_channel::open(&state, Some(escalated), params.clone())
            .await
            .err()
            .expect("escalated owner peer must fail closed");
    assert!(
        escalated_err.code == codes::UNAUTHORIZED || escalated_err.code == codes::FORBIDDEN,
        "expected UNAUTHORIZED/FORBIDDEN for escalated owner peer, got ({}): {}",
        escalated_err.code,
        escalated_err.message
    );

    // Malformed principal_id must fail closed.
    let mut malformed = peer_caller("peer:owner", "lnk_owner_acp", "desk", "owner");
    malformed.principal_id = Some("not-a-peer-id".into());
    let malformed_err = nexus::daemon::services::acp_channel::open(&state, Some(malformed), params)
        .await
        .err()
        .expect("malformed owner peer must fail closed");
    assert!(
        malformed_err.code == codes::UNAUTHORIZED || malformed_err.code == codes::FORBIDDEN,
        "expected UNAUTHORIZED/FORBIDDEN for malformed owner peer, got ({}): {}",
        malformed_err.code,
        malformed_err.message
    );
}
