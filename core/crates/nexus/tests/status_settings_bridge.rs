//! Real-socket tests for Gateway-off daemon status, memory usage (`daemon.memory`), and
//! operator-signed agent memory settings (`settings.agentMemory.set`,
//! `settings.agentMemory.setAgent`, `settings.agentMemory.deleteAgent`).

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as B64_STD;
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::app::AppState;
use nexus::daemon::daemon_ipc;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{
    codes, Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind,
    Request, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION, JSONRPC_VERSION,
};
use nexus_store::Store;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

fn generate_signing_key() -> SigningKey {
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    SigningKey::from_bytes(&seed)
}

fn local_operator_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("Local Operator".into()),
        project: "default".into(),
        session_id: Some("local-operator".into()),
        agent_id: None,
        runtime_id: Some("local-operator".into()),
        client_key: None,
        kind: Kind::Human,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    }
}

fn agent_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("worker-agent".into()),
        project: "default".into(),
        session_id: Some("s_worker".into()),
        agent_id: Some("a_worker".into()),
        runtime_id: Some("s_worker".into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Agent,
        device_authority: None,
    }
}

async fn send_ipc_query(
    sock_path: &std::path::Path,
    ipc_token: &str,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let mut stream = UnixStream::connect(sock_path)
        .await
        .expect("connect to daemon IPC socket");
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: ipc_token.to_string(),
        request_id: format!("req-{}", uuid::Uuid::new_v4().simple()),
        caller,
        call: DaemonIpcCall::Query {
            method: method.to_string(),
            params,
        },
    };
    let bytes = serde_json::to_vec(&req).expect("serialize request");
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    stream.flush().await.unwrap();

    let len = tokio::time::timeout(Duration::from_secs(5), stream.read_u32())
        .await
        .expect("read len timeout")
        .expect("read len") as usize;
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
        .await
        .expect("read body timeout")
        .expect("read body");
    serde_json::from_slice(&buf).expect("parse DaemonIpcResponse")
}

fn sign_live_command(
    signing_key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    boot_id: &str,
    call_id: &str,
    method: &str,
    params: &Value,
) -> Value {
    let signed_payload = json!({
        "callId": call_id,
        "method": method,
        "params": params,
    });
    let mut proof = SignedOperatorProof {
        daemon_boot_id: boot_id.to_string(),
        action: "live.command".to_string(),
        target_digest: canonical_target_digest(&signed_payload),
        nonce: uuid::Uuid::new_v4().simple().to_string(),
        issued_at_ms: now(),
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = signing_key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    json!({
        "callId": call_id,
        "method": method,
        "params": params,
        "operatorProof": proof,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_memory_and_signed_memory_settings_enforce_auth() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let boot_id = "boot-status-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    // 1. Even an admin-tier agent is refused on daemon.memory.
    let admin_agent = Caller {
        agent_id: Some("a_priv".into()),
        session: SessionId("s_priv".into()),
        name: "priv-agent".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };
    let agent_mem = nexus::daemon::routing::route_request(
        &state,
        Some(admin_agent),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "daemon.memory".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert_eq!(agent_mem.error.as_ref().unwrap().code, codes::FORBIDDEN);

    // 2. Admin-tier agent is ALSO refused on local.daemon.storeStatus and all 5
    //    local.settings.agentMemory.* queries over the real Unix socket.
    let admin_agent_ipc = DaemonIpcCaller {
        name: Some("priv-agent".into()),
        project: "default".into(),
        session_id: Some("s_priv".into()),
        agent_id: Some("a_priv".into()),
        runtime_id: Some("s_priv".into()),
        client_key: None,
        kind: Kind::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
        tier: Tier::Admin,
        device_authority: None,
    };
    for method in [
        "local.daemon.storeStatus",
        "local.settings.agentMemory.get",
        "local.settings.agentMemory.getAgent",
        "local.settings.agentMemory.set",
        "local.settings.agentMemory.setAgent",
        "local.settings.agentMemory.deleteAgent",
    ] {
        let denied = send_ipc_query(
            &sock,
            &token,
            Some(admin_agent_ipc.clone()),
            method,
            json!({}),
        )
        .await;
        assert!(
            denied.error.is_some(),
            "admin-tier agent must be refused on {method}"
        );
        assert_eq!(denied.error.as_ref().unwrap().code, codes::UNAUTHORIZED);
    }

    // 3. Local operator reads daemon.memory, local.daemon.storeStatus, and
    //    local.settings.agentMemory.get cleanly.
    let op_mem = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "daemon.memory",
        json!({}),
    )
    .await;
    assert!(
        op_mem.error.is_none(),
        "daemon.memory failed: {:?}",
        op_mem.error
    );

    let op_store = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.daemon.storeStatus",
        json!({}),
    )
    .await;
    assert!(
        op_store.error.is_none(),
        "local.daemon.storeStatus failed: {:?}",
        op_store.error
    );

    let op_get = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.settings.agentMemory.get",
        json!({}),
    )
    .await;
    assert!(
        op_get.error.is_none(),
        "local.settings.agentMemory.get failed: {:?}",
        op_get.error
    );

    // 4. Signed settings.agentMemory.* mutations refuse unsigned and agent callers.
    let key = generate_signing_key();
    let pubkey_b64 = B64_STD.encode(key.verifying_key().to_bytes());
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": pubkey_b64 }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    for method in [
        "settings.agentMemory.set",
        "settings.agentMemory.setAgent",
        "settings.agentMemory.deleteAgent",
    ] {
        let unsigned = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            json!({
                "callId": format!("unsigned-{method}"),
                "method": method,
                "params": {},
            }),
        )
        .await;
        assert_eq!(unsigned.error.as_ref().unwrap().code, codes::FORBIDDEN);

        let as_agent = send_ipc_query(
            &sock,
            &token,
            Some(agent_caller()),
            "live.command",
            sign_live_command(
                &key,
                &att,
                boot_id,
                &format!("agent-{method}"),
                method,
                &json!({}),
            ),
        )
        .await;
        assert_eq!(as_agent.error.as_ref().unwrap().code, codes::FORBIDDEN);
    }

    // 5. Operator-signed settings.agentMemory.set / setAgent / deleteAgent roundtrip cleanly.
    let set_params = json!({
        "global": { "memoryHigh": "2G", "memoryMax": "3G" },
        "harnesses": {},
        "agents": {}
    });
    let set_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-mem-set-1",
            "settings.agentMemory.set",
            &set_params,
        ),
    )
    .await;
    assert!(
        set_res.error.is_none(),
        "settings.agentMemory.set failed: {:?}",
        set_res.error
    );

    let set_retry = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-mem-set-1",
            "settings.agentMemory.set",
            &set_params,
        ),
    )
    .await;
    assert_eq!(set_retry.result, set_res.result);

    let set_agent_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-mem-set-agent-1",
            "settings.agentMemory.setAgent",
            &json!({ "agentId": "a_demo", "memoryHigh": "1G", "memoryMax": "2G" }),
        ),
    )
    .await;
    assert!(
        set_agent_res.error.is_none(),
        "settings.agentMemory.setAgent failed: {:?}",
        set_agent_res.error
    );

    let del_agent_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-mem-del-agent-1",
            "settings.agentMemory.deleteAgent",
            &json!({ "agentId": "a_demo" }),
        ),
    )
    .await;
    assert!(
        del_agent_res.error.is_none(),
        "settings.agentMemory.deleteAgent failed: {:?}",
        del_agent_res.error
    );
}
