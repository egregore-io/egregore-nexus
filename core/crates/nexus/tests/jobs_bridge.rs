//! Real-socket tests for Gateway-off scheduled jobs queries (`jobs.list`, `jobs.get`,
//! `jobs.runs`) and operator-signed job mutations (`jobs.create`, `jobs.update`, `jobs.pause`,
//! `jobs.resume`, `jobs.delete`, `jobs.runNow`).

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
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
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
async fn jobs_live_commands_enforce_operator_proof_and_roundtrip_crud() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let boot_id = "boot-jobs-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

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

    // 1. All 6 jobs.* mutations refuse unsigned calls and agent callers.
    for method in [
        "jobs.create",
        "jobs.update",
        "jobs.pause",
        "jobs.resume",
        "jobs.delete",
        "jobs.runNow",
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

    // 2. Operator-signed jobs.create succeeds and is idempotent by callId.
    let create_params = json!({
        "name": "daily-check",
        "target": "@helper",
        "message": "check status",
        "scheduleKind": "interval",
        "intervalSecs": 300,
        "enabled": true,
    });
    let created = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-job-create-1",
            "jobs.create",
            &create_params,
        ),
    )
    .await;
    assert!(
        created.error.is_none(),
        "jobs.create failed: {:?}",
        created.error
    );
    let job_id = created.result.as_ref().unwrap()["result"]["job"]["id"]
        .as_str()
        .expect("id in jobs.create response")
        .to_string();

    let created_retry = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-job-create-1",
            "jobs.create",
            &create_params,
        ),
    )
    .await;
    assert_eq!(created_retry.result, created.result);

    // 3. jobs.list, jobs.get, jobs.runs work over direct Core IPC.
    let listed = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "jobs.list",
        json!({}),
    )
    .await;
    assert!(
        listed.error.is_none(),
        "jobs.list failed: {:?}",
        listed.error
    );
    assert_eq!(listed.result.unwrap()["jobs"].as_array().unwrap().len(), 1);

    let got = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "jobs.get",
        json!({ "id": job_id }),
    )
    .await;
    assert!(got.error.is_none(), "jobs.get failed: {:?}", got.error);

    let runs = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "jobs.runs",
        json!({ "id": job_id }),
    )
    .await;
    assert!(runs.error.is_none(), "jobs.runs failed: {:?}", runs.error);

    // 3b. Regular Tier::Agent and Tier::Admin agent cannot see/manage operator jobs or escalate
    //     to arbitrary targets (another agent or a thread).
    for (tier, aid, name) in [
        (Tier::Agent, "a_regular", "regular-agent"),
        (Tier::Admin, "a_priv", "priv-agent"),
    ] {
        let agent_c = nexus_contracts::Caller {
            agent_id: Some(aid.into()),
            session: nexus_contracts::SessionId(format!("s_{aid}")),
            name: name.into(),
            project: "default".into(),
            tier,
            locality: Default::default(),
            access: None,
            principal_id: None,
        };
        let list_agent = nexus::daemon::routing::route_request(
            &state,
            Some(agent_c.clone()),
            nexus_contracts::Request {
                jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
                id: None,
                method: "jobs.list".into(),
                params: Some(json!({})),
            },
        )
        .await;
        assert!(list_agent.error.is_none());
        assert_eq!(
            list_agent.result.unwrap()["jobs"].as_array().unwrap().len(),
            0,
            "agent {name} must not see operator-owned jobs"
        );

        for method in [
            "jobs.get",
            "jobs.runs",
            "jobs.update",
            "jobs.pause",
            "jobs.resume",
            "jobs.delete",
            "jobs.runNow",
        ] {
            let denied = nexus::daemon::routing::route_request(
                &state,
                Some(agent_c.clone()),
                nexus_contracts::Request {
                    jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
                    id: None,
                    method: method.into(),
                    params: Some(json!({ "id": job_id })),
                },
            )
            .await;
            assert_eq!(
                denied.error.as_ref().unwrap().code,
                codes::FORBIDDEN,
                "{method} must return FORBIDDEN for {name}"
            );
        }
    }

    // 4. Operator-signed jobs.pause, jobs.resume, jobs.delete succeed.
    let paused = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-job-pause-1",
            "jobs.pause",
            &json!({ "id": job_id }),
        ),
    )
    .await;
    assert!(
        paused.error.is_none(),
        "jobs.pause failed: {:?}",
        paused.error
    );

    let resumed = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-job-resume-1",
            "jobs.resume",
            &json!({ "id": job_id }),
        ),
    )
    .await;
    assert!(
        resumed.error.is_none(),
        "jobs.resume failed: {:?}",
        resumed.error
    );

    let deleted = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-job-delete-1",
            "jobs.delete",
            &json!({ "id": job_id }),
        ),
    )
    .await;
    assert!(
        deleted.error.is_none(),
        "jobs.delete failed: {:?}",
        deleted.error
    );

    let listed_after = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "jobs.list",
        json!({}),
    )
    .await;
    assert_eq!(
        listed_after.result.unwrap()["jobs"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
}
