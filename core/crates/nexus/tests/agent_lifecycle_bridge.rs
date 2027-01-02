//! Real-socket tests for operator-signed agent lifecycle commands (`agent.spawn`, `agent.stop`,
//! `agent.evict`, `agent.delete`, `agent.resume`, `agent.restart`), access checks on
//! `agent.doctor` / `harness.availability` / `harness.models`, and push-based `live.agent_health`
//! events with snapshot delivery and fingerprint deduplication.

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::STANDARD as B64_STD;
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use nexus::daemon::app::AppState;
use nexus::daemon::core_events::EVENT_LIVE_AGENT_HEALTH;
use nexus::daemon::daemon_ipc;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{
    codes, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, SessionId,
    Tier, DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, Sessions};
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

fn agent_caller(name: &str, session_id: &str, agent_id: &str) -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some(name.into()),
        project: "default".into(),
        session_id: Some(session_id.into()),
        agent_id: Some(agent_id.into()),
        runtime_id: Some(session_id.into()),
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
    stream
        .write_u32(bytes.len() as u32)
        .await
        .expect("write len");
    stream.write_all(&bytes).await.expect("write body");
    stream.flush().await.expect("flush");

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

async fn read_ipc_frame(stream: &mut UnixStream) -> Value {
    let len = tokio::time::timeout(Duration::from_secs(5), stream.read_u32())
        .await
        .expect("frame len timeout")
        .expect("frame len") as usize;
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
        .await
        .expect("frame body timeout")
        .expect("frame body");
    serde_json::from_slice(&buf).expect("parse frame JSON")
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

async fn start_test_daemon(
    boot_id: &str,
) -> (
    tempfile::TempDir,
    daemon_ipc::DaemonIpcHandle,
    AppState,
) {
    let home = tempfile::tempdir().expect("tempdir");
    let config = Config {
        db_path: home.path().join("nexus.db").to_string_lossy().into_owned(),
        ..Config::default()
    };
    let store = Arc::new(Store::open(&config.db_path).await.expect("open test store"));
    store.migrate().await.expect("migrate");
    let state = AppState::wire(store, &config)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.to_string(), home.path())
        .expect("spawn_daemon_ipc");
    (home, ipc, state)
}

async fn seed_agent(state: &AppState, agent_id: &str, session_id: &str, name: &str) {
    Agents::new(&state.store)
        .create(NewAgent {
            agent_id: agent_id.into(),
            project: "default".into(),
            name: Some(name.into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .expect("create agent");
    AgentRuntimes::new(&state.store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .expect("create runtime");
    Sessions::new(&state.store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .expect("create session");
    state
        .store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, session_id],
        )
        .await
        .expect("link session agent_id");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lifecycle_live_commands_enforce_operator_proof_and_idempotency() {
    let boot_id = "boot-lifecycle-1";
    let (_dir, ipc, state) = start_test_daemon(boot_id).await;
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    seed_agent(&state, "a_alpha", "s_alpha", "alpha").await;
    seed_agent(&state, "a_beta", "s_beta", "beta").await;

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

    // 1. Every lifecycle method refuses unsigned calls and agent callers.
    for method in [
        "agent.spawn",
        "agent.stop",
        "agent.evict",
        "agent.delete",
        "agent.resume",
        "agent.restart",
    ] {
        let unsigned = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            json!({
                "callId": format!("unsigned-{method}"),
                "method": method,
                "params": { "name": "alpha" },
            }),
        )
        .await;
        assert!(unsigned.error.is_some(), "unsigned {method} must fail");
        assert_eq!(unsigned.error.as_ref().unwrap().code, codes::FORBIDDEN);

        let as_agent = send_ipc_query(
            &sock,
            &token,
            Some(agent_caller("alpha", "s_alpha", "a_alpha")),
            "live.command",
            sign_live_command(
                &key,
                &att,
                boot_id,
                &format!("agent-{method}"),
                method,
                &json!({ "name": "beta" }),
            ),
        )
        .await;
        assert!(as_agent.error.is_some(), "agent caller {method} must fail");
        assert_eq!(as_agent.error.as_ref().unwrap().code, codes::FORBIDDEN);
    }

    // 2. Operator-signed agent.evict succeeds and idempotent retry returns cached outcome.
    let evict_params = json!({ "agentId": "a_alpha", "name": "alpha" });
    let evict_req = sign_live_command(
        &key,
        &att,
        boot_id,
        "call-evict-1",
        "agent.evict",
        &evict_params,
    );
    let evict_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        evict_req,
    )
    .await;
    assert!(
        evict_res.error.is_none(),
        "signed agent.evict failed: {:?}",
        evict_res.error
    );
    assert_eq!(evict_res.result.as_ref().unwrap()["status"], "done");

    let evict_retry = sign_live_command(
        &key,
        &att,
        boot_id,
        "call-evict-1",
        "agent.evict",
        &evict_params,
    );
    let retry_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        evict_retry,
    )
    .await;
    assert!(
        retry_res.error.is_none(),
        "idempotent retry failed: {:?}",
        retry_res.error
    );
    assert_eq!(retry_res.result, evict_res.result);

    // Same callId with different params is refused.
    let conflict = sign_live_command(
        &key,
        &att,
        boot_id,
        "call-evict-1",
        "agent.evict",
        &json!({ "agentId": "a_beta", "name": "beta" }),
    );
    let conflict_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        conflict,
    )
    .await;
    assert!(conflict_res.error.is_some());
    assert_eq!(conflict_res.error.as_ref().unwrap().code, codes::FORBIDDEN);

    // 3. Operator-signed agent.stop (reversible) stops the runtime while keeping identity.
    let stop_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-stop-alpha",
            "agent.stop",
            &json!({ "agentId": "a_alpha", "sessionId": "s_alpha", "name": "alpha" }),
        ),
    )
    .await;
    assert!(
        stop_res.error.is_none(),
        "signed agent.stop failed: {:?}",
        stop_res.error
    );
    assert!(
        Agents::new(&state.store)
            .find_by_id("a_alpha")
            .await
            .unwrap()
            .is_some(),
        "reversible agent.stop must preserve durable agent identity"
    );

    // 4. agent.delete without explicit confirmation or with mismatched confirmName is refused
    //    and leaves the agent untouched.
    let unconfirmed_del = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-delete-beta-unconfirmed",
            "agent.delete",
            &json!({ "agentId": "a_beta", "name": "beta" }),
        ),
    )
    .await;
    assert_eq!(unconfirmed_del.error.as_ref().unwrap().code, codes::FORBIDDEN);
    assert!(
        Agents::new(&state.store)
            .find_by_id("a_beta")
            .await
            .unwrap()
            .is_some(),
        "unconfirmed agent.delete must leave agent untouched"
    );

    let mismatched_del = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-delete-beta-mismatch",
            "agent.delete",
            &json!({ "agentId": "a_beta", "name": "beta", "confirm": true, "confirmName": "wrong" }),
        ),
    )
    .await;
    assert_eq!(mismatched_del.error.as_ref().unwrap().code, codes::FORBIDDEN);
    assert!(
        Agents::new(&state.store)
            .find_by_id("a_beta")
            .await
            .unwrap()
            .is_some(),
        "mismatched confirmName must leave agent untouched"
    );

    // 5. Explicitly confirmed agent.delete succeeds and purges the agent.
    let delete_res = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            "call-delete-beta-confirmed",
            "agent.delete",
            &json!({ "agentId": "a_beta", "name": "beta", "confirm": true, "confirmName": "beta" }),
        ),
    )
    .await;
    assert!(
        delete_res.error.is_none(),
        "confirmed agent.delete failed: {:?}",
        delete_res.error
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn doctor_and_harness_queries_enforce_access_checks() {
    let (_dir, ipc, state) = start_test_daemon("boot-lifecycle-2").await;
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    seed_agent(&state, "a_one", "s_one", "agent-one").await;
    seed_agent(&state, "a_two", "s_two", "agent-two").await;

    let non_admin = nexus_contracts::Caller {
        agent_id: Some("a_one".into()),
        session: SessionId("s_one".into()),
        name: "agent-one".into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    // Non-admin agent cannot read all agents or another agent via agent.doctor.
    let other_doc = nexus::daemon::routing::route_request(
        &state,
        Some(non_admin.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "agent.doctor".into(),
            params: Some(json!({ "name": "agent-two" })),
        },
    )
    .await;
    assert_eq!(other_doc.error.as_ref().unwrap().code, codes::FORBIDDEN);

    let all_doc = nexus::daemon::routing::route_request(
        &state,
        Some(non_admin.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "agent.doctor".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert_eq!(all_doc.error.as_ref().unwrap().code, codes::FORBIDDEN);

    // Non-admin agent can check its own doctor entry.
    let self_doc = nexus::daemon::routing::route_request(
        &state,
        Some(non_admin.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "agent.doctor".into(),
            params: Some(json!({ "name": "agent-one" })),
        },
    )
    .await;
    assert!(
        self_doc.error.is_none(),
        "self agent.doctor failed: {:?}",
        self_doc.error
    );

    // Non-admin agent cannot query harness.availability or harness.models.
    let avail_agent = nexus::daemon::routing::route_request(
        &state,
        Some(non_admin.clone()),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "harness.availability".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert_eq!(avail_agent.error.as_ref().unwrap().code, codes::UNAUTHORIZED);

    let models_agent = nexus::daemon::routing::route_request(
        &state,
        Some(non_admin),
        nexus_contracts::Request {
            jsonrpc: nexus_contracts::JSONRPC_VERSION.into(),
            id: None,
            method: "harness.models".into(),
            params: Some(json!({ "kind": "claude" })),
        },
    )
    .await;
    assert_eq!(
        models_agent.error.as_ref().unwrap().code,
        codes::UNAUTHORIZED
    );

    // Local operator succeeds on agent.doctor over the real Unix socket.
    let op_doc = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "agent.doctor",
        json!({}),
    )
    .await;
    assert!(
        op_doc.error.is_none(),
        "operator agent.doctor failed: {:?}",
        op_doc.error
    );
    assert_eq!(op_doc.result.unwrap()["totalAgents"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_agent_health_delivers_snapshot_and_deduplicates_unchanged_updates() {
    let (_dir, ipc, state) = start_test_daemon("boot-lifecycle-3").await;
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    seed_agent(&state, "a_health", "s_health", "health-agent").await;

    state.store.conn.execute(
        "UPDATE agent_runtimes SET os_pid = 2147483647 WHERE runtime_id = 's_health'",
        (),
    ).await.unwrap();
    let sid = SessionId("s_health".into());
    // Presence can be republished independently of the quota signal. Seed the
    // same tracked state that a real proxy refusal supplies to doctor.
    use nexus::daemon::quota_exhausted::{clear_tracked_only, report_quota_exhausted, QuotaExhaustedInfo};
    let quota = QuotaExhaustedInfo {
        session_id: sid.clone(),
        agent_id: Some("a_health".into()),
        agent_name: Some("health-agent".into()),
        harness: "claude".into(),
        provider: None,
        account_ref: Some("private-account".into()),
        model: Some("private-model".into()),
        reset_at: None,
        retry_after_ms: None,
        source: "proxy_error".into(),
        reason: "private quota details".into(),
        turn_interrupted: false,
        detected_at_ms: now(),
    };
    assert!(report_quota_exhausted(&state, quota).await);
    use nexus::daemon::external_holder::*;
    record_active_holder(ActiveExternalHolderRecord {
        session_id: sid.0.clone(),
        agent_id: Some("a_health".into()),
        agent_name: None,
        detected_at_ms: now(),
        holder: ExternalHolderInfo {
            pid: 4321,
            harness: "other".into(),
            command: "/private/path --token=secret".into(),
            terminal: None,
            interactive: true,
            stale_or_idle: false,
            native_session_id: "private-binding".into(),
            proof: HolderProofKind::CodexExactRolloutFd,
            fence: ProcessIdentityFence {
                pid: 4321,
                starttime_ticks: 10,
                cmdline_digest: "private-digest".into(),
                exe_path: None,
            },
        },
    });
    let roster = send_ipc_query(
        &sock, &token, Some(local_operator_caller()), "agents.roster", json!({}),
    ).await.result.unwrap();
    let row = roster["agents"].as_array().unwrap().iter()
        .find(|row| row["agentId"] == "a_health").unwrap();
    let health = &row["health"];
    assert_eq!(health["state"], "unhealthy");
    for code in ["process_dead", "quota_exhausted", "external_holder"] {
        assert!(health["reasons"].as_array().unwrap().contains(&json!(code)), "{health}");
    }
    assert_eq!(health.as_object().unwrap().len(), 2);

    // Open a live.subscribe stream requesting live.agent_health over the real Unix socket.
    let mut stream = UnixStream::connect(&sock)
        .await
        .expect("connect live.subscribe");
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: token.clone(),
        request_id: "sub-health-1".into(),
        caller: Some(local_operator_caller()),
        call: DaemonIpcCall::Query {
            method: "live.subscribe".into(),
            params: json!({ "events": [EVENT_LIVE_AGENT_HEALTH] }),
        },
    };
    let bytes = serde_json::to_vec(&req).unwrap();
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    stream.flush().await.unwrap();

    let ack = read_ipc_frame(&mut stream).await;
    assert!(ack.get("error").is_none() || ack["error"].is_null(), "subscribe ack failed: {ack}");

    let snap = read_ipc_frame(&mut stream).await;
    assert_eq!(snap["event"], "live.snapshot");
    let health_list = snap["data"]["agentHealth"]
        .as_array()
        .expect("agentHealth array in live.snapshot");
    assert_eq!(health_list.len(), 1);
    assert_eq!(health_list[0]["sessionId"], "s_health");
    assert_eq!(health_list[0]["agentId"], "a_health");

    // Verify fingerprint deduplication: identical health with newer checkedAtMs AND volatile
    // millisecond age counters emits 0 frames.
    let initial = health_list[0].clone();
    assert_eq!(initial["health"], *health);
    assert_eq!(initial, json!({
        "agentId": "a_health",
        "sessionId": "s_health",
        "registryActive": true,
        "healthy": false,
        "discrepancies": health["reasons"],
        "health": health,
        "checkedAtMs": initial["checkedAtMs"].as_i64().unwrap(),
    }));
    assert!(health["reasons"].as_array().unwrap().iter().all(|reason| matches!(
        reason.as_str(),
        Some("process_dead" | "backend_unavailable" | "quota_exhausted" | "external_holder" |
             "inconsistent_state" | "prompt_not_ready" | "input_unresponsive")
    )));
    let mut same_health_newer_ts = initial.clone();
    same_health_newer_ts["checkedAtMs"] = json!(now() + 9999);
    same_health_newer_ts["oldestPendingAgeMs"] = json!(12_345);
    same_health_newer_ts["oldestQueuedCommandAgeMs"] = json!(67_890);
    let emitted_same = state.core_events.publish_agent_health(
        Some("a_health".into()),
        "s_health",
        now() + 9999,
        same_health_newer_ts,
    );
    assert!(
        !emitted_same,
        "unchanged health with only volatile ms age changes must not emit a frame"
    );

    // A real holder change wakes the shared scan without a second roster request.
    assert!(clear_for_session(&sid));
    state.core_events.request_health_refresh();
    let frame = tokio::time::timeout(Duration::from_secs(5), read_ipc_frame(&mut stream))
        .await.expect("health change");
    assert_eq!(frame["event"], "live.agent_health");
    assert_eq!(frame["agentId"], "a_health");
    assert_eq!(frame["sessionId"], "s_health");
    let changed = &frame["data"]["health"];
    assert_eq!(changed["state"], "unhealthy");
    let reasons = changed["reasons"].as_array().unwrap();
    assert!(!reasons.contains(&json!("external_holder")));
    assert!(reasons.contains(&json!("quota_exhausted")));

    // Pruning a stopped/deleted session emits a clearing live.agent_health frame so subscribed
    // clients drop stale unhealthy badges immediately.
    state
        .core_events
        .retain_agent_health_sessions(&std::collections::HashSet::new(), now() + 11_000);
    let cleared = read_ipc_frame(&mut stream).await;
    assert_eq!(cleared["event"], "live.agent_health");
    assert_eq!(cleared["agentId"], "a_health");
    assert_eq!(cleared["sessionId"], "s_health");
    assert_eq!(cleared["data"]["removed"], true);
    assert_eq!(cleared["data"]["health"], json!({"state":"unknown","reasons":[]}));
    assert_eq!(cleared["data"]["registryActive"], false);
    assert_eq!(cleared["data"]["healthy"], true);
    assert_eq!(cleared["data"]["discrepancies"], json!([]));
    clear_tracked_only(&sid);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_list_is_local_operator_only_and_never_accepts_paths() {
    let (dir, ipc, state) = start_test_daemon("boot-inventory").await;
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    seed_agent(&state, "a_one", "s_one", "agent-one").await;
    let recording = dir.path().join("recordings/hooks/nexus_agent_one");
    std::fs::create_dir_all(&recording).unwrap();
    let manifest = br#"{"agent_id":"a_one"}"#;
    std::fs::write(recording.join("manifest.json"), manifest).unwrap();
    let opencode = dir.path().join("opencode-acp-sessions/proj-private/agent-one");
    std::fs::create_dir_all(&opencode).unwrap();
    std::fs::write(opencode.join("opencode.db"), b"opencode-db").unwrap();
    let codex = dir.path().join("codex-sessions/sess-private/codex-home/sessions");
    std::fs::create_dir_all(&codex).unwrap();
    std::fs::write(codex.join("rollout.jsonl"), b"codex-rollout").unwrap();
    let read = |caller, params| send_ipc_query(&sock, &token, caller, "storage.list", params);
    let denied = read(Some(agent_caller("agent-one", "s_one", "a_one")), json!({})).await;
    assert!(denied.error.is_some());
    // This integration test runs inside a non-TTY script harness; verify parameter validation and
    // payload shape with process-identity enforcement in log-only mode on the throwaway daemon.
    {
        let mut policy = state.process_identity_policy.write().unwrap();
        *policy = nexus::daemon::process_identity::ProcessIdentityPolicy::log_only();
    }
    let invalid = read(Some(local_operator_caller()), json!({"path":"elsewhere"})).await;
    assert_eq!(
        invalid.error.as_ref().unwrap().code,
        codes::INVALID_PARAMS,
        "unexpected error: {:?}",
        invalid.error
    );
    let reply = read(Some(local_operator_caller()), json!({})).await;
    assert!(reply.error.is_none(), "{:?}", reply.error);
    let result = reply.result.unwrap();
    assert_eq!(result["incomplete"], false);
    let rows = result["entries"].as_array().unwrap();
    let agent = rows.iter().find(|r| r["key"] == "recording:agent:a_one").unwrap();
    assert_eq!(agent["bytes"], manifest.len());
    assert_eq!(agent["files"], 1);
    assert_eq!(agent["label"], "agent-one");
    assert_eq!(
        rows.iter().filter(|r| r["owner"] == "opencode").count(),
        1
    );
    assert_eq!(
        rows.iter().filter(|r| r["owner"] == "codex").count(),
        1
    );
    let rendered = result.to_string();
    for secret in [dir.path().to_str().unwrap(), "proj-private", "sess-private"] {
        assert!(!rendered.contains(secret), "leaked {secret}");
    }
}
