//! Real-socket security and functional tests for per-boot Ed25519 operator proofs across
//! `local.operator.proof.register`, `local.operator.proof.verify` (`bridge.connect`),
//! `live.command`, and `live.command.status`.
//!
//! Verifies over a real daemon Unix IPC socket that:
//! - Only a non-agent, non-plugin local UI process can register an ephemeral Ed25519 key.
//! - The same key opens `bridge.connect` via `local.operator.proof.verify`.
//! - Refusals with explicit error codes: agent caller, untrusted plugin/forged attestation,
//!   unsigned bridge call, tampered text/payload, replayed proof, expired proof, wrong boot.
//! - `chat.send` returns `"checking"` ("being checked") immediately while `before_send` hooks
//!   and delivery run asynchronously, and `live.command.status` returns the outcome by `callId`.
//! - `chat.stop` checks `turnId` against the open turn and refuses a mismatched turn.

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use base64::engine::general_purpose::{STANDARD as B64_STD, URL_SAFE_NO_PAD as B64_URL};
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
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, Sessions};
use nexus_store::Store;
use serde_json::{json, Value};

fn generate_signing_key() -> SigningKey {
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    SigningKey::from_bytes(&seed)
}
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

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
        runtime_id: Some("rt_worker".into()),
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

fn sign_proof(
    key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    daemon_boot_id: &str,
    action: &str,
    target: &Value,
    nonce: &str,
    issued_at_ms: i64,
) -> SignedOperatorProof {
    let mut proof = SignedOperatorProof {
        daemon_boot_id: daemon_boot_id.to_string(),
        action: action.to_string(),
        target_digest: canonical_target_digest(target),
        nonce: nonce.to_string(),
        issued_at_ms,
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    proof
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_proof_security_and_reverse_commands_over_real_socket() {
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    // Seed a target durable agent + active runtime + session so `chat.send` and `chat.stop`
    // exercise the full real-daemon routing path.
    Agents::new(&store)
        .create(NewAgent {
            agent_id: "a_target".into(),
            project: "default".into(),
            name: Some("target-agent".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: "s_target".into(),
            agent_id: "a_target".into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId("s_target".into()),
            name: Some("target-agent".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: None,
            cwd: None,
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params!["a_target", "s_target"],
        )
        .await
        .unwrap();

    let boot_id = "boot-live-cmd-sec-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc failed");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    // Generate Electron's ephemeral in-memory Ed25519 keypair.
    let electron_key = generate_signing_key();
    let electron_pub_b64 = B64_STD.encode(electron_key.verifying_key().to_bytes());

    // 1. An agent MUST be refused when attempting to register an operator key.
    let agent_reg = send_ipc_query(
        &sock,
        &token,
        Some(agent_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": electron_pub_b64 }),
    )
    .await;
    assert!(agent_reg.error.is_some(), "agent registration must fail");
    assert!(
        agent_reg
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("agent_forbidden"),
        "expected agent_forbidden, got {:?}",
        agent_reg.error
    );

    // 2. Standard local-operator human UI process registers its ephemeral key -> receives boot-scoped attestation.
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": electron_pub_b64 }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let reg_result = reg.result.expect("register result");
    assert_eq!(reg_result["daemonBootId"], boot_id);
    let attestation: OperatorKeyAttestation =
        serde_json::from_value(reg_result["attestation"].clone()).expect("attestation");

    // 3. Same key opens `bridge.connect` via `local.operator.proof.verify` (base64url wire form).
    let connect_target = json!({ "client": "lens-electron", "socket": "lens-bridge.sock" });
    let connect_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "bridge.connect",
        &connect_target,
        "nonce-connect-1",
        now(),
    );
    let connect_encoded =
        B64_URL.encode(serde_json::to_vec(&connect_proof).expect("serialize proof"));
    let verify_ok = send_ipc_query(
        &sock,
        &token,
        None,
        "local.operator.proof.verify",
        json!({
            "action": "bridge.connect",
            "target": connect_target,
            "operatorProof": connect_encoded,
        }),
    )
    .await;
    assert!(
        verify_ok.error.is_none(),
        "bridge.connect verify failed: {:?}",
        verify_ok.error
    );
    assert_eq!(verify_ok.result.as_ref().unwrap()["valid"], true);

    // Replaying the same `bridge.connect` proof must fail with `proof_replayed`.
    let verify_replay = send_ipc_query(
        &sock,
        &token,
        None,
        "local.operator.proof.verify",
        json!({
            "action": "bridge.connect",
            "target": connect_target,
            "operatorProof": connect_encoded,
        }),
    )
    .await;
    assert!(verify_replay
        .error
        .as_ref()
        .expect("replay must fail")
        .message
        .contains("proof_replayed"));

    // 4. Bridge itself without a signature -> refused (`missing_operator_proof`).
    let unsigned = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-unsigned",
            "method": "chat.send",
            "params": { "name": "target-agent", "text": "hello" },
        }),
    )
    .await;
    assert!(unsigned
        .error
        .as_ref()
        .expect("unsigned call must fail")
        .message
        .contains("missing_operator_proof"));

    // 5. Another plugin / attacker forging its own attestation -> refused (`untrusted_attestation`).
    let rogue_key = generate_signing_key();
    let rogue_att = OperatorKeyAttestation {
        daemon_boot_id: boot_id.to_string(),
        pubkey: B64_STD.encode(rogue_key.verifying_key().to_bytes()),
        pid: std::process::id(),
        issued_at_ms: now(),
        expires_at_ms: now() + 60_000,
        sig: B64_STD.encode(rogue_key.sign(b"forged").to_bytes()),
    };
    let rogue_payload = json!({
        "callId": "call-rogue",
        "method": "chat.send",
        "params": { "name": "target-agent", "text": "spoofed" },
    });
    let rogue_proof = sign_proof(
        &rogue_key,
        &rogue_att,
        boot_id,
        "live.command",
        &rogue_payload,
        "nonce-rogue-1",
        now(),
    );
    let rogue_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-rogue",
            "method": "chat.send",
            "params": { "name": "target-agent", "text": "spoofed" },
            "operatorProof": rogue_proof,
        }),
    )
    .await;
    assert!(rogue_resp
        .error
        .as_ref()
        .expect("rogue plugin must fail")
        .message
        .contains("untrusted_attestation"));

    // 6. An agent caller invoking `live.command` -> refused (`agent_forbidden`).
    let agent_cmd_payload = json!({
        "callId": "call-agent",
        "method": "chat.send",
        "params": { "name": "target-agent", "text": "from agent" },
    });
    let agent_cmd_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &agent_cmd_payload,
        "nonce-agent-1",
        now(),
    );
    let agent_cmd_resp = send_ipc_query(
        &sock,
        &token,
        Some(agent_caller()),
        "live.command",
        json!({
            "callId": "call-agent",
            "method": "chat.send",
            "params": { "name": "target-agent", "text": "from agent" },
            "operatorProof": agent_cmd_proof,
        }),
    )
    .await;
    assert!(agent_cmd_resp
        .error
        .as_ref()
        .expect("agent live.command must fail")
        .message
        .contains("agent_forbidden"));

    // 7. Changed text (tampered payload) -> refused (`target_digest_mismatch`).
    let orig_payload = json!({
        "callId": "call-tamper",
        "method": "chat.send",
        "params": { "name": "target-agent", "text": "approve $10" },
    });
    let tamper_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &orig_payload,
        "nonce-tamper-1",
        now(),
    );
    let tamper_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-tamper",
            "method": "chat.send",
            "params": { "name": "target-agent", "text": "approve $10000" },
            "operatorProof": tamper_proof,
        }),
    )
    .await;
    assert!(tamper_resp
        .error
        .as_ref()
        .expect("tampered text must fail")
        .message
        .contains("target_digest_mismatch"));

    // 8. Expired proof -> refused (`proof_expired`).
    let exp_payload = json!({
        "callId": "call-expired",
        "method": "chat.send",
        "params": { "name": "target-agent", "text": "old" },
    });
    let exp_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &exp_payload,
        "nonce-expired-1",
        now() - 120_000,
    );
    let exp_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-expired",
            "method": "chat.send",
            "params": { "name": "target-agent", "text": "old" },
            "operatorProof": exp_proof,
        }),
    )
    .await;
    assert!(exp_resp
        .error
        .as_ref()
        .expect("expired proof must fail")
        .message
        .contains("proof_expired"));

    // 9. Wrong boot -> refused (`wrong_boot`).
    let wrong_boot_payload = json!({
        "callId": "call-wrong-boot",
        "method": "chat.send",
        "params": { "name": "target-agent", "text": "prev boot" },
    });
    let wrong_boot_proof = sign_proof(
        &electron_key,
        &attestation,
        "boot-earlier-daemon",
        "live.command",
        &wrong_boot_payload,
        "nonce-wrong-boot-1",
        now(),
    );
    let wrong_boot_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-wrong-boot",
            "method": "chat.send",
            "params": { "name": "target-agent", "text": "prev boot" },
            "operatorProof": wrong_boot_proof,
        }),
    )
    .await;
    assert!(wrong_boot_resp
        .error
        .as_ref()
        .expect("wrong boot proof must fail")
        .message
        .contains("wrong_boot"));

    // 10. Valid `chat.send` returns `"checking"` ("being checked") immediately; replaying the
    // exact same signed proof fails with `proof_replayed`, while querying `live.command.status`
    // with a fresh signed proof reports the recorded outcome.
    let send_params = json!({
        "name": "target-agent",
        "text": "hello from signed electron",
        "clientMessageId": "cmid-sec-1",
    });
    let send_payload = json!({
        "callId": "call-send-1",
        "method": "chat.send",
        "params": send_params,
    });
    let send_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &send_payload,
        "nonce-send-1",
        now(),
    );
    let send_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-send-1",
            "method": "chat.send",
            "params": send_params,
            "operatorProof": send_proof,
        }),
    )
    .await;
    assert!(
        send_resp.error.is_none(),
        "valid chat.send failed: {:?}",
        send_resp.error
    );
    let send_res = send_resp.result.expect("send result");
    assert_eq!(send_res["status"], "checking");
    assert_eq!(send_res["message"], "being checked");

    // Replaying the same signed command must fail with `proof_replayed`.
    let send_replay = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-send-1",
            "method": "chat.send",
            "params": send_params,
            "operatorProof": send_proof,
        }),
    )
    .await;
    assert!(send_replay
        .error
        .as_ref()
        .expect("replayed command must fail")
        .message
        .contains("proof_replayed"));

    // Poll `live.command.status` with a fresh signed proof until background send settles.
    let status_target = json!({ "callId": "call-send-1" });
    let mut final_outcome = Value::Null;
    for i in 0..20 {
        let status_proof = sign_proof(
            &electron_key,
            &attestation,
            boot_id,
            "live.command.status",
            &status_target,
            &format!("nonce-status-{i}"),
            now(),
        );
        let st = send_ipc_query(
            &sock,
            &token,
            None,
            "live.command.status",
            json!({
                "callId": "call-send-1",
                "operatorProof": status_proof,
            }),
        )
        .await;
        assert!(st.error.is_none(), "status failed: {:?}", st.error);
        let res = st.result.unwrap();
        assert_eq!(res["found"], true);
        final_outcome = res["outcome"].clone();
        if final_outcome["status"] == "done" || final_outcome["status"] == "rejected" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        final_outcome["status"], "done",
        "expected background chat.send to settle as done, got {final_outcome:?}"
    );

    // 10b. Reusing `call-send-1` with a fresh nonce but DIFFERENT params must be refused.
    let reused_params = json!({
        "name": "target-agent",
        "text": "different payload under same callId",
    });
    let reused_payload = json!({
        "callId": "call-send-1",
        "method": "chat.send",
        "params": reused_params,
    });
    let reused_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &reused_payload,
        "nonce-send-reused-callid",
        now(),
    );
    let reused_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-send-1",
            "method": "chat.send",
            "params": reused_params,
            "operatorProof": reused_proof,
        }),
    )
    .await;
    assert!(reused_resp
        .error
        .as_ref()
        .expect("reused callId with different params must fail")
        .message
        .contains("target_digest_mismatch"));

    // 11. `chat.stop` naming a mismatched `turnId` returns `turn_mismatch` without stopping.
    state.core_events.publish_live_piece(
        Some("a_target".to_string()),
        "s_target",
        None,
        None,
        Some("claude".to_string()),
        "text",
        Some(1),
        None,
        Some("turn-active-99".to_string()),
        None,
        now(),
        json!({ "text": "still working" }),
    );
    let stop_params = json!({
        "sessionId": "s_target",
        "turnId": "turn-stale-1",
    });
    let stop_payload = json!({
        "callId": "call-stop-mismatch",
        "method": "chat.stop",
        "params": stop_params,
    });
    let stop_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &stop_payload,
        "nonce-stop-1",
        now(),
    );
    let stop_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-stop-mismatch",
            "method": "chat.stop",
            "params": stop_params,
            "operatorProof": stop_proof,
        }),
    )
    .await;
    assert!(
        stop_resp.error.is_none(),
        "chat.stop mismatch failed: {:?}",
        stop_resp.error
    );
    let stop_res = stop_resp.result.expect("stop result");
    assert_eq!(stop_res["status"], "turn_mismatch");
    assert_eq!(stop_res["activeTurnId"], "turn-active-99");
    assert_eq!(stop_res["requestedTurnId"], "turn-stale-1");

    // 12. Matching `chat.stop` with `{ sessionId, turnId }` normalizes cleanly into
    // `InterruptRequest` (resolving `name` from `Sessions` and mapping `sessionId` ->
    // `expectedSessionId`) and reaches `interrupt` without deserialization failure.
    let stop_match_params = json!({
        "sessionId": "s_target",
        "turnId": "turn-active-99",
    });
    let stop_match_payload = json!({
        "callId": "call-stop-match",
        "method": "chat.stop",
        "params": stop_match_params,
    });
    let stop_match_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &stop_match_payload,
        "nonce-stop-match",
        now(),
    );
    let stop_match_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-stop-match",
            "method": "chat.stop",
            "params": stop_match_params,
            "operatorProof": stop_match_proof,
        }),
    )
    .await;
    // No live harness process is spawned for `s_target` in this in-memory test, so reaching
    // `state.agent.interrupt("s_target")` returns `NOT_FOUND` ("not found: s_target") —
    // proving `chat.stop` passed the `turnId` guard, normalized `{ sessionId, turnId }` into a
    // valid `InterruptRequest` (`name` + `agentId` + `expectedSessionId`), and dispatched into
    // `route_interrupt` without `INVALID_PARAMS` (-32602).
    if let Some(err) = stop_match_resp.error.as_ref() {
        assert_eq!(
            err.code,
            nexus_contracts::codes::NOT_FOUND,
            "matching chat.stop must pass InterruptRequest deserialization and reach agent interrupt, got {err:?}"
        );
        assert!(
            err.message.contains("s_target"),
            "expected agent interrupt lookup for s_target, got {err:?}"
        );
    } else {
        let stop_match_res = stop_match_resp.result.expect("matching stop result");
        assert_eq!(stop_match_res["status"], "done");
    }

    // 13. After `turn_end` (while turn is still held in `open_turns` awaiting `turn_recorded`),
    // `chat.stop` naming that turn returns `turn_ended` without sending `interrupt`.
    state.core_events.publish_live_piece(
        Some("a_target".to_string()),
        "s_target",
        None,
        None,
        Some("claude".to_string()),
        "turn_end",
        Some(1),
        None,
        Some("turn-active-99".to_string()),
        None,
        now(),
        json!({}),
    );
    let stop_ended_params = json!({
        "sessionId": "s_target",
        "turnId": "turn-active-99",
    });
    let stop_ended_payload = json!({
        "callId": "call-stop-ended",
        "method": "chat.stop",
        "params": stop_ended_params,
    });
    let stop_ended_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &stop_ended_payload,
        "nonce-stop-ended",
        now(),
    );
    let stop_ended_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-stop-ended",
            "method": "chat.stop",
            "params": stop_ended_params,
            "operatorProof": stop_ended_proof,
        }),
    )
    .await;
    assert!(
        stop_ended_resp.error.is_none(),
        "ended chat.stop failed: {:?}",
        stop_ended_resp.error
    );
    let stop_ended_res = stop_ended_resp.result.expect("ended stop result");
    assert_eq!(stop_ended_res["status"], "turn_ended");
    assert_eq!(stop_ended_res["requestedTurnId"], "turn-active-99");
    assert!(stop_ended_res["activeTurnId"].is_null());

    // 14. `chat.prompt` and `chat.compact` require valid operatorProof (never METHOD_NOT_FOUND),
    // reject empty prompt text, and route through Nexus's real prompt / compact spines.
    let unsigned_prompt = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-prompt-unsigned",
            "method": "chat.prompt",
            "params": { "sessionId": "s_target", "text": "hello" },
        }),
    )
    .await;
    assert!(unsigned_prompt
        .error
        .as_ref()
        .expect("unsigned chat.prompt must fail")
        .message
        .contains("missing_operator_proof"));

    let empty_prompt_payload = json!({
        "callId": "call-prompt-empty",
        "method": "chat.prompt",
        "params": { "sessionId": "s_target", "text": "   " },
    });
    let empty_prompt_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &empty_prompt_payload,
        "nonce-prompt-empty",
        now(),
    );
    let empty_prompt_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-prompt-empty",
            "method": "chat.prompt",
            "params": { "sessionId": "s_target", "text": "   " },
            "operatorProof": empty_prompt_proof,
        }),
    )
    .await;
    assert!(empty_prompt_resp
        .error
        .as_ref()
        .expect("blank chat.prompt must fail")
        .message
        .contains("non-empty text"));

    let valid_prompt_payload = json!({
        "callId": "call-prompt-1",
        "method": "chat.prompt",
        "params": { "sessionId": "s_target", "text": "direct session prompt" },
    });
    let valid_prompt_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &valid_prompt_payload,
        "nonce-prompt-1",
        now(),
    );
    let valid_prompt_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-prompt-1",
            "method": "chat.prompt",
            "params": { "sessionId": "s_target", "text": "direct session prompt" },
            "operatorProof": valid_prompt_proof,
        }),
    )
    .await;
    // In this unit fixture there is no live harness subprocess, so routing reaches `prompt`
    // (NOT METHOD_NOT_FOUND / proof failure).
    if let Some(err) = valid_prompt_resp.error.as_ref() {
        assert_ne!(err.code, nexus_contracts::codes::METHOD_NOT_FOUND);
        assert!(!err.message.contains("missing_operator_proof"));
        assert!(!err.message.contains("invalid_signature"));
    }

    let valid_compact_payload = json!({
        "callId": "call-compact-1",
        "method": "chat.compact",
        "params": { "sessionId": "s_target" },
    });
    let valid_compact_proof = sign_proof(
        &electron_key,
        &attestation,
        boot_id,
        "live.command",
        &valid_compact_payload,
        "nonce-compact-1",
        now(),
    );
    let valid_compact_resp = send_ipc_query(
        &sock,
        &token,
        None,
        "live.command",
        json!({
            "callId": "call-compact-1",
            "method": "chat.compact",
            "params": { "sessionId": "s_target" },
            "operatorProof": valid_compact_proof,
        }),
    )
    .await;
    if let Some(err) = valid_compact_resp.error.as_ref() {
        assert_ne!(err.code, nexus_contracts::codes::METHOD_NOT_FOUND);
        assert!(!err.message.contains("missing_operator_proof"));
    }

    // 15. `questions.pending` is operator-only (agents forbidden) and returns open items.
    let agent_q = send_ipc_query(
        &sock,
        &token,
        Some(agent_caller()),
        "questions.pending",
        json!({}),
    )
    .await;
    assert!(agent_q
        .error
        .as_ref()
        .expect("agent must not query questions.pending")
        .message
        .contains("agent_forbidden"));

    let op_q = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "questions.pending",
        json!({}),
    )
    .await;
    assert!(
        op_q.error.is_none(),
        "questions.pending failed: {:?}",
        op_q.error
    );
    let op_q_res = op_q.result.expect("questions.pending result");
    assert_eq!(op_q_res["ok"], true);
    assert!(op_q_res["items"].is_array());

    // 16. `question.answer` settles a real pending permission request in `hook_decisions`
    // and rejects duplicate replays cleanly with `already_settled`.
    if let Some(broker) = state.hook_decisions.clone() {
        let req_id = "perm-signed-1".to_string();
        let broker_task = broker.clone();
        let req_id_bg = req_id.clone();
        let perm_handle = tokio::spawn(async move {
            broker_task
                .request_permission_for_agent(
                    "a_target",
                    nexus_harness_core::PermissionRequestRecord {
                        request_id: req_id_bg,
                        session_id: "s_target".into(),
                        runtime_id: "s_target".into(),
                        harness: "claude".into(),
                        mode: nexus_harness_core::HarnessMode::Headed,
                        tool_call_id: "tu_1".into(),
                        tool_title: Some("Run cargo test".into()),
                        raw_input: Some(json!({ "command": "cargo test" })),
                        options: vec![
                            nexus_harness_core::PermissionOptionSpec {
                                option_id: "allow_once".into(),
                                name: "Allow once".into(),
                                kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
                            },
                            nexus_harness_core::PermissionOptionSpec {
                                option_id: "reject_once".into(),
                                name: "Deny".into(),
                                kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
                            },
                        ],
                        deadline_ms: Some(15_000),
                    },
                    None,
                )
                .await
        });

        // Wait briefly for the pending item to appear in `questions.pending`.
        let mut saw_pending = false;
        for _ in 0..30 {
            let pending = send_ipc_query(
                &sock,
                &token,
                Some(local_operator_caller()),
                "questions.pending",
                json!({ "sessionId": "s_target" }),
            )
            .await;
            if let Some(items) = pending.result.as_ref().and_then(|v| v["items"].as_array()) {
                if items.iter().any(|i| i["requestId"] == req_id) {
                    saw_pending = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            saw_pending,
            "pending permission must appear in questions.pending"
        );

        let qa_params = json!({
            "sessionId": "s_target",
            "requestId": req_id,
            "payload": {
                "method": "session/request_permission",
                "runtimeId": "s_target",
                "outcome": { "outcome": "selected", "optionId": "allow_once" },
            },
        });
        let qa_payload = json!({
            "callId": "call-qa-1",
            "method": "question.answer",
            "params": qa_params,
        });
        let qa_proof = sign_proof(
            &electron_key,
            &attestation,
            boot_id,
            "live.command",
            &qa_payload,
            "nonce-qa-1",
            now(),
        );
        let qa_resp = send_ipc_query(
            &sock,
            &token,
            None,
            "live.command",
            json!({
                "callId": "call-qa-1",
                "method": "question.answer",
                "params": qa_params,
                "operatorProof": qa_proof,
            }),
        )
        .await;
        assert!(
            qa_resp.error.is_none(),
            "question.answer failed: {:?}",
            qa_resp.error
        );
        let qa_res = qa_resp.result.expect("question.answer result");
        assert_eq!(qa_res["status"], "done");
        assert_eq!(qa_res["result"]["requestId"], req_id);
        assert_eq!(qa_res["result"]["selectedOptionId"], "allow_once");

        let outcome = perm_handle.await.expect("perm task").expect("perm outcome");
        assert!(matches!(
            outcome,
            nexus_harness_core::PermissionDecisionOutcome::Selected { ref option_id, .. }
                if option_id == "allow_once"
        ));
    }

    ipc.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_live_command_kind_dispatches_on_default_worker_stack() {
    let home = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(Store::open(":memory:").await.expect("in-memory store"));
    store.migrate().await.expect("migrate");

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    let boot_id = "boot-live-cmd-all-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc failed");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let electron_key = generate_signing_key();
    let pub_b64 = B64_STD.encode(electron_key.verifying_key().to_bytes());
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": pub_b64 }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let reg_result = reg.result.expect("register result");
    let attestation: OperatorKeyAttestation =
        serde_json::from_value(reg_result["attestation"].clone()).expect("parse attestation");

    let methods = daemon_ipc::all_live_command_methods();
    assert!(
        methods.len() >= 47,
        "expected full joined live.command method list, got {}",
        methods.len()
    );

    for (idx, method) in methods.iter().enumerate() {
        let call_id = format!("call-dispatch-{idx}-{method}");
        let payload = json!({
            "callId": call_id,
            "method": method,
            "params": {},
        });
        let proof = sign_proof(
            &electron_key,
            &attestation,
            boot_id,
            "live.command",
            &payload,
            &format!("nonce-dispatch-{idx}"),
            now(),
        );
        let resp = send_ipc_query(
            &sock,
            &token,
            None,
            "live.command",
            json!({
                "callId": call_id,
                "method": method,
                "params": {},
                "operatorProof": proof,
            }),
        )
        .await;
        assert_ne!(
            resp.error.as_ref().map(|e| e.code),
            Some(nexus_contracts::codes::METHOD_NOT_FOUND),
            "live.command method {method} was not dispatched: {:?}",
            resp.error
        );
    }

    ipc.shutdown().await;
}
