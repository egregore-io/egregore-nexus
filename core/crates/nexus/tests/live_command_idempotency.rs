//! Real-socket idempotency tests for signed `live.command` creation paths:
//! - Overlapping concurrent retries with the same `callId` and fresh proofs must coalesce
//!   and create at most one durable resource.
//! - A lost reply followed by a daemon restart (fresh `AppState` on the same SQLite database)
//!   must replay the committed outcome for the same `callId` without creating a duplicate,
//!   and must refuse reuse of the same `callId` with different parameters.

#![cfg(unix)]

use std::path::Path;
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
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, SessionId, Tier,
    DAEMON_IPC_PROTOCOL_VERSION,
};
use nexus_store::daemon_store::DaemonStore;
use nexus_store::repos::scheduled_jobs::{
    LiveCommandOutcomeRow, LiveCommandOutcomes, NewScheduledJob, ScheduledJobs,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, Sessions, Threads};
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

async fn send_ipc_query(
    sock_path: &Path,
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

fn sign_live_command(
    key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    boot_id: &str,
    call_id: &str,
    method: &str,
    params: &Value,
) -> Value {
    let target = json!({
        "callId": call_id,
        "method": method,
        "params": params,
    });
    let mut proof = SignedOperatorProof {
        daemon_boot_id: boot_id.to_string(),
        action: "live.command".to_string(),
        target_digest: canonical_target_digest(&target),
        nonce: format!("nonce-{}", uuid::Uuid::new_v4().simple()),
        issued_at_ms: now(),
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    json!({
        "callId": call_id,
        "method": method,
        "params": params,
        "operatorProof": serde_json::to_value(proof).unwrap(),
    })
}

async fn register_operator(sock: &Path, token: &str) -> (SigningKey, OperatorKeyAttestation) {
    let key = generate_signing_key();
    let pub_b64 = B64_STD.encode(key.verifying_key().to_bytes());
    let reg = send_ipc_query(
        sock,
        token,
        Some(local_operator_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": pub_b64 }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone())
            .expect("parse attestation");
    (key, att)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jobs_create_overlapping_retries_create_single_reminder() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store.migrate().await.unwrap();

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire(store.clone(), &cfg)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let boot_id = "boot-idemp-overlap-1";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    let (key, att) = register_operator(&sock, &token).await;

    let call_id = "call-overlap-reminder";
    let params = json!({
        "name": "Morning check",
        "target": "#general",
        "delivery": "quiet",
        "message": "check status",
        "scheduleKind": "interval",
        "intervalSecs": 3600,
    });

    // Fire 6 concurrent live.command jobs.create requests with the same callId and fresh proofs.
    let mut handles = Vec::new();
    for _ in 0..6 {
        let sock = sock.clone();
        let token = token.clone();
        let req = sign_live_command(&key, &att, boot_id, call_id, "jobs.create", &params);
        handles.push(tokio::spawn(async move {
            send_ipc_query(
                &sock,
                &token,
                Some(local_operator_caller()),
                "live.command",
                req,
            )
            .await
        }));
    }

    let mut job_ids = Vec::new();
    for handle in handles {
        let resp = handle.await.expect("join concurrent caller");
        assert!(
            resp.error.is_none(),
            "overlapping jobs.create failed: {:?}",
            resp.error
        );
        let result = resp.result.expect("jobs.create outcome");
        assert_eq!(result["ok"], true);
        let job_id = result["result"]["job"]["id"]
            .as_str()
            .expect("created job id")
            .to_string();
        job_ids.push(job_id);
    }

    let first_id = &job_ids[0];
    assert!(
        job_ids.iter().all(|id| id == first_id),
        "all overlapping retries must return the same job id, got: {:?}",
        job_ids
    );

    let jobs = ScheduledJobs::new(&store).list().await.unwrap();
    assert_eq!(
        jobs.len(),
        1,
        "overlapping same-callId jobs.create must create exactly one job, found {}",
        jobs.len()
    );
    assert_eq!(&jobs[0].id, first_id);

    // Same callId with different params must be refused.
    let mutated_params = json!({
        "name": "Morning check",
        "target": "#general",
        "delivery": "quiet",
        "message": "different reminder message",
        "scheduleKind": "interval",
        "intervalSecs": 3600,
    });
    let mismatch_req =
        sign_live_command(&key, &att, boot_id, call_id, "jobs.create", &mutated_params);
    let mismatch = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        mismatch_req,
    )
    .await;
    assert!(
        mismatch.error.is_some(),
        "reusing callId with different params must fail"
    );
    assert_eq!(ScheduledJobs::new(&store).list().await.unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_create_and_thread_new_survive_lost_reply_across_restart() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");

    let job_call_id = "call-restart-reminder";
    let job_params = json!({
        "name": "Nightly backup check",
        "target": "#ops",
        "delivery": "wake",
        "message": "verify backups",
        "scheduleKind": "interval",
        "intervalSecs": 7200,
    });
    let thread_call_id = "call-restart-thread";
    let thread_params = json!({
        "name": "release-coordination",
    });

    // Boot 1: commit both jobs.create and thread.new, then drop daemon before reply reaches client.
    let first_job_id = {
        let store = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
        store.migrate().await.unwrap();
        let mut cfg = Config::default();
        cfg.db_path = db_path.to_string_lossy().into_owned();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-idemp-restart-1";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc boot 1");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let job_req =
            sign_live_command(&key, &att, boot_id, job_call_id, "jobs.create", &job_params);
        let job_resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            job_req,
        )
        .await;
        assert!(
            job_resp.error.is_none(),
            "boot 1 jobs.create failed: {:?}",
            job_resp.error
        );
        let job_id = job_resp.result.unwrap()["result"]["job"]["id"]
            .as_str()
            .expect("boot 1 job id")
            .to_string();

        let thread_req = sign_live_command(
            &key,
            &att,
            boot_id,
            thread_call_id,
            "thread.new",
            &thread_params,
        );
        let thread_resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            thread_req,
        )
        .await;
        assert!(
            thread_resp.error.is_none(),
            "boot 1 thread.new failed: {:?}",
            thread_resp.error
        );

        drop(ipc);
        job_id
    };

    // Boot 2: fresh AppState + fresh in-memory OperatorProofService on the same SQLite database.
    let store2 = Arc::new(Store::open(db_path.to_str().unwrap()).await.unwrap());
    store2.migrate().await.unwrap();
    let mut cfg2 = Config::default();
    cfg2.db_path = db_path.to_string_lossy().into_owned();
    let state2 = AppState::wire(store2.clone(), &cfg2)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state2.wait_for_runtime_identity_ready().await.unwrap();

    let boot_id2 = "boot-idemp-restart-2";
    let ipc2 = daemon_ipc::spawn_daemon_ipc(state2.clone(), boot_id2.into(), home.path())
        .expect("spawn_daemon_ipc boot 2");
    let sock2 = ipc2.endpoint().path.clone();
    let token2 = ipc2.endpoint().token.clone();
    let (key2, att2) = register_operator(&sock2, &token2).await;

    // Retry jobs.create with the same callId + fresh Boot 2 proof.
    let retry_job_req = sign_live_command(
        &key2,
        &att2,
        boot_id2,
        job_call_id,
        "jobs.create",
        &job_params,
    );
    let retry_job_resp = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command",
        retry_job_req,
    )
    .await;
    assert!(
        retry_job_resp.error.is_none(),
        "boot 2 retry jobs.create failed: {:?}",
        retry_job_resp.error
    );
    let retry_job_id = retry_job_resp.result.unwrap()["result"]["job"]["id"]
        .as_str()
        .expect("boot 2 job id")
        .to_string();
    assert_eq!(
        retry_job_id, first_job_id,
        "retry across restart must return the original job id"
    );

    let jobs_after = ScheduledJobs::new(&store2).list().await.unwrap();
    assert_eq!(
        jobs_after.len(),
        1,
        "retry across restart must not create a duplicate scheduled job, found {}",
        jobs_after.len()
    );

    // Same callId with different params after restart must be refused.
    let mutated_job_params = json!({
        "name": "Nightly backup check",
        "target": "#ops",
        "delivery": "wake",
        "message": "tampered body",
        "scheduleKind": "interval",
        "intervalSecs": 7200,
    });
    let mismatch_req = sign_live_command(
        &key2,
        &att2,
        boot_id2,
        job_call_id,
        "jobs.create",
        &mutated_job_params,
    );
    let mismatch_resp = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command",
        mismatch_req,
    )
    .await;
    assert!(
        mismatch_resp.error.is_some(),
        "reusing persisted callId with different params across restart must fail"
    );
    assert_eq!(ScheduledJobs::new(&store2).list().await.unwrap().len(), 1);

    // Retry thread.new with the same callId across restart -> returns original ok outcome cleanly.
    let retry_thread_req = sign_live_command(
        &key2,
        &att2,
        boot_id2,
        thread_call_id,
        "thread.new",
        &thread_params,
    );
    let retry_thread_resp = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command",
        retry_thread_req,
    )
    .await;
    assert!(
        retry_thread_resp.error.is_none(),
        "boot 2 retry thread.new must return stored outcome, got: {:?}",
        retry_thread_resp.error
    );
    assert!(Threads::new(&store2)
        .find_any_by_name("release-coordination")
        .await
        .unwrap()
        .is_some());
}

fn sign_live_command_status(
    key: &SigningKey,
    attestation: &OperatorKeyAttestation,
    boot_id: &str,
    call_id: &str,
) -> Value {
    let target = json!({ "callId": call_id });
    let mut proof = SignedOperatorProof {
        daemon_boot_id: boot_id.to_string(),
        action: "live.command.status".to_string(),
        target_digest: canonical_target_digest(&target),
        nonce: format!("nonce-status-{}", uuid::Uuid::new_v4().simple()),
        issued_at_ms: now(),
        attestation: attestation.clone(),
        sig: String::new(),
    };
    let sig = key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    json!({
        "callId": call_id,
        "operatorProof": serde_json::to_value(proof).unwrap(),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_store_upgrade_from_legacy_transport_creates_outcomes_and_deduplicates_jobs() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let db_str = db_path.to_str().unwrap();

    // Seed an existing split store whose transport.db is already marked v0.1.0_transport
    // and holds an existing scheduled job, but lacks the newer live_command_outcomes table
    // (exact state of an upgraded pre-outcomes split store).
    {
        let ds = DaemonStore::open(db_str).await.unwrap();
        let compat = Arc::new(ds.compatibility_store());
        let ts = now();
        ScheduledJobs::new(&compat)
            .create(NewScheduledJob {
                id: "job_preexisting".into(),
                name: "Existing reminder".into(),
                target: "#ops".into(),
                delivery: "quiet".into(),
                message: "pre-upgrade check".into(),
                schedule_kind: "interval".into(),
                interval_secs: Some(3600),
                clock_hour: None,
                clock_minute: None,
                weekdays: Vec::new(),
                run_at_ms: None,
                time_zone: "UTC".into(),
                misfire_policy: "skip".into(),
                owner_actor_id: "local-operator".into(),
                allowed_actors: Vec::new(),
                enabled: true,
                next_run_at_ms: Some(ts + 3_600_000),
                now_ms: ts,
            })
            .await
            .unwrap();
        ds.transport()
            .conn
            .execute("DROP TABLE IF EXISTS live_command_outcomes", ())
            .await
            .unwrap();
    }

    let call_id = "call-split-upgrade-job";
    let job_params = json!({
        "name": "Post-upgrade reminder",
        "target": "#ops",
        "delivery": "quiet",
        "message": "check after split upgrade",
        "scheduleKind": "interval",
        "intervalSecs": 1800,
    });
    let thread_call_id = "call-split-upgrade-thread";
    let thread_params = json!({ "name": "split-upgrade-channel" });

    // Upgrade boot 1: reopen existing split store, create job + thread atomically.
    let created_job_id = {
        let ds = DaemonStore::open(db_str).await.unwrap();
        let store = Arc::new(ds.compatibility_store());
        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-split-upgrade-1";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc split boot 1");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, call_id, "jobs.create", &job_params),
        )
        .await;
        assert!(
            resp.error.is_none(),
            "jobs.create must succeed after upgrading an existing split store, got: {:?}",
            resp.error
        );
        let jid = resp.result.unwrap()["result"]["job"]["id"]
            .as_str()
            .expect("created job id")
            .to_string();

        let t_resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(
                &key,
                &att,
                boot_id,
                thread_call_id,
                "thread.new",
                &thread_params,
            ),
        )
        .await;
        assert!(
            t_resp.error.is_none(),
            "thread.new must succeed on upgraded split store, got: {:?}",
            t_resp.error
        );

        let jobs = ScheduledJobs::new(&store).list().await.unwrap();
        assert_eq!(
            jobs.len(),
            2,
            "pre-existing + newly created job must both be present"
        );
        assert!(jobs.iter().any(|j| j.id == "job_preexisting"));
        assert!(jobs.iter().any(|j| j.id == jid));
        drop(ipc);
        jid
    };

    // Upgrade boot 2: retry same callIds across restart on the same split store.
    {
        let ds = DaemonStore::open(db_str).await.unwrap();
        let store = Arc::new(ds.compatibility_store());
        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-split-upgrade-2";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc split boot 2");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let retry = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, call_id, "jobs.create", &job_params),
        )
        .await;
        assert!(
            retry.error.is_none(),
            "split retry failed: {:?}",
            retry.error
        );
        assert_eq!(
            retry.result.unwrap()["result"]["job"]["id"].as_str(),
            Some(created_job_id.as_str())
        );
        assert_eq!(ScheduledJobs::new(&store).list().await.unwrap().len(), 2);

        let retry_thread = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(
                &key,
                &att,
                boot_id,
                thread_call_id,
                "thread.new",
                &thread_params,
            ),
        )
        .await;
        assert!(
            retry_thread.error.is_none(),
            "split thread.new retry failed: {:?}",
            retry_thread.error
        );
        drop(ipc);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_send_persists_terminal_outcome_and_reconciles_checking_across_restart() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let db_str = db_path.to_str().unwrap();

    let ok_call_id = "call-chat-send-done";
    let ok_params = json!({
        "agentId": "a_chat_target",
        "name": "chat-target",
        "text": "hello persisted terminal send",
    });
    let rej_call_id = "call-chat-send-rejected";
    let rej_params = json!({
        "name": "nonexistent-target-agent",
        "text": "should be rejected",
    });
    let stale_call_id = "call-chat-send-stale-checking";
    let stale_params = json!({
        "agentId": "a_chat_target",
        "name": "chat-target",
        "text": "retry after crash before send",
    });

    // Boot 1: seed target agent, run one succeeding chat.send and one rejected chat.send,
    // wait for both background deliveries to settle, and also plant a stale "checking" row
    // simulating a crash before dispatch.
    let first_message_id = {
        let ds = DaemonStore::open(db_str).await.unwrap();
        let store = Arc::new(ds.compatibility_store());
        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_chat_target".into(),
                project: "default".into(),
                name: Some("chat-target".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();
        AgentRuntimes::new(&store)
            .create(NewAgentRuntime {
                runtime_id: "s_chat_target".into(),
                agent_id: "a_chat_target".into(),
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
                session_id: SessionId("s_chat_target".into()),
                name: Some("chat-target".into()),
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
        Sessions::new(&store)
            .set_agent_id(&SessionId("s_chat_target".into()), "a_chat_target")
            .await
            .unwrap();

        let boot_id = "boot-chat-send-1";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc chat boot 1");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let ok_resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, ok_call_id, "chat.send", &ok_params),
        )
        .await;
        assert!(ok_resp.error.is_none());
        assert_eq!(ok_resp.result.unwrap()["status"], "checking");

        let rej_resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, rej_call_id, "chat.send", &rej_params),
        )
        .await;
        assert!(rej_resp.error.is_none());
        assert_eq!(rej_resp.result.unwrap()["status"], "checking");

        // Wait for both background tasks to reach terminal states in boot 1.
        let mut msg_id = None;
        let mut saw_rejected = false;
        for _ in 0..50 {
            let st_ok = send_ipc_query(
                &sock,
                &token,
                Some(local_operator_caller()),
                "live.command.status",
                sign_live_command_status(&key, &att, boot_id, ok_call_id),
            )
            .await;
            if st_ok
                .result
                .as_ref()
                .and_then(|v| v["outcome"]["status"].as_str())
                == Some("done")
            {
                msg_id = st_ok
                    .result
                    .as_ref()
                    .and_then(|v| v["outcome"]["result"]["messageId"].as_str())
                    .map(str::to_string);
            }
            let st_rej = send_ipc_query(
                &sock,
                &token,
                Some(local_operator_caller()),
                "live.command.status",
                sign_live_command_status(&key, &att, boot_id, rej_call_id),
            )
            .await;
            if st_rej
                .result
                .as_ref()
                .and_then(|v| v["outcome"]["status"].as_str())
                == Some("rejected")
            {
                saw_rejected = true;
            }
            if msg_id.is_some() && saw_rejected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        assert!(msg_id.is_some(), "boot 1 chat.send must finish with done");
        assert!(
            saw_rejected,
            "boot 1 invalid chat.send must finish with rejected"
        );

        // Plant a stale non-terminal "checking" row (simulating crash before send committed).
        let stale_digest = canonical_target_digest(&json!({
            "callId": stale_call_id,
            "method": "chat.send",
            "params": stale_params,
        }));
        LiveCommandOutcomes::new(&store)
            .record_if_absent(&LiveCommandOutcomeRow {
                call_id: stale_call_id.into(),
                method: "chat.send".into(),
                target_digest: stale_digest,
                resource_id: None,
                outcome_json: json!({
                    "ok": true,
                    "callId": stale_call_id,
                    "status": "checking",
                    "message": "being checked",
                })
                .to_string(),
                created_at_ms: now(),
            })
            .await
            .unwrap();

        drop(ipc);
        msg_id.unwrap()
    };

    // Boot 2: fresh AppState on the same split store.
    let ds2 = DaemonStore::open(db_str).await.unwrap();
    let store2 = Arc::new(ds2.compatibility_store());
    let mut cfg2 = Config::default();
    cfg2.db_path = db_str.to_string();
    let state2 = AppState::wire(store2.clone(), &cfg2)
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state2.wait_for_runtime_identity_ready().await.unwrap();

    // Re-register target's boot-ephemeral session row in Boot 2 (split-store boot clears
    // prior-boot `sessions`/`live_sessions` until agents come back online).
    Sessions::new(&store2)
        .create(NewSession {
            session_id: SessionId("s_chat_target".into()),
            name: Some("chat-target".into()),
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
    Sessions::new(&store2)
        .set_agent_id(&SessionId("s_chat_target".into()), "a_chat_target")
        .await
        .unwrap();

    let boot_id2 = "boot-chat-send-2";
    let ipc2 = daemon_ipc::spawn_daemon_ipc(state2.clone(), boot_id2.into(), home.path())
        .expect("spawn_daemon_ipc chat boot 2");
    let sock2 = ipc2.endpoint().path.clone();
    let token2 = ipc2.endpoint().token.clone();
    let (key2, att2) = register_operator(&sock2, &token2).await;

    // 1. Succeeded chat.send must report terminal "done" across restart, never "checking".
    let status_ok = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key2, &att2, boot_id2, ok_call_id),
    )
    .await;
    let status_ok_val = status_ok.result.unwrap();
    assert_eq!(status_ok_val["found"], true);
    assert_eq!(
        status_ok_val["outcome"]["status"], "done",
        "succeeded chat.send must not stick on checking across restart: {status_ok_val}"
    );
    assert_eq!(
        status_ok_val["outcome"]["result"]["messageId"].as_str(),
        Some(first_message_id.as_str())
    );

    let retry_ok = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key2, &att2, boot_id2, ok_call_id, "chat.send", &ok_params),
    )
    .await;
    assert_eq!(
        retry_ok.result.as_ref().and_then(|v| v["status"].as_str()),
        Some("done"),
        "retrying succeeded chat.send after restart must return terminal done: {:?}",
        retry_ok
    );

    // 2. Rejected chat.send must report terminal "rejected" across restart, never "checking".
    let status_rej = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key2, &att2, boot_id2, rej_call_id),
    )
    .await;
    let status_rej_val = status_rej.result.unwrap();
    assert_eq!(status_rej_val["found"], true);
    assert_eq!(
        status_rej_val["outcome"]["status"], "rejected",
        "rejected chat.send must not stick on checking across restart: {status_rej_val}"
    );

    // 3. Crash before dispatch (stale "checking" with no committed message) must NOT stay
    //    permanently "checking" — status reconciles to found=false and retry delivers once.
    let status_stale = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key2, &att2, boot_id2, stale_call_id),
    )
    .await;
    let status_stale_val = status_stale.result.unwrap();
    assert_eq!(
        status_stale_val["found"], false,
        "unsent stale checking row must reconcile to found=false, got: {status_stale_val}"
    );

    let retry_stale = send_ipc_query(
        &sock2,
        &token2,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key2,
            &att2,
            boot_id2,
            stale_call_id,
            "chat.send",
            &stale_params,
        ),
    )
    .await;
    assert!(retry_stale.error.is_none());
    let mut delivered_after_retry = false;
    let mut last_status = Value::Null;
    for _ in 0..50 {
        let st = send_ipc_query(
            &sock2,
            &token2,
            Some(local_operator_caller()),
            "live.command.status",
            sign_live_command_status(&key2, &att2, boot_id2, stale_call_id),
        )
        .await;
        last_status = st.result.clone().unwrap_or(Value::Null);
        if last_status["outcome"]["status"].as_str() == Some("done") {
            delivered_after_retry = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    assert!(
        delivered_after_retry,
        "retrying an unsent chat.send after crash must actually deliver and settle to done, last status: {last_status}"
    );
    drop(ipc2);
}
