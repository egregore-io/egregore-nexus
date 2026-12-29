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
use nexus::daemon::core_events::{CoreEventFilter, EVENT_LIVE_THREAD};
use nexus::daemon::daemon_ipc;
use nexus::daemon::operator_proof::{
    canonical_target_digest, OperatorKeyAttestation, SignedOperatorProof,
};
use nexus_agent::{AdapterRegistry, MockAdapter};
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{
    DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, HarnessId, Kind,
    SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION,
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

async fn register_operator(
    sock: &Path,
    token: &str,
) -> (SigningKey, OperatorKeyAttestation) {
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
        assert!(resp.error.is_none(), "overlapping jobs.create failed: {:?}", resp.error);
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
    let mismatch_req = sign_live_command(
        &key,
        &att,
        boot_id,
        call_id,
        "jobs.create",
        &mutated_params,
    );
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
        assert!(job_resp.error.is_none(), "boot 1 jobs.create failed: {:?}", job_resp.error);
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
        assert_eq!(jobs.len(), 2, "pre-existing + newly created job must both be present");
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
        assert!(retry.error.is_none(), "split retry failed: {:?}", retry.error);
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
            if st_ok.result.as_ref().and_then(|v| v["outcome"]["status"].as_str()) == Some("done") {
                msg_id = st_ok.result.as_ref()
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
            if st_rej.result.as_ref().and_then(|v| v["outcome"]["status"].as_str())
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
        assert!(saw_rejected, "boot 1 invalid chat.send must finish with rejected");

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn thread_new_split_store_crash_before_routing_repairs_and_emits_thread_created() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let db_str = db_path.to_str().unwrap();

    // Boot 1 on a split store: create a real member agent and create a channel via live.command,
    // observing both WsEvent::ThreadCreated and live.thread (oldName must be null, never threadId).
    let crashed_call_id = "call-thread-split-crash";
    let crashed_name = "split-crash-channel";
    let crashed_params = json!({ "name": crashed_name, "members": ["member-alpha"] });
    let normal_call_id = "call-thread-normal";
    let normal_name = "normal-channel";
    let normal_params = json!({ "name": normal_name, "members": ["member-alpha"] });

    {
        let ds = DaemonStore::open(db_str).await.unwrap();
        let store = Arc::new(ds.compatibility_store());
        assert!(store.has_split_authority(), "expected split store");
        Agents::new(&store)
            .create(NewAgent {
                agent_id: "a_member_alpha".into(),
                project: "default".into(),
                name: Some("member-alpha".into()),
                default_harness: Some("claude".into()),
                role: None,
                tier: Some("agent".into()),
                owner: None,
            })
            .await
            .unwrap();

        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let mut ws_rx = state.ws.subscribe();
        let (live_sub, _snap) = state.core_events.subscribe(CoreEventFilter {
            events: std::iter::once(EVENT_LIVE_THREAD.to_string()).collect(),
            sessions: None,
            agents: None,
        });

        let boot_id = "boot-thread-crash-1";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc thread boot 1");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, normal_call_id, "thread.new", &normal_params),
        )
        .await;
        assert!(resp.error.is_none(), "thread.new failed: {:?}", resp.error);

        // Verify live.thread carries threadId and oldName == null (never threadId as oldName).
        let live_ev = tokio::time::timeout(Duration::from_secs(2), live_sub.next())
            .await
            .expect("live.thread frame");
        let live_json = live_ev.to_wire_json();
        assert_eq!(live_json["event"], EVENT_LIVE_THREAD);
        assert_eq!(live_json["data"]["action"], "created");
        assert_eq!(live_json["data"]["name"], normal_name);
        assert!(
            live_json["data"]["threadId"].as_str().is_some_and(|s| !s.is_empty()),
            "live.thread created must carry threadId: {live_json}"
        );
        assert!(
            live_json["data"]["oldName"].is_null(),
            "live.thread created must NOT pass threadId as oldName: {live_json}"
        );

        // Verify WsEvent::ThreadCreated was emitted (parity with nexus-bus::Bus::create_thread).
        let mut saw_thread_created = false;
        while let Ok(Ok(note)) =
            tokio::time::timeout(Duration::from_millis(200), ws_rx.recv()).await
        {
            if note.method == "thread.created" {
                saw_thread_created = true;
                break;
            }
        }
        assert!(
            saw_thread_created,
            "live.command thread.new must emit WsEvent::ThreadCreated"
        );

        // Simulate crash strictly after transport.db commit (threads + thread_members +
        // live_command_outcomes committed) and BEFORE split routing_threads / routing_thread_members
        // were written to identity.db.
        let crashed_target_digest = canonical_target_digest(&json!({
            "callId": crashed_call_id,
            "method": "thread.new",
            "params": crashed_params,
        }));
        let crashed_tid = nexus_common::new_thread_id();
        let outcome_json = serde_json::to_string(&json!({
            "ok": true,
            "callId": crashed_call_id,
            "status": "done",
            "result": Value::Null,
        }))
        .unwrap();
        let ts = now();
        store
            .conn
            .execute(
                "INSERT INTO threads (thread_id, name, project, created_by, created_at, archived_at) \
                 VALUES (?1, ?2, 'default', 'Local Operator', ?3, NULL)",
                libsql::params![crashed_tid.0.as_str(), crashed_name, ts],
            )
            .await
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO thread_members (thread_id, session_name, agent_id, joined_at) \
                 VALUES (?1, 'Local Operator', NULL, ?2)",
                libsql::params![crashed_tid.0.as_str(), ts],
            )
            .await
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO thread_members (thread_id, session_name, agent_id, joined_at) \
                 VALUES (?1, 'member-alpha', 'a_member_alpha', ?2)",
                libsql::params![crashed_tid.0.as_str(), ts],
            )
            .await
            .unwrap();
        LiveCommandOutcomes::new(&store)
            .upsert(&LiveCommandOutcomeRow {
                call_id: crashed_call_id.to_string(),
                method: "thread.new".to_string(),
                target_digest: crashed_target_digest,
                resource_id: Some(crashed_tid.0.clone()),
                outcome_json,
                created_at_ms: ts,
            })
            .await
            .unwrap();
        drop(ipc);
    }

    // Boot 2: replay thread.new with crashed_call_id and query channels.list.
    // Must repair split routing_threads + routing_thread_members instead of returning done
    // while leaving the channel missing in channels.list.
    {
        let ds = DaemonStore::open(db_str).await.unwrap();
        let store = Arc::new(ds.compatibility_store());
        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-thread-crash-2";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc thread boot 2");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let replay = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, crashed_call_id, "thread.new", &crashed_params),
        )
        .await;
        assert!(replay.error.is_none(), "thread.new replay failed: {:?}", replay.error);

        let channels = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "channels.list",
            json!({}),
        )
        .await;
        assert!(channels.error.is_none(), "channels.list failed: {:?}", channels.error);
        let list = channels.result.unwrap()["threads"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let found = list
            .iter()
            .find(|c| c["name"].as_str() == Some(crashed_name))
            .expect("split-crash channel must be repaired and visible in channels.list");
        let member_names: Vec<&str> = found["members"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|m| m.as_str().or_else(|| m["name"].as_str()))
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            member_names.contains(&"member-alpha"),
            "split-crash channel must preserve initial members in routing_thread_members, got: {found}"
        );
        drop(ipc);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chat_send_recovers_after_crash_when_idempotency_key_differs_from_call_id() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let db_str = db_path.to_str().unwrap();

    let call_id_cmid = "call-send-c1";
    let client_msg_id = "cmid-m1";
    let params_cmid = json!({
        "name": "chat-target",
        "text": "hello under distinct clientMessageId",
        "clientMessageId": client_msg_id,
    });

    let call_id_explicit = "call-send-c2";
    let explicit_key = "idem-explicit-k2";
    let params_explicit = json!({
        "to": { "verb": "dm", "name": "chat-target" },
        "body": "hello under explicit idempotencyKey",
        "idempotencyKey": explicit_key,
    });

    // Boot 1: send both messages, wait for commit in `messages`, then simulate a crash
    // strictly after `messages` commit and BEFORE terminal outcome upsert by reverting
    // `live_command_outcomes` to its pre-commit state (deleted terminal row / checking row).
    let (msg_id_1, msg_id_2) = {
        let store = Arc::new(Store::open(db_str).await.unwrap());
        store.migrate().await.unwrap();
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

        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-send-key-1";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc send boot 1");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let r1 = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, call_id_cmid, "chat.send", &params_cmid),
        )
        .await;
        assert!(r1.error.is_none());
        let r2 = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, call_id_explicit, "chat.send", &params_explicit),
        )
        .await;
        assert!(r2.error.is_none());

        let mut mid1 = None;
        let mut mid2 = None;
        for _ in 0..50 {
            if mid1.is_none() {
                mid1 = LiveCommandOutcomes::new(&store)
                    .find_committed_operator_message_by_idempotency_key("local-operator", client_msg_id)
                    .await
                    .unwrap();
            }
            if mid2.is_none() {
                mid2 = LiveCommandOutcomes::new(&store)
                    .find_committed_operator_message_by_idempotency_key("local-operator", explicit_key)
                    .await
                    .unwrap();
            }
            if mid1.is_some() && mid2.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let mid1 = mid1.expect("message 1 must commit under clientMessageId");
        let mid2 = mid2.expect("message 2 must commit under explicit idempotencyKey");

        // Simulate crash strictly after `messages` commit and BEFORE the background task wrote
        // the terminal "done" row: revert both persisted rows back to pre-terminal "checking"
        // (preserving whatever resource_id dispatch_chat_send wrote before send).
        for cid in [call_id_cmid, call_id_explicit] {
            if let Some(mut row) = LiveCommandOutcomes::new(&store).get(cid).await.unwrap() {
                // Only keep what would have existed before terminal upsert: if dispatch_chat_send
                // didn't persist checking with the idempotency key, simulate lost post-send write.
                if row.resource_id.as_deref() == Some(mid1.as_str())
                    || row.resource_id.as_deref() == Some(mid2.as_str())
                {
                    row.outcome_json = serde_json::to_string(&json!({
                        "ok": true,
                        "callId": cid,
                        "status": "checking",
                        "message": "being checked",
                    }))
                    .unwrap();
                    // Keep any non-message idempotency key stored in outcome metadata if present;
                    // clear message_id from resource_id to simulate pre-terminal state.
                    row.resource_id = None;
                    LiveCommandOutcomes::new(&store).upsert(&row).await.unwrap();
                }
            }
        }
        // Also simulate total absence of terminal write by deleting outcome row for call_id_explicit
        // when the message itself wasn't tagged with callId.
        LiveCommandOutcomes::new(&store)
            .delete(call_id_explicit)
            .await
            .unwrap();
        drop(ipc);
        (mid1, mid2)
    };

    // Boot 2: fresh AppState on same DB -> live.command.status(C) must recover BOTH committed
    // messages even though clientMessageId / idempotencyKey differed from callId!
    {
        let store = Arc::new(Store::open(db_str).await.unwrap());
        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire(store.clone(), &cfg)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-send-key-2";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc send boot 2");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let st1 = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command.status",
            sign_live_command_status(&key, &att, boot_id, call_id_cmid),
        )
        .await
        .result
        .unwrap();
        assert_eq!(
            st1["found"], true,
            "status(callId) must recover committed chat.send when clientMessageId != callId: {st1}"
        );
        assert_eq!(st1["outcome"]["status"], "done");
        assert_eq!(st1["outcome"]["result"]["messageId"].as_str(), Some(msg_id_1.as_str()));

        let st2 = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command.status",
            sign_live_command_status(&key, &att, boot_id, call_id_explicit),
        )
        .await
        .result
        .unwrap();
        assert_eq!(
            st2["found"], true,
            "status(callId) must recover committed chat.send when explicit idempotencyKey != callId: {st2}"
        );
        assert_eq!(st2["outcome"]["status"], "done");
        assert_eq!(st2["outcome"]["result"]["messageId"].as_str(), Some(msg_id_2.as_str()));
        drop(ipc);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agent_spawn_unnamed_commits_outcome_atomically_with_registration_and_never_duplicates() {
    let home = tempfile::tempdir().unwrap();
    let cwd = home.path().join("cwd");
    std::fs::create_dir_all(&cwd).unwrap();
    let db_path = home.path().join("nexus.db");
    let db_str = db_path.to_str().unwrap();

    let call_id = "call-unnamed-spawn-1";
    let spawn_params = json!({
        "kind": "claude",
        "headless": true,
        "cwd": cwd.to_string_lossy(),
    });

    let boot1_launches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let spawned_session_id = {
        let store = Arc::new(Store::open(db_str).await.unwrap());
        store.migrate().await.unwrap();

        let mut registry = AdapterRegistry::new();
        let counter = boot1_launches.clone();
        registry.register(
            &HarnessId::new("claude").unwrap(),
            Arc::new(move |_| {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Arc::new(MockAdapter::new())
            }),
        );

        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire_pty_with_registry(store.clone(), &cfg, registry)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.skip_revive_readiness_for_test();
        state.wait_for_runtime_identity_ready().await.unwrap();

        // Observe WsEvent::AgentSpawned emitted inside bind_member (BEFORE launch_agent returns
        // to live_command.rs's post-dispatch handler) and verify live_command_outcomes ALREADY
        // contains the committed outcome at that exact instant!
        let mut ws_rx = state.ws.subscribe();
        let store_check = store.clone();
        let call_id_check = call_id.to_string();
        let observed_at_spawn = tokio::spawn(async move {
            while let Ok(note) = ws_rx.recv().await {
                if note.method == "agent.spawned" {
                    let row = LiveCommandOutcomes::new(&store_check)
                        .get(&call_id_check)
                        .await
                        .unwrap();
                    return row;
                }
            }
            None
        });

        let boot_id = "boot-unnamed-spawn-1";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc spawn boot 1");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let resp = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, call_id, "agent.spawn", &spawn_params),
        )
        .await;
        assert!(resp.error.is_none(), "agent.spawn failed: {:?}", resp.error);
        let sid = resp.result.unwrap()["result"]["sessionId"]
            .as_str()
            .expect("spawned sessionId")
            .to_string();

        let outcome_at_spawn = tokio::time::timeout(Duration::from_secs(2), observed_at_spawn)
            .await
            .expect("agent.spawned observer timeout")
            .unwrap();
        assert!(
            outcome_at_spawn.is_some(),
            "agent.spawn must commit live_command_outcomes atomically with registration (before launch_agent returns)"
        );
        let row = outcome_at_spawn.unwrap();
        assert_eq!(row.resource_id.as_deref(), Some(sid.as_str()));
        assert_eq!(boot1_launches.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop(ipc);
        sid
    };

    // Boot 2: fresh AppState on same DB -> retry same unnamed agent.spawn callId must replay
    // the exact sessionId with ZERO second launch!
    {
        let store = Arc::new(Store::open(db_str).await.unwrap());
        let boot2_launches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut registry = AdapterRegistry::new();
        let counter = boot2_launches.clone();
        registry.register(
            &HarnessId::new("claude").unwrap(),
            Arc::new(move |_| {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Arc::new(MockAdapter::new())
            }),
        );

        let mut cfg = Config::default();
        cfg.db_path = db_str.to_string();
        let state = AppState::wire_pty_with_registry(store.clone(), &cfg, registry)
            .with_nexus_home(home.path().to_string_lossy().into_owned());
        state.skip_revive_readiness_for_test();
        state.wait_for_runtime_identity_ready().await.unwrap();

        let boot_id = "boot-unnamed-spawn-2";
        let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
            .expect("spawn_daemon_ipc spawn boot 2");
        let sock = ipc.endpoint().path.clone();
        let token = ipc.endpoint().token.clone();
        let (key, att) = register_operator(&sock, &token).await;

        let retry = send_ipc_query(
            &sock,
            &token,
            Some(local_operator_caller()),
            "live.command",
            sign_live_command(&key, &att, boot_id, call_id, "agent.spawn", &spawn_params),
        )
        .await;
        assert!(retry.error.is_none(), "unnamed spawn retry failed: {:?}", retry.error);
        assert_eq!(
            retry.result.unwrap()["result"]["sessionId"].as_str(),
            Some(spawned_session_id.as_str())
        );
        assert_eq!(
            boot2_launches.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "retrying unnamed agent.spawn across restart must never launch a second agent"
        );
        drop(ipc);
    }
}

#[tokio::test]
async fn live_command_status_preserves_in_flight_agent_spawn_guard() {
    use nexus_store::repos::scheduled_jobs::{LiveCommandOutcomeRow, LiveCommandOutcomes};

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nexus.db");
    let store = Arc::new(Store::open(&db_path.to_string_lossy()).await.unwrap());
    store.migrate().await.unwrap();

    let mut cfg = Config::default();
    cfg.db_path = db_path.to_string_lossy().into_owned();
    let state = AppState::wire_pty_with_registry(
        store.clone(),
        &cfg,
        nexus_agent::AdapterRegistry::new(),
    )
    .with_nexus_home(dir.path().to_string_lossy().into_owned());
    let boot_id = "boot-inflight-spawn-status";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), dir.path())
        .expect("spawn_daemon_ipc inflight status");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    let (key, att) = register_operator(&sock, &token).await;

    let call_id = "call-inflight-spawn-guard";
    let digest = "digest-inflight-spawn-guard";
    let reserved_sid = "s_reserved_inflight_guard";

    // Simulate an active agent.spawn that holds the same-boot single-flight slot and has
    // persisted its "spawning" crash-guard row, before any session/runtime row exists yet.
    let flight_slot = state
        .operator_proofs
        .begin_command(call_id, digest)
        .expect("begin_command slot");
    LiveCommandOutcomes::new(&store)
        .record_if_absent(&LiveCommandOutcomeRow {
            call_id: call_id.to_string(),
            method: "agent.spawn".to_string(),
            target_digest: digest.to_string(),
            resource_id: Some(reserved_sid.to_string()),
            outcome_json: json!({
                "ok": true,
                "callId": call_id,
                "status": "spawning",
                "resourceId": reserved_sid,
            })
            .to_string(),
            created_at_ms: nexus_common::now(),
        })
        .await
        .unwrap();

    // Concurrent live.command.status poll MUST report found=true, status="spawning",
    // and MUST NOT delete the live SQLite "spawning" guard row.
    let status_while_running = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, call_id),
    )
    .await;
    assert!(
        status_while_running.error.is_none(),
        "live.command.status failed: {:?}",
        status_while_running.error
    );
    let body = status_while_running.result.unwrap();
    assert_eq!(body["found"], json!(true));
    assert_eq!(body["outcome"]["status"], json!("spawning"));
    assert_eq!(body["outcome"]["resourceId"], json!(reserved_sid));

    let still_present = LiveCommandOutcomes::new(&store)
        .get(call_id)
        .await
        .unwrap();
    assert!(
        still_present.is_some(),
        "live.command.status must never delete an in-flight agent.spawn guard row"
    );

    // Once the in-flight guard drops (simulating a crash before session creation), polling
    // live.command.status cleans up the orphaned "spawning" row and reports found=false.
    drop(flight_slot);
    let status_after_abort = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, call_id),
    )
    .await;
    assert!(status_after_abort.error.is_none());
    assert_eq!(status_after_abort.result.unwrap()["found"], json!(false));
    assert!(
        LiveCommandOutcomes::new(&store)
            .get(call_id)
            .await
            .unwrap()
            .is_none(),
        "orphaned non-in-flight spawning guard with no session must be cleaned up"
    );
    drop(ipc);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_preserves_guards_on_lookup_errors_and_keeps_thread_syncing_on_routing_failure() {
    use nexus_store::repos::scheduled_jobs::{LiveCommandOutcomeRow, LiveCommandOutcomes};

    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let db_str = db_path.to_str().unwrap();
    let ds = DaemonStore::open(db_str).await.unwrap();
    let store = Arc::new(ds.compatibility_store());
    assert!(store.has_split_authority(), "expected split store");

    let mut cfg = Config::default();
    cfg.db_path = db_str.to_string();
    let state = AppState::wire_pty_with_registry(
        store.clone(),
        &cfg,
        nexus_agent::AdapterRegistry::new(),
    )
    .with_nexus_home(home.path().to_string_lossy().into_owned());
    let boot_id = "boot-transient-errors";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc transient errors");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();
    let (key, att) = register_operator(&sock, &token).await;

    // 1. thread.new with failing split routing sync MUST stay "syncing" (never report "done")
    //    and MUST transition to "done" once routing recovers.
    let thread_name = "sync-retry-room";
    let thread_params = json!({ "name": thread_name });
    let thread_call_id = "call-thread-sync-fail";
    let tid = nexus_contracts::ThreadId("thr-sync-fail".into());
    store
        .conn
        .execute(
            "INSERT INTO threads (thread_id, name, created_by, project, created_at)
             VALUES (?1, ?2, 'local-operator', 'default', ?3)",
            libsql::params![tid.0.clone(), thread_name, nexus_common::now()],
        )
        .await
        .unwrap();
    let thread_digest = canonical_target_digest(&json!({
        "callId": thread_call_id,
        "method": "thread.new",
        "params": &thread_params,
    }));
    LiveCommandOutcomes::new(&store)
        .upsert(&LiveCommandOutcomeRow {
            call_id: thread_call_id.to_string(),
            method: "thread.new".to_string(),
            target_digest: thread_digest,
            resource_id: Some(tid.0.clone()),
            outcome_json: json!({
                "ok": true,
                "callId": thread_call_id,
                "status": "syncing",
                "result": Value::Null,
            })
            .to_string(),
            created_at_ms: nexus_common::now(),
        })
        .await
        .unwrap();
    store
        .identity_conn()
        .execute(
            "CREATE TRIGGER fail_routing_sync
             BEFORE INSERT ON routing_threads
             BEGIN
                 SELECT RAISE(ABORT, 'simulated routing sync failure');
             END",
            (),
        )
        .await
        .unwrap();

    let st_sync_fail = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, thread_call_id),
    )
    .await;
    assert_eq!(
        st_sync_fail.result.unwrap()["outcome"]["status"],
        json!("syncing"),
        "failed routing sync must keep syncing status rather than reporting done"
    );
    let replay_fail = send_ipc_query(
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
        replay_fail
            .error
            .as_ref()
            .is_some_and(|e| e.message.contains("syncing routing state")),
        "replaying thread.new while routing sync fails must report syncing error, got: {:?}",
        replay_fail.error
    );

    store
        .identity_conn()
        .execute("DROP TRIGGER fail_routing_sync", ())
        .await
        .unwrap();
    let st_sync_ok = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, thread_call_id),
    )
    .await;
    assert_eq!(
        st_sync_ok.result.unwrap()["outcome"]["status"],
        json!("done"),
        "thread.new must transition to done once routing sync succeeds"
    );

    // 2. agent.spawn and chat.send lookup errors MUST preserve their guard rows (never delete).
    let spawn_call = "call-spawn-lookup-err";
    let spawn_params = json!({ "harness": "claude" });
    LiveCommandOutcomes::new(&store)
        .upsert(&LiveCommandOutcomeRow {
            call_id: spawn_call.to_string(),
            method: "agent.spawn".to_string(),
            target_digest: canonical_target_digest(&json!({
                "callId": spawn_call,
                "method": "agent.spawn",
                "params": &spawn_params,
            })),
            resource_id: Some("s_missing_under_err".to_string()),
            outcome_json: json!({
                "ok": true,
                "callId": spawn_call,
                "status": "spawning",
                "resourceId": "s_missing_under_err",
            })
            .to_string(),
            created_at_ms: nexus_common::now(),
        })
        .await
        .unwrap();
    let chat_call = "call-chat-lookup-err";
    let chat_params = json!({ "to": "s_missing", "text": "hello" });
    LiveCommandOutcomes::new(&store)
        .upsert(&LiveCommandOutcomeRow {
            call_id: chat_call.to_string(),
            method: "chat.send".to_string(),
            target_digest: canonical_target_digest(&json!({
                "callId": chat_call,
                "method": "chat.send",
                "params": &chat_params,
            })),
            resource_id: Some("idem-chat-err".to_string()),
            outcome_json: json!({
                "ok": true,
                "callId": chat_call,
                "status": "checking",
                "idempotencyKey": "idem-chat-err",
            })
            .to_string(),
            created_at_ms: nexus_common::now(),
        })
        .await
        .unwrap();

    store
        .conn
        .execute("ALTER TABLE sessions RENAME TO sessions_hidden", ())
        .await
        .unwrap();
    store
        .conn
        .execute("ALTER TABLE messages RENAME TO messages_hidden", ())
        .await
        .unwrap();

    // Retry BEFORE status while lookup tables are unavailable: must preserve guard rows
    // and must NOT cache unresolved "spawning"/"checking" outcomes as completed.
    let retry_spawn_err = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, spawn_call, "agent.spawn", &spawn_params),
    )
    .await;
    assert_eq!(retry_spawn_err.result.unwrap()["status"], json!("spawning"));
    assert!(LiveCommandOutcomes::new(&store).get(spawn_call).await.unwrap().is_some());

    let retry_chat_err = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, chat_call, "chat.send", &chat_params),
    )
    .await;
    assert_eq!(retry_chat_err.result.unwrap()["status"], json!("checking"));
    assert!(LiveCommandOutcomes::new(&store).get(chat_call).await.unwrap().is_some());

    let st_spawn_err = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, spawn_call),
    )
    .await;
    assert_eq!(st_spawn_err.result.unwrap()["found"], json!(true));
    assert!(LiveCommandOutcomes::new(&store).get(spawn_call).await.unwrap().is_some());

    let st_chat_err = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, chat_call),
    )
    .await;
    assert_eq!(st_chat_err.result.unwrap()["found"], json!(true));
    assert!(LiveCommandOutcomes::new(&store).get(chat_call).await.unwrap().is_some());

    // Initial agent.spawn dispatch error while `sessions` is unavailable must preserve its
    // durable "spawning" guard instead of treating the lookup error as absence.
    let spawn_dispatch_call = "call-spawn-dispatch-lookup-err";
    let spawn_dispatch_params = json!({ "harness": "claude" });
    let spawn_dispatch_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(
            &key,
            &att,
            boot_id,
            spawn_dispatch_call,
            "agent.spawn",
            &spawn_dispatch_params,
        ),
    )
    .await;
    assert!(spawn_dispatch_resp.error.is_some());
    assert!(
        LiveCommandOutcomes::new(&store)
            .get(spawn_dispatch_call)
            .await
            .unwrap()
            .is_some(),
        "dispatch_agent_spawn must preserve spawning guard on session lookup error"
    );

    store
        .conn
        .execute("ALTER TABLE sessions_hidden RENAME TO sessions", ())
        .await
        .unwrap();
    store
        .conn
        .execute("ALTER TABLE messages_hidden RENAME TO messages", ())
        .await
        .unwrap();

    // After DB recovery on the SAME boot, both stale spawn guards reconcile cleanly.
    let st_spawn_dispatch_recovered = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, spawn_dispatch_call),
    )
    .await;
    assert_eq!(st_spawn_dispatch_recovered.result.unwrap()["found"], json!(false));

    // After DB recovery on the SAME boot, status reconciles cleanly (nothing cached as completed).
    let st_spawn_recovered = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command.status",
        sign_live_command_status(&key, &att, boot_id, spawn_call),
    )
    .await;
    assert_eq!(st_spawn_recovered.result.unwrap()["found"], json!(false));
    assert!(LiveCommandOutcomes::new(&store).get(spawn_call).await.unwrap().is_none());

    // 3. Initial thread.new with failing split routing sync must return an error, leave the
    //    durable row in "syncing" (never caching "failed"), and succeed on same-boot retry.
    let init_call = "call-thread-init-sync-fail";
    let init_params = json!({ "name": "init-sync-room" });
    store
        .identity_conn()
        .execute(
            "CREATE TRIGGER fail_init_routing_sync
             BEFORE INSERT ON routing_threads
             BEGIN
                 SELECT RAISE(ABORT, 'simulated initial routing sync failure');
             END",
            (),
        )
        .await
        .unwrap();
    let init_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, init_call, "thread.new", &init_params),
    )
    .await;
    assert!(init_resp.error.is_some(), "initial thread.new must fail while routing sync fails");
    let init_row = LiveCommandOutcomes::new(&store).get(init_call).await.unwrap().unwrap();
    let init_json: Value = serde_json::from_str(&init_row.outcome_json).unwrap();
    assert_eq!(init_json["status"], json!("syncing"));

    store
        .identity_conn()
        .execute("DROP TRIGGER fail_init_routing_sync", ())
        .await
        .unwrap();
    let init_retry = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_caller()),
        "live.command",
        sign_live_command(&key, &att, boot_id, init_call, "thread.new", &init_params),
    )
    .await;
    assert_eq!(
        init_retry.result.unwrap()["status"],
        json!("done"),
        "same-boot retry after routing recovery must transition initial thread.new to done"
    );
    drop(ipc);
}
