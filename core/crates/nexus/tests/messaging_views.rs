//! End-to-end integration tests for direct Core channels/threads, message history, search,
//! operator-signed mutations (`live.command`), pushed messaging/unread events (`live.message`,
//! `live.thread`, `live.unread`, `live.snapshot`), and strict caller access control on a real
//! split-store daemon (`nexus.db` + `transport.db`).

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
use nexus::daemon::routing::route_request;
use nexus_common::config::Config;
use nexus_common::now;
use nexus_contracts::{
    codes, AgentId, Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse,
    Kind, Request, SessionId, Tier, DAEMON_IPC_PROTOCOL_VERSION, JSONRPC_VERSION,
};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, Sessions};
use nexus_store::DaemonStore;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

fn generate_signing_key() -> SigningKey {
    let mut seed = [0_u8; 32];
    seed[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    seed[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    SigningKey::from_bytes(&seed)
}

fn local_operator_ipc_caller() -> DaemonIpcCaller {
    DaemonIpcCaller {
        name: Some("operator".into()),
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

fn agent_ipc_caller(name: &str, agent_id: &str, session_id: &str) -> DaemonIpcCaller {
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

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "operator".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn agent_caller(name: &str, agent_id: &str, session_id: &str) -> Caller {
    Caller {
        agent_id: Some(AgentId(agent_id.into())),
        session: SessionId(session_id.into()),
        name: name.into(),
        project: "default".into(),
        tier: Tier::Agent,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

async fn write_frame(stream: &mut UnixStream, payload: &impl serde::Serialize) {
    let bytes = serde_json::to_vec(payload).expect("serialize frame");
    stream
        .write_u32(bytes.len() as u32)
        .await
        .expect("write frame len");
    stream.write_all(&bytes).await.expect("write frame body");
    stream.flush().await.expect("flush frame");
}

async fn read_frame_value(stream: &mut UnixStream) -> Value {
    let len = tokio::time::timeout(Duration::from_secs(5), stream.read_u32())
        .await
        .expect("read len timeout")
        .expect("read len") as usize;
    let mut buf = vec![0_u8; len];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut buf))
        .await
        .expect("read body timeout")
        .expect("read body");
    serde_json::from_slice(&buf).expect("parse JSON frame")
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
    write_frame(&mut stream, &req).await;
    let val = read_frame_value(&mut stream).await;
    serde_json::from_value(val).expect("parse DaemonIpcResponse")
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
        nonce: format!("n-{}", uuid::Uuid::new_v4().simple()),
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
        "operatorProof": serde_json::to_value(&proof).expect("serialize proof"),
    })
}

async fn seed_agent(store: &nexus_store::Store, name: &str, agent_id: &str, session_id: &str) {
    Agents::new(store)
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
        .unwrap();
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: None,
            transport: Some("acp".into()),
            presence: Some("online".into()),
            active: true,
        })
        .await
        .unwrap();
    Sessions::new(store)
        .create(NewSession {
            session_id: SessionId(session_id.into()),
            name: Some(name.into()),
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
            libsql::params![agent_id, session_id],
        )
        .await
        .unwrap();
}

async fn read_events_until(
    stream: &mut UnixStream,
    target_count: usize,
    predicate: impl Fn(&Value) -> bool,
) -> Vec<Value> {
    let mut matched = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while matched.len() < target_count && tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let len = match tokio::time::timeout(remaining, stream.read_u32()).await {
            Ok(Ok(l)) => l as usize,
            _ => break,
        };
        let mut buf = vec![0_u8; len];
        if stream.read_exact(&mut buf).await.is_err() {
            break;
        }
        let val: Value = serde_json::from_slice(&buf).expect("parse live frame");
        if predicate(&val) {
            matched.push(val);
        }
    }
    matched
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn channels_threads_history_search_and_unread_events_over_split_store() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open real split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    seed_agent(&store, "agent-alpha", "a_alpha", "s_alpha").await;
    seed_agent(&store, "agent-beta", "a_beta", "s_beta").await;

    let boot_id = "boot-messaging-e2e";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    // Register local operator Ed25519 key for signed `live.command`.
    let op_key = generate_signing_key();
    let op_pub = B64_STD.encode(op_key.verifying_key().to_bytes());
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": op_pub }),
    )
    .await;
    assert!(reg.error.is_none(), "register failed: {:?}", reg.error);
    let attestation: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    // Open a live.subscribe stream listening for messaging & unread events (zero polling!).
    let mut sub_stream = UnixStream::connect(&sock).await.expect("connect live");
    write_frame(
        &mut sub_stream,
        &DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.clone(),
            request_id: "sub-msg-1".into(),
            caller: Some(local_operator_ipc_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({
                    "events": ["live.message", "live.thread", "live.unread"],
                    "sessions": ["s_unrelated_pane"]
                }),
            },
        },
    )
    .await;
    let ack = read_frame_value(&mut sub_stream).await;
    assert!(ack.get("error").is_none(), "subscribe failed: {ack}");
    let init_snap = read_frame_value(&mut sub_stream).await;
    assert_eq!(init_snap["event"], "live.snapshot");

    // 1. Create thread, set metadata, add/remove member, rename via signed `live.command`.
    let mut call_seq = 0u32;
    let mut run_cmd = |method: &str, params: Value| {
        call_seq += 1;
        let call_id = format!("call-{call_seq}");
        let method_owned = method.to_string();
        let body = sign_live_command(
            &op_key,
            &attestation,
            boot_id,
            &call_id,
            &method_owned,
            &params,
        );
        let sock = sock.clone();
        let token = token.clone();
        async move {
            let resp = send_ipc_query(
                &sock,
                &token,
                Some(local_operator_ipc_caller()),
                "live.command",
                body,
            )
            .await;
            assert!(
                resp.error.is_none(),
                "live.command {method_owned} failed: {:?}",
                resp.error
            );
            resp.result.unwrap()
        }
    };

    run_cmd(
        "thread.new",
        json!({ "name": "ops", "members": ["agent-alpha"] }),
    )
    .await;
    run_cmd(
        "thread.metadata.set",
        json!({ "name": "ops", "metadata": { "description": "Operations channel", "topic": "deployments" } }),
    )
    .await;
    run_cmd(
        "thread.addMember",
        json!({ "name": "ops", "member": "agent-beta" }),
    )
    .await;
    run_cmd(
        "thread.removeMember",
        json!({ "name": "ops", "member": "agent-beta" }),
    )
    .await;
    run_cmd(
        "thread.rename",
        json!({ "name": "ops", "newName": "ops-room" }),
    )
    .await;

    let thread_evs = read_events_until(&mut sub_stream, 5, |f| f["event"] == "live.thread").await;
    let actions: Vec<&str> = thread_evs
        .iter()
        .filter_map(|e| e["data"]["action"].as_str())
        .collect();
    assert_eq!(
        actions,
        vec![
            "created",
            "metadata_updated",
            "member_added",
            "member_removed",
            "renamed"
        ]
    );
    assert_eq!(thread_evs[4]["data"]["oldName"], "ops");
    assert_eq!(thread_evs[4]["data"]["name"], "ops-room");

    // 2. Post 3 messages to thread + 2 DMs via signed `live.command`.
    let p1 = run_cmd(
        "message.post",
        json!({ "thread": "ops-room", "body": "first deploy checklist alpha", "clientMessageId": "cm_p1" }),
    )
    .await;
    let mid_p1 = p1["result"]["messageId"].as_str().unwrap().to_string();
    let p2 = run_cmd(
        "message.post",
        json!({ "thread": "ops-room", "body": "second rollout canary bravo", "clientMessageId": "cm_p2" }),
    )
    .await;
    let mid_p2 = p2["result"]["messageId"].as_str().unwrap().to_string();
    let p3 = run_cmd(
        "message.post",
        json!({ "thread": "ops-room", "body": "third steady state charlie", "clientMessageId": "cm_p3" }),
    )
    .await;
    let mid_p3 = p3["result"]["messageId"].as_str().unwrap().to_string();

    let dm1 = run_cmd(
        "message.dm",
        json!({ "name": "agent-alpha", "body": "private canary check delta", "clientMessageId": "cm_dm1" }),
    )
    .await;
    let mid_dm1 = dm1["result"]["messageId"].as_str().unwrap().to_string();
    let dm2 = run_cmd(
        "message.dm",
        json!({ "name": "agent-alpha", "body": "private followup echo", "clientMessageId": "cm_dm2" }),
    )
    .await;
    let mid_dm2 = dm2["result"]["messageId"].as_str().unwrap().to_string();

    // Flush outbox so durable `core_thread_messages` and `core_non_thread_messages` are populated.
    nexus_store::repos::thread_history::flush(&store).await;

    // Verify all 5 messages emitted BOTH `live.message` AND `live.unread` (`action: "message"`).
    let live_batch = read_events_until(&mut sub_stream, 10, |f| {
        f["event"] == "live.message" || f["event"] == "live.unread"
    })
    .await;
    let msg_ev_count = live_batch
        .iter()
        .filter(|e| e["event"] == "live.message")
        .count();
    let unread_ev_count = live_batch
        .iter()
        .filter(|e| e["event"] == "live.unread" && e["data"]["action"] == "message")
        .count();
    assert_eq!(msg_ev_count, 5);
    assert_eq!(unread_ev_count, 5);

    // 3. `channels.list` + `thread.metadata.get` + `topic.subscribe`.
    run_cmd("topic.subscribe", json!({ "topic": "builds" })).await;
    let list_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "channels.list",
        json!({}),
    )
    .await;
    assert!(list_resp.error.is_none(), "{:?}", list_resp.error);
    let list_val = list_resp.result.unwrap();
    let threads = list_val["threads"].as_array().unwrap();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0]["name"], "ops-room");
    assert_eq!(threads[0]["description"], "Operations channel");
    assert_eq!(threads[0]["lastMessageId"], mid_p3);
    assert!(list_val["topics"]
        .as_array()
        .unwrap()
        .iter()
        .any(|t| t["topic"] == "builds"));

    let meta_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "thread.metadata.get",
        json!({ "name": "ops-room" }),
    )
    .await;
    assert!(meta_resp.error.is_none());
    assert_eq!(
        meta_resp.result.unwrap()["metadata"]["description"],
        "Operations channel"
    );

    // 4. `thread.history` keyset pagination (`before` and `after` opaque cursors).
    let th_p1 = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "thread.history",
        json!({ "thread": "ops-room", "limit": 2 }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(th_p1["hasMore"], true);
    let items1 = th_p1["items"].as_array().unwrap();
    assert_eq!(items1.len(), 2);
    assert_eq!(items1[0]["messageId"], mid_p2);
    assert_eq!(items1[1]["messageId"], mid_p3);

    let th_older = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "thread.history",
        json!({ "thread": "ops-room", "limit": 2, "before": th_p1["nextBefore"] }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(th_older["hasMore"], false);
    assert_eq!(th_older["items"].as_array().unwrap().len(), 1);
    assert_eq!(th_older["items"][0]["messageId"], mid_p1);

    let th_after = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "thread.history",
        json!({ "thread": "ops-room", "limit": 10, "after": th_older["nextAfter"] }),
    )
    .await
    .result
    .unwrap();
    let after_ids: Vec<&str> = th_after["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["messageId"].as_str())
        .collect();
    assert_eq!(after_ids, vec![mid_p2.as_str(), mid_p3.as_str()]);

    // 5. `dm.history`, `dm.recency`, `messages.read`, `messages.search`.
    let dm_hist = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "dm.history",
        json!({ "with": "agent-alpha", "limit": 10 }),
    )
    .await
    .result
    .unwrap();
    let dm_ids: Vec<&str> = dm_hist["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|i| i["messageId"].as_str())
        .collect();
    assert_eq!(dm_ids, vec![mid_dm1.as_str(), mid_dm2.as_str()]);

    let dm_rec = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "dm.recency",
        json!({}),
    )
    .await
    .result
    .unwrap();
    let alpha_peer = dm_rec["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["name"] == "agent-alpha")
        .expect("agent-alpha present in dm.recency");
    assert_eq!(alpha_peer["messageId"], mid_dm2);

    let single = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "messages.read",
        json!({ "id": mid_p1 }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(single["body"], "first deploy checklist alpha");
    assert_eq!(single["scope"], "thread");
    assert_eq!(single["thread"], "ops-room");

    let search_all = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "messages.search",
        json!({ "query": "canary" }),
    )
    .await
    .result
    .unwrap();
    let hit_ids: Vec<&str> = search_all["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|h| h["messageId"].as_str())
        .collect();
    assert!(hit_ids.contains(&mid_p2.as_str()));
    assert!(hit_ids.contains(&mid_dm1.as_str()));

    // 6. Unread as an EVENT: `unread.seen` emits `live.unread` (`action: "seen"`) and populates
    //    `live.snapshot` (`channelHeads` + `unreadSeen`) for late subscribers without polling.
    run_cmd(
        "unread.seen",
        json!({ "scope": "thread", "target": "ops-room", "lastMessageId": mid_p3 }),
    )
    .await;
    let seen_evs = read_events_until(&mut sub_stream, 1, |f| {
        f["event"] == "live.unread" && f["data"]["action"] == "seen"
    })
    .await;
    assert_eq!(seen_evs.len(), 1);
    assert_eq!(seen_evs[0]["data"]["target"], "ops-room");
    assert_eq!(seen_evs[0]["data"]["lastMessageId"], mid_p3);

    // Late subscriber receives both `channelHeads` and `unreadSeen` in `live.snapshot`.
    let mut late_sub = UnixStream::connect(&sock).await.expect("connect late");
    write_frame(
        &mut late_sub,
        &DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.clone(),
            request_id: "sub-late".into(),
            caller: Some(local_operator_ipc_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({ "events": ["live.unread"] }),
            },
        },
    )
    .await;
    let _late_ack = read_frame_value(&mut late_sub).await;
    let late_snap = read_frame_value(&mut late_sub).await;
    assert_eq!(late_snap["event"], "live.snapshot");
    assert!(late_snap["data"]["channelHeads"]
        .as_array()
        .unwrap()
        .iter()
        .any(|h| h["target"] == "ops-room"));
    assert!(late_snap["data"]["unreadSeen"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["target"] == "ops-room" && s["lastMessageId"] == mid_p3));

    // 7. Archive and delete thread cleanly.
    run_cmd("topic.unsubscribe", json!({ "topic": "builds" })).await;
    run_cmd("thread.archive", json!({ "name": "ops-room" })).await;
    run_cmd("thread.delete", json!({ "name": "ops-room" })).await;

    let after_del = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "channels.list",
        json!({}),
    )
    .await
    .result
    .unwrap();
    assert!(after_del["threads"].as_array().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messaging_views_enforce_strict_access_control_and_operator_proof() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());

    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    seed_agent(&store, "agent-member", "a_member", "s_member").await;
    seed_agent(&store, "agent-outsider", "a_outsider", "s_outsider").await;

    let op = operator_caller();
    let member = agent_caller("agent-member", "a_member", "s_member");
    let outsider = agent_caller("agent-outsider", "a_outsider", "s_outsider");

    // Operator creates a private thread with only `agent-member`, posts a secret, and DMs `agent-member`.
    let r_new = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.new".into(),
            params: Some(json!({ "name": "secret-room", "members": ["agent-member"] })),
        },
    )
    .await;
    assert!(r_new.error.is_none());

    let r_post = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "send".into(),
            params: Some(json!({
                "to": { "verb": "post", "thread": "secret-room" },
                "body": "classified blueprint secret_token_xyz"
            })),
        },
    )
    .await;
    assert!(r_post.error.is_none());
    let thread_mid = r_post.result.unwrap()["messageId"]
        .as_str()
        .unwrap()
        .to_string();

    let r_dm = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "send".into(),
            params: Some(json!({
                "to": { "verb": "dm", "name": "agent-member" },
                "body": "private dm secret_token_xyz"
            })),
        },
    )
    .await;
    assert!(r_dm.error.is_none());
    let dm_mid = r_dm.result.unwrap()["messageId"]
        .as_str()
        .unwrap()
        .to_string();

    nexus_store::repos::thread_history::flush(&store).await;

    // 1. Outsider is refused (FORBIDDEN) on thread.history, thread.metadata.get, messages.read,
    //    and reading member's DMs / recency.
    for (method, params) in [
        ("thread.history", json!({ "thread": "secret-room" })),
        ("thread.metadata.get", json!({ "name": "secret-room" })),
        ("messages.read", json!({ "id": thread_mid })),
        ("messages.read", json!({ "id": dm_mid })),
        (
            "dm.history",
            json!({ "with": "operator", "me": "agent-member" }),
        ),
        ("dm.recency", json!({ "me": "agent-member" })),
    ] {
        let resp = route_request(
            &state,
            Some(outsider.clone()),
            Request {
                jsonrpc: JSONRPC_VERSION.to_string(),
                id: None,
                method: method.into(),
                params: Some(params),
            },
        )
        .await;
        assert_eq!(
            resp.error.as_ref().map(|e| e.code),
            Some(codes::FORBIDDEN),
            "outsider must be FORBIDDEN on {method}, got {:?}",
            resp
        );
    }

    // 2. Outsider's `channels.list` hides `secret-room` and `messages.search` returns 0 hits.
    let out_list = route_request(
        &state,
        Some(outsider.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "channels.list".into(),
            params: Some(json!({})),
        },
    )
    .await
    .result
    .unwrap();
    assert!(out_list["threads"].as_array().unwrap().is_empty());

    let out_search = route_request(
        &state,
        Some(outsider.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "messages.search".into(),
            params: Some(json!({ "query": "secret_token_xyz" })),
        },
    )
    .await
    .result
    .unwrap();
    assert!(
        out_search["hits"].as_array().unwrap().is_empty(),
        "outsider search must not leak private thread or DM hits: {out_search}"
    );

    // 2b. Private notification addressed to `agent-member` and an unknown non-topic kind:
    //     outsider MUST get FORBIDDEN on `messages.read`, while `agent-member` can read its
    //     own notification and admin can read both.
    let notif_mid = "m_private_notif_alpha".to_string();
    let unknown_mid = "m_unknown_kind_beta".to_string();
    store
        .identity_conn()
        .execute(
            "INSERT INTO core_non_thread_messages \
             (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, thread_id, topic, \
              summary, body, provenance_json, created_at, metadata_json, mention_json, project) \
             VALUES (?1, 'notification', 'operator', NULL, 'agent-member', 'a_member', NULL, NULL, \
                     NULL, 'private alert token_notif_99', '{}', ?2, '{}', '[]', 'default')",
            libsql::params![notif_mid.clone(), nexus_common::now()],
        )
        .await
        .expect("insert private notification");
    store
        .identity_conn()
        .execute(
            "INSERT INTO core_non_thread_messages \
             (message_id, kind, from_name, from_agent_id, to_name, to_agent_id, thread_id, topic, \
              summary, body, provenance_json, created_at, metadata_json, mention_json, project) \
             VALUES (?1, 'internal_audit', 'operator', NULL, NULL, NULL, NULL, NULL, \
                     NULL, 'internal audit record', '{}', ?2, '{}', '[]', 'default')",
            libsql::params![unknown_mid.clone(), nexus_common::now()],
        )
        .await
        .expect("insert unknown kind message");

    let out_read_notif = route_request(
        &state,
        Some(outsider.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "messages.read".into(),
            params: Some(json!({ "id": notif_mid })),
        },
    )
    .await;
    assert_eq!(
        out_read_notif.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "outsider must not read another agent's notification"
    );

    let out_read_unknown = route_request(
        &state,
        Some(outsider.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "messages.read".into(),
            params: Some(json!({ "id": unknown_mid })),
        },
    )
    .await;
    assert_eq!(
        out_read_unknown.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN),
        "non-admin must fail closed on unknown non-topic message kinds"
    );

    let mem_read_notif = route_request(
        &state,
        Some(member.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "messages.read".into(),
            params: Some(json!({ "id": notif_mid })),
        },
    )
    .await;
    assert!(
        mem_read_notif.error.is_none(),
        "recipient must be able to read its own notification: {:?}",
        mem_read_notif.error
    );

    // 3. Active member CAN read `secret-room`, its messages, its own DM, and find both via search.
    let mem_hist = route_request(
        &state,
        Some(member.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.history".into(),
            params: Some(json!({ "thread": "secret-room" })),
        },
    )
    .await;
    assert!(mem_hist.error.is_none());
    assert_eq!(
        mem_hist.result.unwrap()["items"].as_array().unwrap().len(),
        1
    );

    let mem_search = route_request(
        &state,
        Some(member.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "messages.search".into(),
            params: Some(json!({ "query": "secret_token_xyz" })),
        },
    )
    .await
    .result
    .unwrap();
    assert_eq!(mem_search["hits"].as_array().unwrap().len(), 2);

    // 4. Over real daemon IPC, an agent calling `live.command` (`message.post`, `unread.seen`) is
    //    strictly refused with `agent_forbidden`, and idempotent operator retries post only once.
    let boot_id = "boot-sec-check";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let agent_attempt = send_ipc_query(
        &sock,
        &token,
        Some(agent_ipc_caller("agent-member", "a_member", "s_member")),
        "live.command",
        json!({
            "callId": "agent-forged",
            "method": "unread.seen",
            "params": { "scope": "thread", "target": "secret-room" }
        }),
    )
    .await;
    assert_eq!(
        agent_attempt.error.as_ref().map(|e| e.code),
        Some(codes::FORBIDDEN)
    );

    let op_key = generate_signing_key();
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": B64_STD.encode(op_key.verifying_key().to_bytes()) }),
    )
    .await;
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    let post_params = json!({ "thread": "secret-room", "body": "idempotent once" });
    let first = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "idem-call-1",
            "message.post",
            &post_params,
        ),
    )
    .await
    .result
    .unwrap();
    let retry = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "idem-call-1",
            "message.post",
            &post_params,
        ),
    )
    .await
    .result
    .unwrap();
    assert_eq!(first["result"]["messageId"], retry["result"]["messageId"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thread_metadata_set_keeps_selector_kind_and_refuses_ambiguous_collision() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    // Thread A has thread_id = "th_collide", name = "alpha".
    // Thread B has thread_id = "th_other",   name = "th_collide".
    state
        .store
        .conn
        .execute(
            "INSERT INTO threads (thread_id, project, name, created_at) VALUES ('th_collide', 'default', 'alpha', 1000)",
            (),
        )
        .await
        .unwrap();
    state
        .store
        .conn
        .execute(
            "INSERT INTO threads (thread_id, project, name, created_at) VALUES ('th_other', 'default', 'th_collide', 1001)",
            (),
        )
        .await
        .unwrap();
    let rt_repo = nexus_store::repos::RoutingThreads::new(&state.store);
    rt_repo
        .upsert_thread(
            &nexus_contracts::ThreadId("th_collide".into()),
            "alpha",
            "default",
            None,
            Some(1000),
        )
        .await
        .unwrap();
    rt_repo
        .upsert_thread(
            &nexus_contracts::ThreadId("th_other".into()),
            "th_collide",
            "default",
            None,
            Some(1001),
        )
        .await
        .unwrap();

    let boot_id = "boot-meta-selector";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let mut sub_stream = UnixStream::connect(&sock).await.expect("connect live");
    write_frame(
        &mut sub_stream,
        &DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.clone(),
            request_id: "sub-meta-thread".into(),
            caller: Some(local_operator_ipc_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({ "events": ["live.thread"] }),
            },
        },
    )
    .await;
    let ack = read_frame_value(&mut sub_stream).await;
    assert!(ack.get("error").is_none(), "subscribe failed: {ack}");
    let _snap = read_frame_value(&mut sub_stream).await;

    let op_key = generate_signing_key();
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": B64_STD.encode(op_key.verifying_key().to_bytes()) }),
    )
    .await;
    let att: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    // 1. Explicit `name: "th_collide"` MUST update Thread B, NOT Thread A, AND emit live.thread for Thread B!
    let by_name_params = json!({ "name": "th_collide", "metadata": { "tag": "by-name" } });
    let by_name_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "meta-by-name",
            "thread.metadata.set",
            &by_name_params,
        ),
    )
    .await;
    assert!(
        by_name_resp.error.is_none(),
        "by_name failed: {:?}",
        by_name_resp.error
    );
    let ev_by_name = read_events_until(&mut sub_stream, 1, |v| {
        v["event"] == "live.thread" && v["data"]["action"] == "metadata_updated"
    })
    .await;
    assert_eq!(ev_by_name.len(), 1);
    assert_eq!(
        ev_by_name[0]["data"]["threadId"], "th_other",
        "live.thread must target Thread B (th_other), not colliding Thread A: {:?}",
        ev_by_name[0]
    );
    assert_eq!(ev_by_name[0]["data"]["name"], "th_collide");

    let read_meta = |tid: &'static str| {
        let store = state.store.clone();
        async move {
            let mut rows = store
                .conn
                .query(
                    "SELECT metadata_json FROM threads WHERE thread_id = ?1",
                    libsql::params![tid],
                )
                .await
                .unwrap();
            let row = rows.next().await.unwrap().unwrap();
            let raw: Option<String> = row.get(0).unwrap();
            raw.map(|s: String| serde_json::from_str::<serde_json::Value>(&s).unwrap())
                .unwrap_or_else(|| json!({}))
        }
    };
    assert_eq!(read_meta("th_other").await, json!({ "tag": "by-name" }));
    assert_eq!(read_meta("th_collide").await, json!({}));

    // 2. Explicit `threadId: "th_collide"` MUST update Thread A, NOT Thread B, AND emit live.thread for Thread A!
    let by_id_params = json!({ "threadId": "th_collide", "metadata": { "tag": "by-id" } });
    let by_id_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "meta-by-id",
            "thread.metadata.set",
            &by_id_params,
        ),
    )
    .await;
    assert!(
        by_id_resp.error.is_none(),
        "by_id failed: {:?}",
        by_id_resp.error
    );
    let ev_by_id = read_events_until(&mut sub_stream, 1, |v| {
        v["event"] == "live.thread" && v["data"]["action"] == "metadata_updated"
    })
    .await;
    assert_eq!(ev_by_id.len(), 1);
    assert_eq!(
        ev_by_id[0]["data"]["threadId"], "th_collide",
        "live.thread must target Thread A (th_collide): {:?}",
        ev_by_id[0]
    );
    assert_eq!(ev_by_id[0]["data"]["name"], "alpha");
    assert_eq!(read_meta("th_collide").await, json!({ "tag": "by-id" }));
    assert_eq!(read_meta("th_other").await, json!({ "tag": "by-name" }));

    // 3. Explicit `threadId: "alpha"` (a name, not an ID) MUST NOT fall back to name.
    let wrong_id_params = json!({ "threadId": "alpha", "metadata": { "tag": "wrong" } });
    let wrong_id_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "meta-wrong-id",
            "thread.metadata.set",
            &wrong_id_params,
        ),
    )
    .await;
    assert!(
        wrong_id_resp.error.is_some(),
        "threadId must not fall back to name: {:?}",
        wrong_id_resp
    );

    // 4. Conflicting `threadId` + `name` MUST be refused.
    let conflict_params = json!({ "threadId": "th_collide", "name": "th_collide", "metadata": { "tag": "conflict" } });
    let conflict_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "meta-conflict",
            "thread.metadata.set",
            &conflict_params,
        ),
    )
    .await;
    assert!(
        conflict_resp.error.is_some(),
        "conflicting threadId + name must be refused: {:?}",
        conflict_resp
    );

    // 5. Untyped `id: "th_collide"` MUST be refused as ambiguous.
    let ambig_params = json!({ "id": "th_collide", "metadata": { "tag": "ambig" } });
    let ambig_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &att,
            boot_id,
            "meta-ambig",
            "thread.metadata.set",
            &ambig_params,
        ),
    )
    .await;
    assert!(
        ambig_resp.error.is_some(),
        "ambiguous untyped id must be refused: {:?}",
        ambig_resp
    );

    // 6. Reading by explicit `threadId` MUST return Thread A (`by-id`) even when Thread B has `name == A.id`.
    let op = operator_caller();
    let get_by_id = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.metadata.get".into(),
            params: Some(json!({ "threadId": "th_collide" })),
        },
    )
    .await;
    assert!(
        get_by_id.error.is_none(),
        "explicit threadId read failed: {:?}",
        get_by_id.error
    );
    assert_eq!(
        get_by_id.result.unwrap()["metadata"],
        json!({ "tag": "by-id" })
    );

    // 7. Reading by explicit `name` MUST return Thread B (`by-name`).
    let get_by_name = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.metadata.get".into(),
            params: Some(json!({ "name": "th_collide" })),
        },
    )
    .await;
    assert!(
        get_by_name.error.is_none(),
        "explicit name read failed: {:?}",
        get_by_name.error
    );
    assert_eq!(
        get_by_name.result.unwrap()["metadata"],
        json!({ "tag": "by-name" })
    );

    // 8. Reading with `threadId: "alpha"` (a name, not an id) MUST NOT fall back to name.
    let get_wrong_id = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.metadata.get".into(),
            params: Some(json!({ "threadId": "alpha" })),
        },
    )
    .await;
    assert!(
        get_wrong_id.error.is_some(),
        "threadId read must not fall back to name: {:?}",
        get_wrong_id
    );

    // 9. Reading with both `threadId` and `name`, or untyped colliding `id`, MUST be refused.
    let get_both = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.metadata.get".into(),
            params: Some(json!({ "threadId": "th_collide", "name": "th_collide" })),
        },
    )
    .await;
    assert!(
        get_both.error.is_some(),
        "multiple selectors on read must be refused: {:?}",
        get_both
    );

    let get_ambig = route_request(
        &state,
        Some(op.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "thread.metadata.get".into(),
            params: Some(json!({ "id": "th_collide" })),
        },
    )
    .await;
    assert!(
        get_ambig.error.is_some(),
        "ambiguous untyped id read must be refused: {:?}",
        get_ambig
    );

    // 10. `channels.list` MUST still surface Thread A's metadata despite B.name == A.id.
    let listed = route_request(
        &state,
        Some(op),
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: None,
            method: "channels.list".into(),
            params: Some(json!({})),
        },
    )
    .await;
    assert!(
        listed.error.is_none(),
        "channels.list failed: {:?}",
        listed.error
    );
    let threads = listed.result.unwrap()["threads"]
        .as_array()
        .cloned()
        .unwrap();
    let th_a = threads
        .iter()
        .find(|t| t["threadId"] == "th_collide")
        .expect("Thread A listed");
    let th_b = threads
        .iter()
        .find(|t| t["threadId"] == "th_other")
        .expect("Thread B listed");
    assert_eq!(th_a["metadata"], json!({ "tag": "by-id" }));
    assert_eq!(th_b["metadata"], json!({ "tag": "by-name" }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn older_message_never_replaces_newer_unread_head() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");

    state.core_events.publish_unread_event(
        "thread",
        "ops",
        json!({
            "action": "message",
            "scope": "thread",
            "target": "ops",
            "messageId": "m_newer",
            "createdAt": 2000,
        }),
        2000,
    );
    state.core_events.publish_unread_event(
        "thread",
        "ops",
        json!({
            "action": "message",
            "scope": "thread",
            "target": "ops",
            "messageId": "m_older",
            "createdAt": 1000,
        }),
        1000,
    );

    let boot_id = "boot-unread-head";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let mut sub_stream = UnixStream::connect(&sock).await.expect("connect live");
    write_frame(
        &mut sub_stream,
        &DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.clone(),
            request_id: "sub-unread-1".into(),
            caller: Some(local_operator_ipc_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({ "events": ["live.unread"] }),
            },
        },
    )
    .await;
    let ack = read_frame_value(&mut sub_stream).await;
    assert!(ack.get("error").is_none(), "subscribe failed: {ack}");
    let snapshot = read_frame_value(&mut sub_stream).await;
    assert_eq!(snapshot["event"], "live.snapshot");

    let heads = snapshot["data"]["channelHeads"].as_array().unwrap();
    let ops_head = heads
        .iter()
        .find(|h| h["scope"] == "thread" && h["target"] == "ops")
        .expect("ops channel head present");
    assert_eq!(
        ops_head["messageId"], "m_newer",
        "older message must never replace a newer unread head: {ops_head}"
    );
    assert_eq!(ops_head["createdAt"], 2000);
}
