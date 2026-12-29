//! Regression tests for messaging identity isolation, single-commit live event publication,
//! fail-closed unread acknowledgment, and thread-ID-scoped metadata updates.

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
use nexus_contracts::ids::{AgentId, MessageId, ProjectId, SessionId, ThreadId};
use nexus_contracts::{
    Caller, DaemonIpcCall, DaemonIpcCaller, DaemonIpcRequest, DaemonIpcResponse, Kind, Locality,
    Message, Provenance, Request, Scope, SendContext, SendRequest, SendTarget, Tier,
    DAEMON_IPC_PROTOCOL_VERSION, JSONRPC_VERSION,
};
use nexus_store::repos::metadata::{Metadata, MetadataEntity};
use nexus_store::repos::sessions::NewSession;
use nexus_store::repos::{
    AgentRuntimes, Agents, Messages, NewAgent, NewAgentRuntime, Sessions, Threads,
};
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
    stream.write_u32(bytes.len() as u32).await.unwrap();
    stream.write_all(&bytes).await.unwrap();
    stream.flush().await.unwrap();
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
    serde_json::from_slice(&buf).expect("parse frame")
}

async fn drain_events_for(stream: &mut UnixStream, wait: Duration) -> Vec<Value> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let len = match tokio::time::timeout(remaining, stream.read_u32()).await {
            Ok(Ok(l)) => l as usize,
            _ => break,
        };
        let mut buf = vec![0_u8; len];
        if stream.read_exact(&mut buf).await.is_err() {
            break;
        }
        out.push(serde_json::from_slice(&buf).expect("parse event frame"));
    }
    out
}

async fn send_ipc_query(
    sock: &std::path::Path,
    token: &str,
    caller: Option<DaemonIpcCaller>,
    method: &str,
    params: Value,
) -> DaemonIpcResponse {
    let mut stream = UnixStream::connect(sock).await.expect("connect ipc");
    let req = DaemonIpcRequest {
        version: DAEMON_IPC_PROTOCOL_VERSION,
        token: token.to_string(),
        request_id: format!("req-{}", uuid::Uuid::new_v4().simple()),
        caller,
        call: DaemonIpcCall::Query {
            method: method.to_string(),
            params,
        },
    };
    write_frame(&mut stream, &req).await;
    let val = read_frame_value(&mut stream).await;
    serde_json::from_value(val).expect("DaemonIpcResponse")
}

fn sign_live_command(
    key: &SigningKey,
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
    let sig = key.sign(&proof.signing_bytes());
    proof.sig = B64_STD.encode(sig.to_bytes());
    json!({
        "callId": call_id,
        "method": method,
        "params": params,
        "operatorProof": proof,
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
        .expect("create agent");
    AgentRuntimes::new(store)
        .create(NewAgentRuntime {
            runtime_id: session_id.into(),
            agent_id: agent_id.into(),
            harness: "claude".into(),
            cwd: Some("/tmp".into()),
            transport: Some("acp".into()),
            presence: Some("live".into()),
            active: true,
        })
        .await
        .expect("create runtime");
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
            cwd: Some("/tmp".into()),
            project: "default".into(),
            transport: Some("acp".into()),
        })
        .await
        .expect("register session");
    store
        .conn
        .execute(
            "UPDATE sessions SET agent_id = ?1 WHERE session_id = ?2",
            libsql::params![agent_id, session_id],
        )
        .await
        .expect("bind session agent_id");
}

/// Requesting DM history for a newly created agent that reuses an older agent's display
/// name MUST filter by proven agent ID on both participants before LIMIT, never returning the
/// older agent's messages or starving the page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dm_history_filters_reused_name_by_proven_id_before_limit() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();

    // Seed viewer "viewer-role" (plus an older identity that previously held the same name)
    // and two peers where the newer identity reuses "peer-role".
    seed_agent(&store, "viewer-role", "a_viewer_old", "s_viewer_old").await;
    Agents::new(&store)
        .rename("a_viewer_old", "viewer-role-retired")
        .await
        .unwrap();
    Agents::new(&store).disable("a_viewer_old").await.unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET name = 'viewer-role-retired' WHERE session_id = 's_viewer_old'",
            (),
        )
        .await
        .unwrap();
    seed_agent(&store, "viewer-role", "a_viewer_new", "s_viewer_new").await;

    seed_agent(&store, "peer-role", "a_peer_old", "s_peer_old").await;
    Agents::new(&store)
        .rename("a_peer_old", "peer-role-retired")
        .await
        .unwrap();
    Agents::new(&store).disable("a_peer_old").await.unwrap();
    store
        .conn
        .execute(
            "UPDATE sessions SET name = 'peer-role-retired' WHERE session_id = 's_peer_old'",
            (),
        )
        .await
        .unwrap();
    seed_agent(&store, "peer-role", "a_peer_new", "s_peer_new").await;

    let base_ts = now() - 60_000;
    let insert_dm = |id: &str,
                     from_name: &str,
                     from_id: &str,
                     to_name: &str,
                     to_id: &str,
                     body: &str,
                     ts: i64| {
        let store = store.clone();
        let id = id.to_string();
        let from_name = from_name.to_string();
        let from_id = from_id.to_string();
        let to_name = to_name.to_string();
        let to_id = to_id.to_string();
        let body = body.to_string();
        async move {
            let msg = Message {
                id: MessageId(id.clone()),
                from: from_name.clone(),
                scope: Scope::Dm,
                thread: None,
                topic: None,
                summary: None,
                body,
                provenance: Provenance {
                    from: from_name,
                    kind: Kind::Agent,
                    locality: Locality::Local,
                    access: None,
                    via: None,
                    node: None,
                    thread: None,
                    topic: None,
                    stamp: None,
                },
                project: ProjectId("default".into()),
                created_at: ts,
                auto_reply: false,
                relay: None,
            };
            Messages::new(&store)
                .insert_with_agents(&msg, Some(&from_id), Some(&to_id))
                .await
                .unwrap();
            store
                .conn
                .execute(
                    "UPDATE messages SET to_name = ?2 WHERE message_id = ?1",
                    libsql::params![id, to_name],
                )
                .await
                .unwrap();
        }
    };

    // 1 older DM with new peer, followed by 3 newer DMs with old peer (and 1 newer DM for old viewer),
    // all recorded under the reused display names "peer-role" / "viewer-role".
    insert_dm(
        "m_new_peer_a",
        "peer-role",
        "a_peer_new",
        "viewer-role",
        "a_viewer_new",
        "hello from new peer",
        base_ts + 1_000,
    )
    .await;
    insert_dm(
        "m_old_peer_a",
        "peer-role",
        "a_peer_old",
        "viewer-role",
        "a_viewer_new",
        "stale old peer a",
        base_ts + 2_000,
    )
    .await;
    insert_dm(
        "m_old_peer_b",
        "peer-role",
        "a_peer_old",
        "viewer-role",
        "a_viewer_new",
        "stale old peer b",
        base_ts + 3_000,
    )
    .await;
    insert_dm(
        "m_old_peer_c",
        "peer-role",
        "a_peer_old",
        "viewer-role",
        "a_viewer_new",
        "stale old peer c",
        base_ts + 4_000,
    )
    .await;
    insert_dm(
        "m_old_viewer_a",
        "peer-role",
        "a_peer_new",
        "viewer-role",
        "a_viewer_old",
        "stale old viewer",
        base_ts + 5_000,
    )
    .await;

    let current_viewer = agent_caller("viewer-role", "a_viewer_new", "s_viewer_new");
    let resp = route_request(
        &state,
        Some(current_viewer.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "dm.history".into(),
            params: Some(json!({
                "with": "a_peer_new",
                "limit": 2,
            })),
        },
    )
    .await;
    assert!(resp.error.is_none(), "dm.history failed: {:?}", resp.error);
    let items = resp.result.unwrap()["items"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let ids: Vec<&str> = items
        .iter()
        .filter_map(|i| i["messageId"].as_str())
        .collect();
    assert_eq!(
        ids,
        vec!["m_new_peer_a"],
        "must return only new peer's DM with current viewer (not old peer or old viewer, and not starved by limit=2)"
    );

    // Current viewer reusing the old viewer's display name MUST also be refused messages.read on
    // a DM addressed to the old viewer's proven agent_id.
    let read_old_resp = route_request(
        &state,
        Some(current_viewer),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "messages.read".into(),
            params: Some(json!({ "id": "m_old_viewer_a" })),
        },
    )
    .await;
    assert!(
        read_old_resp.error.is_some(),
        "messages.read must refuse reused display name when proven to_agent_id belongs to another agent: {read_old_resp:?}"
    );
}

/// Live bus message publication must emit ONCE per committed message using the committed
/// destination and committed timestamp — zero duplicates on idempotent replay, resolved target on
/// implicit Reply (never `notification` against sender), and covered for direct `bus.send_in_context`
/// (`auto_reply`) sends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bus_message_push_emits_once_with_committed_target_and_timestamp() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();

    seed_agent(&store, "recipient-agent", "a_recipient", "s_recipient").await;
    seed_agent(&store, "sender-agent", "a_sender", "s_sender").await;

    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), "boot-push-once".into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    let mut sub = UnixStream::connect(&sock).await.expect("connect sub");
    write_frame(
        &mut sub,
        &DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.clone(),
            request_id: "sub-push-once".into(),
            caller: Some(local_operator_ipc_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({
                    "events": ["live.message", "live.unread"],
                    "sessions": ["s_unrelated"]
                }),
            },
        },
    )
    .await;
    let ack = read_frame_value(&mut sub).await;
    assert!(ack.get("error").is_none(), "subscribe ack error: {ack}");
    let _snap = read_frame_value(&mut sub).await;

    let sender = agent_caller("sender-agent", "a_sender", "s_sender");
    let recipient = agent_caller("recipient-agent", "a_recipient", "s_recipient");

    // Idempotent replay: send twice with identical idempotencyKey -> strictly ONE push!
    let send_params = json!({
        "to": { "verb": "dm", "name": "recipient-agent" },
        "body": "idempotent hello",
        "idempotencyKey": "idem_push_once",
    });
    let first_resp = route_request(
        &state,
        Some(sender.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "send".into(),
            params: Some(send_params.clone()),
        },
    )
    .await;
    assert!(
        first_resp.error.is_none(),
        "first send failed: {:?}",
        first_resp.error
    );
    let first_mid = first_resp.result.unwrap()["messageId"]
        .as_str()
        .unwrap()
        .to_string();

    tokio::time::sleep(Duration::from_millis(25)).await;
    let replay_resp = route_request(
        &state,
        Some(sender.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "send".into(),
            params: Some(send_params),
        },
    )
    .await;
    assert!(
        replay_resp.error.is_none(),
        "replay send failed: {:?}",
        replay_resp.error
    );
    assert_eq!(
        replay_resp.result.unwrap()["messageId"].as_str().unwrap(),
        first_mid
    );

    let frames_a = drain_events_for(&mut sub, Duration::from_millis(250)).await;
    let msg_frames_a: Vec<&Value> = frames_a
        .iter()
        .filter(|f| f["event"] == "live.message" && f["data"]["messageId"] == first_mid)
        .collect();
    let unread_frames_a: Vec<&Value> = frames_a
        .iter()
        .filter(|f| f["event"] == "live.unread" && f["data"]["messageId"] == first_mid)
        .collect();
    assert_eq!(
        msg_frames_a.len(),
        1,
        "replay must not re-publish live.message"
    );
    assert_eq!(
        unread_frames_a.len(),
        1,
        "replay must not re-publish live.unread"
    );

    // Verify timestamp matches the committed row's created_at.
    let committed_row = Messages::new(&store)
        .page_local_messages(&nexus_store::repos::messages::LocalMessagePageQuery {
            message_id: Some(first_mid.clone()),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("committed dm row");
    assert_eq!(
        msg_frames_a[0]["data"]["createdAt"].as_i64(),
        Some(committed_row.created_at),
        "live.message createdAt must match committed row timestamp"
    );

    // Implicit Reply resolves to DM to sender (NEVER scope='notification' against recipient).
    let reply_resp = route_request(
        &state,
        Some(recipient.clone()),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "send".into(),
            params: Some(json!({
                "to": { "verb": "reply" },
                "body": "implicit reply back to sender"
            })),
        },
    )
    .await;
    assert!(
        reply_resp.error.is_none(),
        "implicit reply failed: {:?}",
        reply_resp.error
    );
    let reply_mid = reply_resp.result.unwrap()["messageId"]
        .as_str()
        .unwrap()
        .to_string();

    let frames_b = drain_events_for(&mut sub, Duration::from_millis(250)).await;
    let reply_msg = frames_b
        .iter()
        .find(|f| f["event"] == "live.message" && f["data"]["messageId"] == reply_mid)
        .expect("implicit reply must emit live.message");
    assert_eq!(
        reply_msg["data"]["scope"], "dm",
        "implicit Reply must publish resolved scope 'dm', got: {reply_msg}"
    );
    assert_eq!(
        reply_msg["data"]["toAgentId"], "a_sender",
        "implicit Reply must publish resolved recipient 'a_sender', got: {reply_msg}"
    );

    // Direct bus.send_in_context (auto_reply path) must also publish live.message + live.unread.
    let auto_ack = state
        .bus
        .send_in_context(
            &sender,
            SendRequest {
                to: SendTarget::Dm {
                    name: Some("recipient-agent".into()),
                    agent_id: Some(AgentId("a_recipient".into())),
                },
                body: "auto-replied direct local dm".into(),
                summary: None,
                mention: Vec::new(),
                idempotency_key: Some("idem_auto_reply_once".into()),
                auto_reply: true,
                metadata: None,
            },
            SendContext::default(),
        )
        .await
        .expect("auto_reply send_in_context");
    let auto_mid = auto_ack.message_id.0.clone();

    let frames_c = drain_events_for(&mut sub, Duration::from_millis(250)).await;
    let auto_msg = frames_c
        .iter()
        .find(|f| f["event"] == "live.message" && f["data"]["messageId"] == auto_mid);
    assert!(
        auto_msg.is_some(),
        "direct bus.send_in_context (auto_reply) must publish live.message; got {frames_c:?}"
    );
    assert_eq!(auto_msg.unwrap()["data"]["autoReply"], true);

    drop(ipc);
}

/// A failing read-acknowledgment DB write in `unread.seen` MUST return an error, MUST NOT
/// broadcast a `live.unread` `seen` event, and MUST NOT cache `status: "done"` for that `callId`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unread_seen_returns_error_without_broadcast_or_cached_success_on_store_failure() {
    let home = tempfile::tempdir().unwrap();
    let db_path = home.path().join("nexus.db");
    let daemon = DaemonStore::open(db_path.to_string_lossy().as_ref())
        .await
        .expect("open split DaemonStore");
    let store = Arc::new(daemon.compatibility_store());
    let state = AppState::wire(store.clone(), &Config::default())
        .with_nexus_home(home.path().to_string_lossy().into_owned());
    state.wait_for_runtime_identity_ready().await.unwrap();

    let boot_id = "boot-ack-fail";
    let ipc = daemon_ipc::spawn_daemon_ipc(state.clone(), boot_id.into(), home.path())
        .expect("spawn_daemon_ipc");
    let sock = ipc.endpoint().path.clone();
    let token = ipc.endpoint().token.clone();

    // Register operator Ed25519 key.
    let op_key = generate_signing_key();
    let reg = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "local.operator.proof.register",
        json!({ "pubkey": B64_STD.encode(op_key.verifying_key().as_bytes()) }),
    )
    .await;
    assert!(reg.error.is_none());
    let attestation: OperatorKeyAttestation =
        serde_json::from_value(reg.result.unwrap()["attestation"].clone()).unwrap();

    // Subscribe to live.unread.
    let mut sub = UnixStream::connect(&sock).await.expect("connect sub");
    write_frame(
        &mut sub,
        &DaemonIpcRequest {
            version: DAEMON_IPC_PROTOCOL_VERSION,
            token: token.clone(),
            request_id: "sub-ack-fail".into(),
            caller: Some(local_operator_ipc_caller()),
            call: DaemonIpcCall::Query {
                method: "live.subscribe".into(),
                params: json!({
                    "events": ["live.unread"],
                    "sessions": ["s_unrelated"]
                }),
            },
        },
    )
    .await;
    let _ack = read_frame_value(&mut sub).await;
    let _snap = read_frame_value(&mut sub).await;

    // Seed a pending in_flight row and install a SQLite trigger that forces UPDATE in_flight to fail.
    let mid = "m_pending_ack";
    Messages::new(&store)
        .insert(&Message {
            id: MessageId(mid.into()),
            from: "agent-alpha".into(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            summary: None,
            body: "pending message awaiting read ack".into(),
            provenance: Provenance {
                from: "agent-alpha".into(),
                kind: Kind::Agent,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            project: ProjectId("default".into()),
            created_at: now(),
            auto_reply: false,
            relay: None,
        })
        .await
        .expect("seed pending message");
    store
        .conn
        .execute(
            "INSERT INTO in_flight (in_flight_id, message_id, recipient_session, state, delivery_timing) \
             VALUES ('if_ack_fail', ?1, 'local-operator', 'pending', 'interrupt')",
            libsql::params![mid],
        )
        .await
        .expect("seed in_flight");
    store
        .conn
        .execute(
            "CREATE TRIGGER fail_in_flight_ack BEFORE UPDATE ON in_flight \
             BEGIN SELECT RAISE(ABORT, 'simulated_read_ack_failure'); END;",
            (),
        )
        .await
        .expect("create failing trigger");

    let seen_params = json!({
        "scope": "dm",
        "target": "agent-alpha",
        "messageIds": [mid],
    });
    let call_id = "call_seen_fail_ack";
    let resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command",
        sign_live_command(
            &op_key,
            &attestation,
            boot_id,
            call_id,
            "unread.seen",
            &seen_params,
        ),
    )
    .await;
    assert!(
        resp.error.is_some(),
        "unread.seen must return an error when mark_human_read_delivered fails, got: {resp:?}"
    );

    // Must NOT broadcast `live.unread` `action: "seen"`.
    let frames = drain_events_for(&mut sub, Duration::from_millis(200)).await;
    let seen_events: Vec<&Value> = frames
        .iter()
        .filter(|f| f["event"] == "live.unread" && f["data"]["action"] == "seen")
        .collect();
    assert!(
        seen_events.is_empty(),
        "failed unread.seen must NOT broadcast seen event: {seen_events:?}"
    );

    // Must NOT cache status="done" for call_id.
    let status_payload = json!({ "callId": call_id });
    let mut status_proof = SignedOperatorProof {
        daemon_boot_id: boot_id.to_string(),
        action: "live.command.status".to_string(),
        target_digest: canonical_target_digest(&status_payload),
        nonce: uuid::Uuid::new_v4().simple().to_string(),
        issued_at_ms: now(),
        attestation: attestation.clone(),
        sig: String::new(),
    };
    status_proof.sig = B64_STD.encode(op_key.sign(&status_proof.signing_bytes()).to_bytes());
    let status_resp = send_ipc_query(
        &sock,
        &token,
        Some(local_operator_ipc_caller()),
        "live.command.status",
        json!({ "callId": call_id, "operatorProof": status_proof }),
    )
    .await;
    assert!(status_resp.error.is_none());
    let status_res = status_resp.result.unwrap();
    assert_ne!(
        status_res["outcome"]["status"].as_str(),
        Some("done"),
        "failed unread.seen must never cache status=done: {status_res}"
    );

    drop(ipc);
}

/// When Channel B's name equals Channel A's thread_id, updating Channel A's metadata by
/// thread_id MUST read and update ONLY Channel A, never touching Channel B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thread_metadata_set_updates_only_matching_thread_id_when_name_collides_with_id() {
    let store = nexus_store::Store::open(":memory:").await.unwrap();
    store.migrate().await.unwrap();

    let threads = Threads::new(&store);
    let tid_a = ThreadId("th_collide_id".into());
    let tid_b = ThreadId("th_distinct_other".into());
    threads
        .create(&tid_a, "general", "default", "operator")
        .await
        .expect("create channel A");
    // Channel B's name equals Channel A's thread_id.
    threads
        .create(&tid_b, "th_collide_id", "default", "operator")
        .await
        .expect("create channel B");

    let meta = Metadata::new(&store);
    let updated = meta
        .set(
            "default",
            MetadataEntity::Thread,
            "th_collide_id",
            &json!({ "topic": "only-channel-a" }),
        )
        .await
        .expect("set metadata on channel A");
    assert_eq!(updated.metadata["topic"], "only-channel-a");

    let meta_a = meta
        .get("default", MetadataEntity::Thread, "th_collide_id")
        .await
        .expect("read channel A");
    assert_eq!(meta_a.metadata["topic"], "only-channel-a");

    let meta_b = meta
        .get("default", MetadataEntity::Thread, "th_distinct_other")
        .await
        .expect("read channel B");
    assert!(
        meta_b.metadata.get("topic").is_none() || meta_b.metadata["topic"].is_null(),
        "Channel B (whose name equals Channel A's ID) MUST NOT be modified; got: {meta_b:?}"
    );
}
