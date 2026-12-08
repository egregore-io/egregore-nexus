//! T-1153 daemon-side regression / reproduction tests:
//! 1. Slow `before_send` on a connected Gateway in default `HookGatewayMode::Optional`
//!    must not stall `message.post.send` past the optional budget or head-of-line block
//!    unrelated `WorkerLane::Control` commands (`inbox.subscribe`).
//! 2. In split-authority mode (`DaemonStore`), `hook.metadata.merge` arriving after
//!    delivery settlement has discarded the ephemeral transport `messages` row must not
//!    fail with `NOT_FOUND` (`-32003`).
#![recursion_limit = "256"]

use std::sync::Arc;
use std::time::{Duration, Instant};

use nexus::daemon::gateway_stream_socket::GatewayStreamPublisher;
use nexus::daemon::{command_worker, dispatch, AppState};
use nexus_agent::AdapterRegistry;
use nexus_common::Config;
use nexus_contracts::{
    Caller, GatewayHookCapabilities, HarnessId, HookAction, HookBeforeSendResult,
    HookEvaluationRequest, HookEvaluationResponse, InboxSubscribeRequest, Kind, RegisterRequest,
    Request, SendRequest, SendTarget, SessionId, Tier, JSONRPC_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::{CommandIntents, Inbox, NewCommandIntent};
use nexus_store::DaemonStore;

fn hid(s: &str) -> HarnessId {
    HarnessId::new(s).expect("valid harness id")
}

fn human_register(name: &str, client_key: &str) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: hid("other"),
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Admin,
        kind: Some(Kind::Human),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

fn gateway_admin() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "Nexus Gateway".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    }
}

fn command_intent(
    command_id: &str,
    kind: &str,
    caller: &nexus_contracts::RegisterResponse,
    caller_name: &str,
    caller_client_key: &str,
    request_json: String,
    created_at: i64,
) -> NewCommandIntent {
    NewCommandIntent {
        command_id: command_id.into(),
        kind: kind.into(),
        project: "default".into(),
        caller_name: caller_name.into(),
        caller_session_id: Some(caller.session_id.0.clone()),
        caller_agent_id: caller.agent_id.as_ref().map(|id| id.0.clone()),
        caller_runtime_id: Some(caller.session_id.0.clone()),
        caller_client_key: Some(caller_client_key.into()),
        caller_principal_id: None,
        caller_kind: Some("human".into()),
        caller_tier: Some("admin".into()),
        idempotency_key: None,
        request_json,
        created_at,
    }
}

async fn wait_for_status(
    state: &AppState,
    command_id: &str,
    status: &str,
    timeout: Duration,
) -> Duration {
    let start = Instant::now();
    let deadline = start + timeout;
    loop {
        let row = CommandIntents::new(&state.store)
            .get(command_id)
            .await
            .unwrap()
            .expect("command row exists");
        if row.status == status {
            return start.elapsed();
        }
        assert!(
            Instant::now() < deadline,
            "timed out after {:?} waiting for {command_id} to become {status}; last status was {}",
            start.elapsed(),
            row.status
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn t1153_optional_before_send_stall_must_not_exceed_ipc_budget_or_hol_block_control_lane() {
    let daemon_store = DaemonStore::open(":memory:").await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    assert!(store.has_split_authority());

    let publisher = GatewayStreamPublisher::new(16);
    let bridge = publisher.hook_bridge();
    let (provider, mut incoming) = bridge.connect(GatewayHookCapabilities {
        protocol_version: 1,
        generation: "t1153-stall-gen".to_string(),
        events: vec!["before_send".to_string()],
    });

    // Simulate a Gateway SQLite-worker stall matching live 0.2.6 before_send latency (5s).
    let simulated_gateway_stall = Duration::from_secs(5);
    let gateway_task = tokio::spawn(async move {
        let _keep_provider_alive = provider;
        while let Some(eval) = incoming.recv().await {
            tokio::time::sleep(simulated_gateway_stall).await;
            let reply = match eval.request {
                HookEvaluationRequest::BeforeSend(req) => {
                    HookEvaluationResponse::BeforeSend(HookBeforeSendResult {
                        evaluation_id: req.evaluation_id,
                        action: HookAction::Continue,
                        message: req.message,
                        timing: None,
                        executed_by: Vec::new(),
                    })
                }
                _ => continue,
            };
            _keep_provider_alive.complete(eval.correlation_id, Ok(reply));
        }
    });

    // Production wiring with default Config (HookGatewayMode::Optional).
    let state = AppState::wire_with_registry_and_gateway_stream(
        store,
        &Config::default(),
        AdapterRegistry::new(),
        Some(publisher),
    );
    let sender = state
        .identity
        .register(human_register("Sender One", "ck_sender"))
        .await
        .unwrap();
    let recipient = state
        .identity
        .register(human_register("Recipient Two", "ck_recipient"))
        .await
        .unwrap();

    let worker = command_worker::spawn(state.clone());

    let send_submit = Instant::now();
    CommandIntents::new(&state.store)
        .insert_pending(command_intent(
            "cmd_t1153_send",
            command_kinds::message_post::SEND,
            &sender,
            "Sender One",
            "ck_sender",
            serde_json::to_string(&SendRequest {
                to: SendTarget::dm_name("Recipient Two"),
                summary: None,
                body: "hello during gateway stall".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            })
            .unwrap(),
            1,
        ))
        .await
        .unwrap();

    // Wait until message.post.send is claimed and blocked on before_send.
    wait_for_status(
        &state,
        "cmd_t1153_send",
        "claimed",
        Duration::from_millis(800),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Enqueue an unrelated 1ms Control-lane command (`inbox.subscribe`).
    let subscribe_submit = Instant::now();
    CommandIntents::new(&state.store)
        .insert_pending(command_intent(
            "cmd_t1153_subscribe",
            command_kinds::inbox::SUBSCRIBE,
            &recipient,
            "Recipient Two",
            "ck_recipient",
            serde_json::to_string(&InboxSubscribeRequest {
                timeout_ms: Some(1_000),
                max: Some(10),
            })
            .unwrap(),
            2,
        ))
        .await
        .unwrap();

    let subscribe_done = wait_for_status(
        &state,
        "cmd_t1153_subscribe",
        "done",
        Duration::from_secs(12),
    )
    .await;
    let subscribe_elapsed = subscribe_submit.elapsed();

    let _send_done = wait_for_status(
        &state,
        "cmd_t1153_send",
        "done",
        Duration::from_secs(12),
    )
    .await;
    let send_elapsed = send_submit.elapsed();

    eprintln!(
        "T1153_MEASURED_IPC_STALL send_elapsed_ms={} subscribe_elapsed_ms={} subscribe_wait_ms={}",
        send_elapsed.as_millis(),
        subscribe_elapsed.as_millis(),
        subscribe_done.as_millis()
    );

    worker.abort();
    gateway_task.abort();

    assert!(
        subscribe_elapsed < Duration::from_millis(500),
        "Control-lane HOL blocking: inbox.subscribe stalled {:?} behind before_send (send took {:?})",
        subscribe_elapsed,
        send_elapsed
    );
    assert!(
        send_elapsed < Duration::from_secs(3),
        "Optional-mode message.post.send stalled {:?} waiting on slow Gateway before_send (exceeds 3s optional budget; 31s daemon timeout blows 10s IPC callers)",
        send_elapsed
    );
}

#[tokio::test]
async fn t1153_split_authority_hook_metadata_merge_succeeds_after_settled_message_discard() {
    let daemon_store = DaemonStore::open(":memory:").await.unwrap();
    let store = Arc::new(daemon_store.compatibility_store());
    assert!(store.has_split_authority());

    let state = AppState::wire(store, &Config::default());
    let sender = state
        .identity
        .register(human_register("Sender One", "ck_sender_merge"))
        .await
        .unwrap();
    let _recipient = state
        .identity
        .register(human_register("Recipient Two", "ck_recipient_merge"))
        .await
        .unwrap();

    let caller = Caller {
        agent_id: sender.agent_id.clone(),
        session: sender.session_id.clone(),
        name: "Sender One".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Default::default(),
        access: None,
        principal_id: None,
    };

    let ack = state
        .bus
        .send(
            &caller,
            SendRequest {
                to: SendTarget::dm_name("Recipient Two"),
                summary: None,
                body: "fast-delivered DM".into(),
                mention: vec![],
                metadata: None,
                idempotency_key: None,
                auto_reply: false,
            },
        )
        .await
        .unwrap();

    // Simulate normal fast delivery settlement in split-authority mode
    // (nexus-dispatch/src/event_loop.rs:1907 -> Inbox::discard_settled_message_if_complete).
    state
        .store
        .conn
        .execute(
            "UPDATE in_flight SET state = 'delivered' WHERE message_id = ?1",
            libsql::params![ack.message_id.0.clone()],
        )
        .await
        .unwrap();
    let discarded = Inbox::new(&state.store)
        .discard_settled_message_if_complete(&ack.message_id)
        .await
        .unwrap();
    assert!(
        discarded,
        "split-authority transport must discard settled message row"
    );

    // Gateway AfterReceiptProcessor calls hook.metadata.merge after updating gateway.db.bus_messages.
    let response = dispatch(
        &state,
        Some(gateway_admin()),
        Request {
            jsonrpc: JSONRPC_VERSION.into(),
            id: None,
            method: "hook.metadata.merge".into(),
            params: Some(serde_json::json!({
                "messageId": ack.message_id.0,
                "invocationId": format!("hr_{}", ack.message_id.0),
                "metadata": {}
            })),
        },
    )
    .await;

    eprintln!(
        "T1153_MEASURED_HOOK_MERGE message_id={} discarded={} error={:?}",
        ack.message_id.0, discarded, response.error
    );

    assert!(
        response.error.is_none(),
        "split-authority hook.metadata.merge failed after settled message discard: {:?}",
        response.error
    );
}
