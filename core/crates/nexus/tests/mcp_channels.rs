//! End-to-end integration tests for Claude Code Channels push in `nexus mcp`.
//!
//! Covers Prism's T-1122 R1 controls:
//! 1. Unchanged ordinary MCP initialization (default `--channel` off) leaves DMs strictly `pending`.
//! 2. Policy-disabled / no-handler consumer (reads & drops notifications even with `--channel` on)
//!    cannot ACK DMs even while calling other MCP tools, leaving the DM deliverable after EOF.
//! 3. Supported enabled consumer wakes, confirms via `ack_message_id` on reply or explicit
//!    `channel_ack`, and advances cleanly to subsequent queued DMs.
//! 4. Broken stdout pipe never ACKs.
//! 5. Managed daemon-owned agents stop the channel loop cleanly while keeping MCP tools working.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use nexus::cli::commands::mcp::channel::ChannelLoopConfig;
use nexus::cli::commands::mcp::run_mcp_io_with_channel;
use nexus::cli::read_client::ReadClient;
use nexus::cli::store_client::StoreClient;
use nexus::daemon::{command_worker, AppState};
use nexus_common::Config;
use nexus_contracts::{
    ConsumeRequest, HarnessId, Kind, NexusBatch, RegisterRequest, SendRequest, SendTarget, Tier,
};
use nexus_store::repos::InboxSubscriptions;
use nexus_store::Store;

fn hid(name: &str) -> HarnessId {
    HarnessId::new(name).unwrap()
}

async fn test_state() -> AppState {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    let state = AppState::wire(store, &Config::default());
    state
        .wait_for_runtime_identity_ready()
        .await
        .expect("runtime identity ready");
    state
}

fn register_req(
    name: &str,
    client_key: &str,
    harness: &str,
    tier: Tier,
    kind: Kind,
) -> RegisterRequest {
    RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: hid(harness),
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier,
        kind: Some(kind),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    }
}

fn fast_channel_config() -> ChannelLoopConfig {
    ChannelLoopConfig {
        timeout_ms: 150,
        idle_poll_floor: Duration::from_millis(25),
        cleanup_wait: Duration::from_millis(200),
        max_per_batch: Some(1),
    }
}

async fn send_json_line<W: AsyncWriteExt + Unpin>(writer: &mut W, value: &Value) {
    let mut line = serde_json::to_vec(value).unwrap();
    line.push(b'\n');
    writer.write_all(&line).await.unwrap();
    writer.flush().await.unwrap();
}

async fn read_json_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Value {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .expect("timed out waiting for MCP stdout line")
        .unwrap();
    assert!(n > 0, "unexpected EOF on MCP stdout");
    serde_json::from_str(line.trim())
        .unwrap_or_else(|err| panic!("invalid JSON line '{line}': {err}"))
}

async fn in_flight_state(state: &AppState, message_id: &str) -> Option<String> {
    let mut rows = state
        .store
        .conn
        .query(
            &format!(
                "SELECT state FROM in_flight WHERE message_id = '{}'",
                message_id.replace('\'', "''")
            ),
            (),
        )
        .await
        .unwrap();
    rows.next()
        .await
        .unwrap()
        .map(|row| row.get::<String>(0).unwrap())
}

async fn wait_for_in_flight_state(state: &AppState, message_id: &str, expected: &str) {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if in_flight_state(state, message_id).await.as_deref() == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for in_flight state '{expected}' on {message_id}; got {:?}",
            in_flight_state(state, message_id).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn mcp_channel_enabled_consumer_wakes_confirms_replies_and_advances_queue() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    state
        .identity
        .register(register_req(
            "alice",
            "ck_alice",
            "other",
            Tier::Admin,
            Kind::Human,
        ))
        .await
        .unwrap();
    let ext_reg = register_req(
        "ext-claude",
        "ck_ext_claude",
        "other",
        Tier::Agent,
        Kind::Agent,
    );
    state.identity.register(ext_reg.clone()).await.unwrap();

    let ext_store = StoreClient::from_store_with_identity_for_tests_resolving(
        Arc::clone(&state.store),
        ext_reg.clone(),
    )
    .await
    .unwrap();
    let ext_read = ReadClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "ext-claude",
        "default",
        None,
        Some("ck_ext_claude".into()),
        Tier::Agent,
    );
    let alice_store = StoreClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "alice",
        "default",
        Some("ck_alice".into()),
        Tier::Admin,
        Kind::Human,
    );

    let (mut client_to_server, server_stdin) = tokio::io::duplex(8192);
    let (server_stdout, client_from_server) = tokio::io::duplex(8192);
    let mut server_out = BufReader::new(client_from_server);

    let mcp_task = tokio::spawn(run_mcp_io_with_channel(
        BufReader::new(server_stdin),
        server_stdout,
        Some(ext_read),
        Some(ext_store),
        None,
        true,
        fast_channel_config(),
    ));

    // 1. Handshake with explicit --channel opt-in declares capability and instructions.
    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "test-claude", "version": "1.0.0" }
            }
        }),
    )
    .await;
    let init_resp = read_json_line(&mut server_out).await;
    assert_eq!(init_resp["id"], json!(1));
    assert_eq!(
        init_resp["result"]["capabilities"]["experimental"]["claude/channel"],
        json!({})
    );
    assert!(init_resp["result"]["instructions"].as_str().is_some());

    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // 2. Alice queues two DMs for ext-claude with no external watcher running.
    let dm1 = alice_store
        .message_post_send(&SendRequest {
            to: SendTarget::dm_name("ext-claude"),
            body: "ping 1 over claude channel".into(),
            summary: None,
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        })
        .await
        .unwrap();
    let dm2 = alice_store
        .message_post_send(&SendRequest {
            to: SendTarget::dm_name("ext-claude"),
            body: "ping 2 over claude channel".into(),
            summary: None,
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        })
        .await
        .unwrap();

    // 3. Server pushes DM 1 on stdout, but MUST NOT ack merely because stdout flushed.
    let pushed1 = read_json_line(&mut server_out).await;
    assert_eq!(pushed1["jsonrpc"], json!("2.0"));
    assert!(pushed1.get("id").is_none());
    assert_eq!(pushed1["method"], json!("notifications/claude/channel"));
    assert_eq!(
        pushed1["params"]["content"],
        json!("ping 1 over claude channel")
    );
    assert_eq!(
        pushed1["params"]["meta"]["message_id"],
        json!(dm1.message_id.0)
    );
    assert_eq!(pushed1["params"]["meta"]["from"], json!("alice"));
    assert_eq!(pushed1["params"]["meta"]["kind"], json!("human"));
    assert_eq!(pushed1["params"]["meta"]["scope"], json!("dm"));

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_ne!(
        in_flight_state(&state, &dm1.message_id.0).await.as_deref(),
        Some("acked"),
        "stdout flush alone must not ack DM 1 before consumer confirmation"
    );

    // 4. Enabled consumer wakes and replies with ack_message_id -> sends reply AND acks DM 1.
    //    Confirming DM 1 wakes the push loop immediately, so DM 2's notification and the id=2
    //    tool response may arrive in either order on the shared stdio stream.
    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "dm",
                "arguments": {
                    "to": "alice",
                    "message": "pong 1 from channel session",
                    "ack_message_id": dm1.message_id.0
                }
            }
        }),
    )
    .await;
    let first = read_json_line(&mut server_out).await;
    let second = read_json_line(&mut server_out).await;
    let (reply_resp, pushed2) = if first.get("id") == Some(&json!(2)) {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(reply_resp["id"], json!(2));
    assert_eq!(reply_resp["result"]["isError"], json!(false));
    wait_for_in_flight_state(&state, &dm1.message_id.0, "acked").await;

    // 5. Confirming DM 1 released the push loop to deliver DM 2; confirm DM 2 via channel_ack.
    assert_eq!(pushed2["method"], json!("notifications/claude/channel"));
    assert_eq!(
        pushed2["params"]["content"],
        json!("ping 2 over claude channel")
    );
    assert_eq!(
        pushed2["params"]["meta"]["message_id"],
        json!(dm2.message_id.0)
    );

    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "channel_ack",
                "arguments": { "message_id": dm2.message_id.0 }
            }
        }),
    )
    .await;
    let ack_resp = read_json_line(&mut server_out).await;
    assert_eq!(ack_resp["id"], json!(3));
    assert_eq!(ack_resp["result"]["isError"], json!(false));
    wait_for_in_flight_state(&state, &dm2.message_id.0, "acked").await;

    // 6. Closing stdin shuts down cleanly and unsubscribes.
    drop(client_to_server);
    let code = tokio::time::timeout(Duration::from_secs(3), mcp_task)
        .await
        .expect("mcp task should shut down promptly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);

    let active_subs = InboxSubscriptions::new(&state.store)
        .list_active()
        .await
        .unwrap();
    assert!(
        active_subs.is_empty(),
        "expected inbox subscription to be cleaned up on MCP EOF, found: {active_subs:?}"
    );

    worker.abort();
}

#[tokio::test]
async fn mcp_channel_policy_disabled_no_handler_cannot_ack_and_leaves_dm_deliverable() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    state
        .identity
        .register(register_req(
            "alice",
            "ck_alice",
            "other",
            Tier::Admin,
            Kind::Human,
        ))
        .await
        .unwrap();
    let ext_reg = register_req(
        "ext-policy-off",
        "ck_ext_policy_off",
        "other",
        Tier::Agent,
        Kind::Agent,
    );
    state.identity.register(ext_reg.clone()).await.unwrap();

    let ext_store = StoreClient::from_store_with_identity_for_tests_resolving(
        Arc::clone(&state.store),
        ext_reg.clone(),
    )
    .await
    .unwrap();
    let ext_read = ReadClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "ext-policy-off",
        "default",
        None,
        Some("ck_ext_policy_off".into()),
        Tier::Agent,
    );
    let alice_store = StoreClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "alice",
        "default",
        Some("ck_alice".into()),
        Tier::Admin,
        Kind::Human,
    );

    let (mut client_to_server, server_stdin) = tokio::io::duplex(8192);
    let (server_stdout, client_from_server) = tokio::io::duplex(8192);
    let mut server_out = BufReader::new(client_from_server);

    // Even when --channel is explicitly opted in, simulate a Desktop or Team-policy-disabled
    // client that connects, initializes, and silently drops notifications/claude/channel.
    let mcp_task = tokio::spawn(run_mcp_io_with_channel(
        BufReader::new(server_stdin),
        server_stdout,
        Some(ext_read),
        Some(ext_store.clone()),
        None,
        true,
        fast_channel_config(),
    ));

    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let _ = read_json_line(&mut server_out).await;
    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    let dm = alice_store
        .message_post_send(&SendRequest {
            to: SendTarget::dm_name("ext-policy-off"),
            body: "must survive policy-disabled consumer".into(),
            summary: None,
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        })
        .await
        .unwrap();

    // Policy-disabled host reads and discards the notification on stdout without a channel handler.
    let discarded = read_json_line(&mut server_out).await;
    assert_eq!(discarded["method"], json!("notifications/claude/channel"));
    assert_eq!(
        discarded["params"]["meta"]["message_id"],
        json!(dm.message_id.0)
    );

    // Unrelated tool calls — including a manual DM to alice without ack_message_id and a wrong
    // channel_ack id — must NEVER acknowledge the unseen DM.
    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "members", "arguments": {} }
        }),
    )
    .await;
    let members_resp = read_json_line(&mut server_out).await;
    assert_eq!(members_resp["id"], json!(2));
    assert_eq!(members_resp["result"]["isError"], json!(false));

    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "dm",
                "arguments": { "to": "alice", "message": "unrelated manual dm" }
            }
        }),
    )
    .await;
    let manual_dm_resp = read_json_line(&mut server_out).await;
    assert_eq!(manual_dm_resp["id"], json!(3));
    assert_eq!(manual_dm_resp["result"]["isError"], json!(false));

    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "channel_ack",
                "arguments": { "message_id": "m_wrong_id" }
            }
        }),
    )
    .await;
    let wrong_ack_resp = read_json_line(&mut server_out).await;
    assert_eq!(wrong_ack_resp["id"], json!(4));
    assert_eq!(wrong_ack_resp["result"]["isError"], json!(true));

    assert_ne!(
        in_flight_state(&state, &dm.message_id.0).await.as_deref(),
        Some("acked"),
        "policy-disabled/no-handler consumer must never ACK an unconfirmed DM"
    );

    // Client disconnects cleanly without ever confirming; DM remains unacked and deliverable.
    drop(client_to_server);
    let code = tokio::time::timeout(Duration::from_secs(3), mcp_task)
        .await
        .expect("mcp task should shut down promptly on EOF")
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);

    assert_ne!(
        in_flight_state(&state, &dm.message_id.0).await.as_deref(),
        Some("acked"),
        "DM must stay unacked after policy-disabled client disconnects"
    );

    // Prove zero message loss: a subsequent consumer still drains the exact DM.
    let recovered: NexusBatch = ext_store
        .command(
            nexus_store::command_kinds::inbox::CONSUME,
            &ConsumeRequest {
                timeout_ms: Some(100),
                max: Some(10),
            },
        )
        .await
        .unwrap();
    assert!(
        recovered
            .dms
            .iter()
            .any(|m| m.id == dm.message_id && m.body == "must survive policy-disabled consumer"),
        "expected unacked DM to remain deliverable after policy-disabled MCP exit; got: {:?}",
        recovered.dms
    );

    worker.abort();
}

#[tokio::test]
async fn mcp_channel_does_not_ack_when_stdout_breaks_before_delivery() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    state
        .identity
        .register(register_req(
            "alice",
            "ck_alice",
            "other",
            Tier::Admin,
            Kind::Human,
        ))
        .await
        .unwrap();
    let ext_reg = register_req("ext-drop", "ck_ext_drop", "other", Tier::Agent, Kind::Agent);
    state.identity.register(ext_reg.clone()).await.unwrap();

    let ext_store = StoreClient::from_store_with_identity_for_tests_resolving(
        Arc::clone(&state.store),
        ext_reg.clone(),
    )
    .await
    .unwrap();
    let alice_store = StoreClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "alice",
        "default",
        Some("ck_alice".into()),
        Tier::Admin,
        Kind::Human,
    );

    let (mut client_to_server, server_stdin) = tokio::io::duplex(8192);
    let (server_stdout, client_from_server) = tokio::io::duplex(8192);
    let mut server_out = BufReader::new(client_from_server);

    let mcp_task = tokio::spawn(run_mcp_io_with_channel(
        BufReader::new(server_stdin),
        server_stdout,
        None,
        Some(ext_store),
        None,
        true,
        fast_channel_config(),
    ));

    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let _ = read_json_line(&mut server_out).await;
    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    // Wait until the subscription is active, then drop client's read side (broken stdout pipe).
    let sub_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if !InboxSubscriptions::new(&state.store)
            .list_active()
            .await
            .unwrap()
            .is_empty()
        {
            break;
        }
        assert!(
            Instant::now() < sub_deadline,
            "timed out waiting for subscription"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(server_out);

    // Send a DM while stdout is broken; channel task must fail write and leave message unacked.
    let dm_ack = alice_store
        .message_post_send(&SendRequest {
            to: SendTarget::dm_name("ext-drop"),
            body: "must not be silently acked".into(),
            summary: None,
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        })
        .await
        .unwrap();

    let unsub_deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if InboxSubscriptions::new(&state.store)
            .list_active()
            .await
            .unwrap()
            .is_empty()
        {
            break;
        }
        assert!(
            Instant::now() < unsub_deadline,
            "channel loop should exit after broken stdout"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_ne!(
        in_flight_state(&state, &dm_ack.message_id.0)
            .await
            .as_deref(),
        Some("acked"),
        "message must remain unacked when writing notifications/claude/channel fails"
    );

    drop(client_to_server);
    let _ = tokio::time::timeout(Duration::from_secs(3), mcp_task).await;
    worker.abort();
}

#[tokio::test]
async fn mcp_channel_stops_cleanly_for_managed_agent_while_tools_keep_working() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    // Managed harness (`codex` != `other`) — daemon rejects `inbox.subscribe`.
    let managed_reg = register_req(
        "managed-codex",
        "ck_managed_codex",
        "codex",
        Tier::Agent,
        Kind::Agent,
    );
    state.identity.register(managed_reg.clone()).await.unwrap();

    let managed_store = StoreClient::from_store_with_identity_for_tests_resolving(
        Arc::clone(&state.store),
        managed_reg.clone(),
    )
    .await
    .unwrap();
    let managed_read = ReadClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "managed-codex",
        "default",
        None,
        Some("ck_managed_codex".into()),
        Tier::Agent,
    );

    let (mut client_to_server, server_stdin) = tokio::io::duplex(8192);
    let (server_stdout, client_from_server) = tokio::io::duplex(8192);
    let mut server_out = BufReader::new(client_from_server);

    let mcp_task = tokio::spawn(run_mcp_io_with_channel(
        BufReader::new(server_stdin),
        server_stdout,
        Some(managed_read),
        Some(managed_store),
        None,
        true,
        fast_channel_config(),
    ));

    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let _ = read_json_line(&mut server_out).await;
    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    tokio::time::sleep(Duration::from_millis(150)).await;

    send_json_line(
        &mut client_to_server,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "members", "arguments": {} }
        }),
    )
    .await;
    let members_resp = read_json_line(&mut server_out).await;
    assert_eq!(members_resp["id"], json!(2));
    assert_eq!(members_resp["result"]["isError"], json!(false));

    let active_subs = InboxSubscriptions::new(&state.store)
        .list_active()
        .await
        .unwrap();
    assert!(
        active_subs.is_empty(),
        "managed agent must never hold an active inbox subscription"
    );

    drop(client_to_server);
    let code = tokio::time::timeout(Duration::from_secs(3), mcp_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    worker.abort();
}

#[tokio::test]
async fn mcp_default_ordinary_client_leaves_dm_pending() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    state
        .identity
        .register(register_req(
            "alice",
            "ck_alice",
            "other",
            Tier::Admin,
            Kind::Human,
        ))
        .await
        .unwrap();
    let ext_reg = register_req(
        "ext-quiet",
        "ck_ext_quiet",
        "other",
        Tier::Agent,
        Kind::Agent,
    );
    state.identity.register(ext_reg.clone()).await.unwrap();

    let ext_store = StoreClient::from_store_with_identity_for_tests_resolving(
        Arc::clone(&state.store),
        ext_reg,
    )
    .await
    .unwrap();
    let alice_store = StoreClient::from_store_with_caller_for_tests(
        Arc::clone(&state.store),
        "alice",
        "default",
        Some("ck_alice".into()),
        Tier::Admin,
        Kind::Human,
    );

    let (mut client_to_server, server_stdin) = tokio::io::duplex(8192);
    let (server_stdout, client_from_server) = tokio::io::duplex(8192);
    let mut server_out = BufReader::new(client_from_server);

    // Default `nexus mcp` (`channel_enabled = false`) for ordinary tools-only MCP clients.
    let mcp_task = tokio::spawn(run_mcp_io_with_channel(
        BufReader::new(server_stdin),
        server_stdout,
        None,
        Some(ext_store),
        None,
        false,
        fast_channel_config(),
    ));

    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let init_resp = read_json_line(&mut server_out).await;
    assert!(init_resp["result"]["capabilities"]
        .get("experimental")
        .is_none());
    assert!(init_resp["result"]["instructions"]
        .as_str()
        .is_none_or(|s| !s.contains("<channel") && !s.contains("channel_ack")));

    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )
    .await;

    let dm_ack = alice_store
        .message_post_send(&SendRequest {
            to: SendTarget::dm_name("ext-quiet"),
            body: "stay pending for ordinary mcp client".into(),
            summary: None,
            mention: vec![],
            metadata: None,
            idempotency_key: None,
            auto_reply: false,
        })
        .await
        .unwrap();

    // Send a synchronous tools/list request — no unsolicited notification may precede it,
    // no channel_ack tool is exposed, no subscription is created, and DM stays strictly pending.
    tokio::time::sleep(Duration::from_millis(150)).await;
    send_json_line(
        &mut client_to_server,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
    )
    .await;
    let list_resp = read_json_line(&mut server_out).await;
    assert_eq!(list_resp["id"], json!(2));
    assert!(list_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["name"] != "channel_ack"));

    let active_subs = InboxSubscriptions::new(&state.store)
        .list_active()
        .await
        .unwrap();
    assert!(
        active_subs.is_empty(),
        "ordinary default MCP client must never open an inbox subscription"
    );
    assert_eq!(
        in_flight_state(&state, &dm_ack.message_id.0)
            .await
            .as_deref(),
        Some("pending"),
        "DM must remain strictly pending when --channel opt-in is not set"
    );

    drop(client_to_server);
    let code = tokio::time::timeout(Duration::from_secs(3), mcp_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    worker.abort();
}
