//! End-to-end daemon-backed integration tests for T-1124 desktop-app agents:
//! - `nexus mcp` external auto-registration (identity, presence, inbox, DM round trip)
//! - `nexus desktop bridge --mode stdio` (OpenCode Desktop v2.4+ plugin protocol)
//! - `nexus desktop bridge --mode codex` (Codex Desktop 0.174+ dynamic thread binding + push)
//! - `nexus desktop bridge --mode watch` (Claude Desktop watcher fallback)

use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;

use nexus::cli::commands::desktop::{
    desktop_identity, read_codex_thread_binding, run_codex_bridge_with_injector,
    run_stdio_bridge_io, run_watch_bridge_io, run_watch_bridge_io_with_acker,
    write_codex_thread_binding, BridgeLoopConfig, CodexThreadBinding,
};
use nexus::cli::commands::listen::{ack_subscription_batch, split_ack};
use nexus::cli::commands::mcp::{mcp_identity, run_mcp_io, should_auto_register_mcp, McpArgs};
use nexus::cli::read_client::ReadClient;
use nexus::cli::store_client::StoreClient;
use nexus::daemon::{command_worker, AppState};
use nexus_common::Config;
use nexus_contracts::{
    ConsumeRequest, HarnessId, Kind, NexusBatch, RegisterRequest, RegisterResponse, SendRequest,
    SendTarget, Tier,
};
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

fn fast_bridge_config() -> BridgeLoopConfig {
    BridgeLoopConfig {
        timeout_ms: 120,
        idle_poll_floor: Duration::from_millis(25),
        nack_backoff: Duration::from_millis(30),
        cleanup_wait: Duration::from_millis(200),
        max_per_batch: Some(1),
    }
}

async fn register_peer(state: &AppState, name: &str, client_key: &str) -> StoreClient {
    let req = RegisterRequest {
        agent_id: None,
        name: Some(name.into()),
        harness: hid("other"),
        harness_session_id: format!("hs_{client_key}"),
        project: "default".into(),
        client_key: client_key.into(),
        runtime_credential: None,
        tier: Tier::Agent,
        kind: Some(Kind::Agent),
        locality: Default::default(),
        access: None,
        role: None,
        cwd: None,
    };
    let client = StoreClient::from_store_with_caller_for_tests(
        state.store.clone(),
        name,
        "default",
        Some(client_key.into()),
        Tier::Agent,
        Kind::Agent,
    );
    let _: RegisterResponse = client
        .command(nexus_store::command_kinds::identity::REGISTER, &req)
        .await
        .expect("peer register must succeed");
    StoreClient::from_store_with_identity_for_tests_resolving(state.store.clone(), req)
        .await
        .expect("resolving peer store client")
}

fn external_store_client(state: &AppState, identity: &RegisterRequest) -> StoreClient {
    StoreClient::from_store_with_caller_for_tests(
        state.store.clone(),
        identity.name.clone().unwrap_or_default(),
        identity.project.clone(),
        Some(identity.client_key.clone()),
        identity.tier,
        identity.kind.unwrap_or(Kind::Agent),
    )
}

fn external_read_client(state: &AppState, identity: &RegisterRequest) -> ReadClient {
    ReadClient::from_store_with_caller_for_tests(
        state.store.clone(),
        identity.name.clone().unwrap_or_default(),
        identity.project.clone(),
        None,
        Some(identity.client_key.clone()),
        identity.tier,
    )
}

fn dm_request(to: &str, body: &str) -> SendRequest {
    SendRequest {
        to: SendTarget::Dm {
            name: Some(to.into()),
            agent_id: None,
        },
        summary: None,
        body: body.into(),
        mention: Vec::new(),
        metadata: None,
        idempotency_key: None,
        auto_reply: false,
    }
}

async fn send_dm(sender: &StoreClient, to: &str, body: &str) -> String {
    let ack: nexus_contracts::Ack = sender
        .command(
            nexus_store::command_kinds::message_post::SEND,
            &dm_request(to, body),
        )
        .await
        .expect("dm send must succeed");
    ack.message_id.0
}

async fn send_dm_once_registered(sender: &StoreClient, to: &str, body: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut last_err = None;
    while Instant::now() < deadline {
        match sender
            .command::<_, nexus_contracts::Ack>(
                nexus_store::command_kinds::message_post::SEND,
                &dm_request(to, body),
            )
            .await
        {
            Ok(ack) => return ack.message_id.0,
            Err(err) => {
                last_err = Some(err.message);
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }
    panic!("timed out waiting for {to} to auto-register before DM send; last_err={last_err:?}");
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
        .map(|r| r.get::<String>(0).unwrap())
}

async fn assert_not_settled(state: &AppState, message_id: &str, context: &str) {
    let current = in_flight_state(state, message_id).await;
    assert!(
        !matches!(current.as_deref(), Some("acked") | Some("delivered")),
        "{context}: message {message_id} must not be settled yet; state={current:?}"
    );
}

async fn wait_for_acked(state: &AppState, message_id: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if in_flight_state(state, message_id).await.as_deref() == Some("acked") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "timed out waiting for {message_id} acked; state={:?}",
        in_flight_state(state, message_id).await
    );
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
        .expect("timed out waiting for JSON line")
        .unwrap();
    assert!(n > 0, "unexpected EOF waiting for JSON line");
    serde_json::from_str(line.trim()).unwrap_or_else(|e| panic!("bad JSON '{line}': {e}"))
}

#[test]
fn mcp_auto_register_policy_never_hijacks_managed_agent() {
    let standalone = McpArgs {
        name: "desk-claude".into(),
        project: "default".into(),
        client_key: None,
        agent: None,
        no_auto_register: false,
        channel: false,
    };
    assert!(should_auto_register_mcp(&standalone, None, None, None));

    let opt_out = McpArgs {
        no_auto_register: true,
        ..standalone.clone_for_test()
    };
    assert!(!should_auto_register_mcp(&opt_out, None, None, None));

    // Daemon-launched env vars disable external auto-registration.
    assert!(!should_auto_register_mcp(
        &standalone,
        Some("s_managed_1"),
        None,
        None
    ));
    assert!(!should_auto_register_mcp(
        &standalone,
        None,
        Some("cred_secret"),
        None
    ));

    // Matching NEXUS_CLIENT_KEY (daemon-launched MCP helper) disables auto-registration.
    let keyed = McpArgs {
        name: "desk-claude".into(),
        project: "default".into(),
        client_key: Some("ck_daemon_1".into()),
        agent: None,
        no_auto_register: false,
        channel: false,
    };
    assert!(!should_auto_register_mcp(
        &keyed,
        None,
        None,
        Some("ck_daemon_1")
    ));
    // External config with explicit --client-key (no NEXUS_CLIENT_KEY env) DOES auto-register.
    assert!(should_auto_register_mcp(&keyed, None, None, None));

    // Concrete managed harness label disables external auto-registration.
    let managed_harness = McpArgs {
        name: "desk-codex".into(),
        project: "default".into(),
        client_key: None,
        agent: Some("codex".into()),
        no_auto_register: false,
        channel: false,
    };
    assert!(!should_auto_register_mcp(
        &managed_harness,
        None,
        None,
        None
    ));
}

trait CloneMcpArgs {
    fn clone_for_test(&self) -> McpArgs;
}

impl CloneMcpArgs for McpArgs {
    fn clone_for_test(&self) -> McpArgs {
        McpArgs {
            name: self.name.clone(),
            project: self.project.clone(),
            client_key: self.client_key.clone(),
            agent: self.agent.clone(),
            no_auto_register: self.no_auto_register,
            channel: self.channel,
        }
    }
}

#[tokio::test]
async fn mcp_auto_registers_external_session_appears_in_members_and_round_trips_dm() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    let peer = register_peer(&state, "triage", "ck_triage_mcp").await;

    // External desktop agent connects via `nexus mcp` with ZERO prior `nexus register`!
    let identity = mcp_identity("desk-claude", "default", None, None);
    let store_client = external_store_client(&state, &identity);
    let read_client = external_read_client(&state, &identity);

    let (mut client_to_srv, srv_read) = tokio::io::duplex(64 * 1024);
    let (srv_write, client_from_srv) = tokio::io::duplex(64 * 1024);
    let mut srv_out = BufReader::new(client_from_srv);

    let mcp_task = tokio::spawn(async move {
        run_mcp_io(
            BufReader::new(srv_read),
            srv_write,
            Some(read_client),
            Some(store_client),
            Some(identity),
        )
        .await
    });

    // 1. Initialize succeeds and exposes desktop instructions.
    send_json_line(
        &mut client_to_srv,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
    )
    .await;
    let init_resp = read_json_line(&mut srv_out).await;
    assert!(
        init_resp["result"]["instructions"]
            .as_str()
            .is_some_and(|s| s.contains("nexus-bus")),
        "expected desktop instructions in initialize: {init_resp}"
    );

    // 2. Auto-registered desktop agent already appears in `members`.
    send_json_line(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "members", "arguments": {} }
        }),
    )
    .await;
    let members_resp = read_json_line(&mut srv_out).await;
    let members_text = members_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("");
    assert!(
        members_text.contains("desk-claude"),
        "desk-claude should be auto-registered in members: {members_text}"
    );

    // 3. Peer sends a DM to auto-registered `desk-claude`; desktop reads via `inbox` tool.
    let _dm_id = send_dm(&peer, "desk-claude", "hello from triage").await;
    send_json_line(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "inbox", "arguments": { "timeout_ms": 500 } }
        }),
    )
    .await;
    let inbox_resp = read_json_line(&mut srv_out).await;
    let inbox_text = inbox_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("");
    assert!(
        inbox_text.contains("hello from triage"),
        "expected DM in desk-claude inbox: {inbox_text}"
    );

    // 4. Desktop replies via `dm` tool; peer receives the reply.
    send_json_line(
        &mut client_to_srv,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "dm", "arguments": { "to": "triage", "message": "pong from desk-claude" } }
        }),
    )
    .await;
    let dm_resp = read_json_line(&mut srv_out).await;
    assert_eq!(
        dm_resp["result"]["isError"],
        json!(false),
        "dm failed: {dm_resp}"
    );

    let peer_batch: NexusBatch = peer
        .command(
            nexus_store::command_kinds::inbox::CONSUME,
            &ConsumeRequest {
                timeout_ms: Some(500),
                max: Some(10),
            },
        )
        .await
        .expect("peer consume");
    assert!(
        peer_batch
            .dms
            .iter()
            .any(|m| m.from == "desk-claude" && m.body == "pong from desk-claude"),
        "peer should receive reply DM: {:?}",
        peer_batch.dms
    );

    drop(client_to_srv);
    let mcp_exit = tokio::time::timeout(Duration::from_secs(10), mcp_task)
        .await
        .expect("mcp_task clean exit timeout")
        .unwrap();
    assert_eq!(mcp_exit, ExitCode::SUCCESS);
    worker.abort();
}

#[tokio::test]
async fn stdio_bridge_round_trips_dm_acks_only_after_ack_and_survives_nack() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    let peer = register_peer(&state, "triage", "ck_triage_oc").await;

    let identity = desktop_identity("desk-opencode", "default", None, Some("/tmp/ws"));
    let bridge_client = external_store_client(&state, &identity);

    let (mut plugin_to_bridge, bridge_read) = tokio::io::duplex(64 * 1024);
    let (bridge_write, plugin_from_bridge) = tokio::io::duplex(64 * 1024);
    let mut bridge_out = BufReader::new(plugin_from_bridge);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let bridge_identity = identity.clone();
    let bridge_task = tokio::spawn(async move {
        run_stdio_bridge_io(
            bridge_client,
            bridge_identity,
            BufReader::new(bridge_read),
            bridge_write,
            fast_bridge_config(),
            false,
            shutdown_rx,
        )
        .await
    });

    // Wait briefly for auto-registration, then send DM from peer.
    let msg_id = send_dm_once_registered(&peer, "desk-opencode", "wake up opencode").await;

    // 1. Bridge emits batch JSON line to plugin stdout.
    let first_batch = read_json_line(&mut bridge_out).await;
    assert_eq!(first_batch["type"], "batch");
    let batch_id = first_batch["batchId"].as_str().unwrap().to_string();
    assert!(
        first_batch["text"]
            .as_str()
            .unwrap()
            .contains("wake up opencode"),
        "batch text missing DM body: {first_batch}"
    );
    // Before ack: message MUST NOT be settled yet.
    assert_not_settled(&state, &msg_id, "before client ack").await;

    // 2. Plugin nacks (e.g. no active OpenCode session yet) -> message MUST stay unacked and retry!
    send_json_line(
        &mut plugin_to_bridge,
        &json!({ "type": "nack", "batchId": batch_id, "error": "no active session yet" }),
    )
    .await;
    let second_batch = read_json_line(&mut bridge_out).await;
    assert_eq!(second_batch["batchId"], batch_id);
    assert_not_settled(&state, &msg_id, "after client nack").await;

    // 3. Plugin injects via ctx.session.prompt and sends ack -> NOW marked acked!
    send_json_line(
        &mut plugin_to_bridge,
        &json!({ "type": "ack", "batchId": batch_id }),
    )
    .await;
    wait_for_acked(&state, &msg_id).await;

    // 4. Desktop agent replies via shared MCP identity (`client_key = mcp:desk-opencode`).
    let reply_client = StoreClient::from_store_with_identity_for_tests_resolving(
        state.store.clone(),
        identity.clone(),
    )
    .await
    .unwrap();
    let _ = send_dm(&reply_client, "triage", "pong from opencode").await;

    let peer_batch: NexusBatch = peer
        .command(
            nexus_store::command_kinds::inbox::CONSUME,
            &ConsumeRequest {
                timeout_ms: Some(500),
                max: Some(10),
            },
        )
        .await
        .unwrap();
    assert!(peer_batch
        .dms
        .iter()
        .any(|m| m.from == "desk-opencode" && m.body == "pong from opencode"));

    let _ = shutdown_tx.send(true);
    drop(plugin_to_bridge);
    tokio::time::timeout(Duration::from_secs(10), bridge_task)
        .await
        .expect("stdio bridge exit timeout")
        .unwrap()
        .expect("stdio bridge clean exit");
    worker.abort();
}

#[tokio::test]
async fn stdio_bridge_eof_before_ack_preserves_undelivered_message() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    let peer = register_peer(&state, "triage", "ck_triage_eof").await;
    let identity = desktop_identity("desk-eof", "default", None, None);
    let bridge_client = external_store_client(&state, &identity);

    let (plugin_to_bridge, bridge_read) = tokio::io::duplex(64 * 1024);
    let (bridge_write, plugin_from_bridge) = tokio::io::duplex(64 * 1024);
    let mut bridge_out = BufReader::new(plugin_from_bridge);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let bridge_task = tokio::spawn(async move {
        run_stdio_bridge_io(
            bridge_client,
            identity,
            BufReader::new(bridge_read),
            bridge_write,
            fast_bridge_config(),
            false,
            shutdown_rx,
        )
        .await
    });

    let msg_id = send_dm_once_registered(&peer, "desk-eof", "must not be lost on crash").await;

    let _batch = read_json_line(&mut bridge_out).await;
    // Simulate plugin crash / EOF before sending ack.
    drop(plugin_to_bridge);
    tokio::time::timeout(Duration::from_secs(10), bridge_task)
        .await
        .expect("stdio bridge EOF exit timeout")
        .unwrap()
        .expect("clean EOF exit");

    assert_not_settled(&state, &msg_id, "EOF before ack").await;
    worker.abort();
}

#[tokio::test]
async fn codex_bridge_waits_for_dynamic_thread_binding_retries_failure_and_acks_on_success() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    let peer = register_peer(&state, "triage", "ck_triage_cx").await;
    let identity = desktop_identity("desk-codex", "default", None, Some("/tmp/cx"));
    let bridge_client = external_store_client(&state, &identity);

    let tmp = tempfile::tempdir().unwrap();
    let state_file = tmp.path().join("codex-binding.json");
    let resolver_file = state_file.clone();

    let attempts: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let attempts_for_inj = Arc::clone(&attempts);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let bridge_task = tokio::spawn(async move {
        run_codex_bridge_with_injector(
            bridge_client,
            identity,
            move || read_codex_thread_binding(&resolver_file).map(|b| b.thread_id),
            move |thread_id, text| {
                let log = Arc::clone(&attempts_for_inj);
                async move {
                    let mut guard = log.lock().unwrap();
                    guard.push((thread_id, text));
                    if guard.len() == 1 {
                        Err("simulated transient codex daemon error".into())
                    } else {
                        Ok(())
                    }
                }
            },
            fast_bridge_config(),
            true,
            shutdown_rx,
        )
        .await
    });

    // Wait for bridge auto-registration, then send DM BEFORE any Codex thread is bound.
    let msg_id = send_dm_once_registered(&peer, "desk-codex", "wake codex desktop").await;

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        attempts.lock().unwrap().is_empty(),
        "must not drain or inject before a Codex thread is bound"
    );
    assert_not_settled(&state, &msg_id, "before Codex thread bound").await;

    // Simulate Codex `SessionStart` hook binding the active desktop thread.
    write_codex_thread_binding(
        &state_file,
        &CodexThreadBinding {
            thread_id: "019a-codex-desktop-thread".into(),
            cwd: Some("/tmp/cx".into()),
            updated_at_ms: 1_796_700_000_000,
        },
    )
    .unwrap();

    // Bridge retries after first failure, succeeds on second attempt, acks, and exits (`once=true`).
    tokio::time::timeout(Duration::from_secs(10), bridge_task)
        .await
        .expect("codex bridge exit timeout")
        .unwrap()
        .expect("codex bridge ok");
    wait_for_acked(&state, &msg_id).await;

    let recorded = attempts.lock().unwrap();
    assert_eq!(recorded.len(), 2, "expected 1 failed + 1 succeeded push");
    assert_eq!(recorded[1].0, "019a-codex-desktop-thread");
    assert!(recorded[1].1.contains("wake codex desktop"));
    assert!(recorded[1].1.contains("<nexus-batch"));

    let _ = shutdown_tx.send(true);
    worker.abort();
}

#[tokio::test]
async fn watch_fallback_auto_registers_delivers_dm_and_acks() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    let peer = register_peer(&state, "triage", "ck_triage_watch").await;
    let identity = desktop_identity("desk-watch", "default", None, None);
    let bridge_client = external_store_client(&state, &identity);

    let (watch_write, watch_read) = tokio::io::duplex(64 * 1024);
    let mut reader = BufReader::new(watch_read);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let watch_task = tokio::spawn(async move {
        run_watch_bridge_io(
            bridge_client,
            identity,
            watch_write,
            fast_bridge_config(),
            true,
            true,
            shutdown_rx,
        )
        .await
    });

    let msg_id = send_dm_once_registered(&peer, "desk-watch", "hello claude desktop watcher").await;

    let line = read_json_line(&mut reader).await;
    assert!(line["text"]
        .as_str()
        .unwrap()
        .contains("hello claude desktop watcher"));
    tokio::time::timeout(Duration::from_secs(10), watch_task)
        .await
        .expect("watch fallback exit timeout")
        .unwrap()
        .expect("watch fallback ok");
    wait_for_acked(&state, &msg_id).await;
    worker.abort();
}

#[tokio::test]
async fn watch_fallback_retries_transient_ack_error_without_re_emitting_output() {
    let state = test_state().await;
    let worker = command_worker::spawn(state.clone());

    let peer = register_peer(&state, "triage", "ck_triage_watch_retry").await;
    let identity = desktop_identity("desk-watch-retry", "default", None, None);
    let bridge_client = external_store_client(&state, &identity);

    let (watch_write, watch_read) = tokio::io::duplex(64 * 1024);
    let mut reader = BufReader::new(watch_read);
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    let ack_attempts = Arc::new(Mutex::new(0u32));
    let ack_attempts_clone = ack_attempts.clone();

    let watch_task = tokio::spawn(async move {
        run_watch_bridge_io_with_acker(
            bridge_client,
            identity,
            watch_write,
            fast_bridge_config(),
            true,
            true,
            shutdown_rx,
            move |c, durable| {
                let c = c.clone();
                let durable = durable.clone();
                let counter = ack_attempts_clone.clone();
                async move {
                    let attempt = {
                        let mut guard = counter.lock().unwrap();
                        *guard += 1;
                        *guard
                    };
                    if attempt == 1 {
                        return Err(nexus_contracts::ContractError {
                            code: nexus_contracts::codes::INTERNAL_ERROR,
                            message: "simulated transient ack failure".into(),
                        });
                    }
                    split_ack(&c, &durable.batch).await?;
                    ack_subscription_batch(&c, &durable).await?;
                    Ok(())
                }
            },
        )
        .await
    });

    let msg_id = send_dm_once_registered(
        &peer,
        "desk-watch-retry",
        "transient ack retry must not duplicate stdout",
    )
    .await;

    let first_line = read_json_line(&mut reader).await;
    assert!(first_line["text"]
        .as_str()
        .unwrap()
        .contains("transient ack retry must not duplicate stdout"));

    tokio::time::timeout(Duration::from_secs(10), watch_task)
        .await
        .expect("watch fallback retry exit timeout")
        .unwrap()
        .expect("watch fallback retry ok");

    // Writer is dropped once `watch_task` exits; next read must be EOF (no duplicate line written).
    let mut extra = String::new();
    let n = reader.read_line(&mut extra).await.unwrap();
    assert_eq!(
        n, 0,
        "expected single emitted line, got duplicate: {extra:?}"
    );
    assert_eq!(
        *ack_attempts.lock().unwrap(),
        2,
        "expected 1 transient failure + 1 successful ack"
    );
    wait_for_acked(&state, &msg_id).await;
    worker.abort();
}
