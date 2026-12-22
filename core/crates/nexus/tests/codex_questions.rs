#![cfg(unix)]

//! RED end-to-end integration tests for T-465 Codex Questions through the real daemon
//! `HookDecisionBroker` (as `Arc<dyn ElicitationBrokerPort>`) and authenticated local Unix socket.
//!
//! Covers:
//! 8. End-to-end sync `item/tool/requestUserInput` -> `HookDecisionBroker` -> Unix socket
//!    `subscribe`/`list`/`respond` (`accept` -> `200 OK`) -> Codex WS receives
//!    `{ "answers": { ... } }` -> durable, body-free `hook_records.jsonl` &
//!    `decision_audit.jsonl` with zero `isSecret` leakage.
//! 9. Duplicate or stale Lens reply after accept or timeout returns `409 already_settled`
//!    with zero duplicate or fabricated JSON-RPC responses sent to Codex.
//! 10. Deadline / local-answer race control (fail-closed invariant): short deadline (`150ms`)
//!     expires ONLY the remote Lens card (`state: "expired"`, `resolvedBy: "timeout"`),
//!     rejects late Lens reply with `409 already_settled`, and writes ZERO fabricated
//!     `{ "answers": {} }` JSON-RPC responses to Codex while keeping the native request &
//!     forwarder alive for local TUI resolution.
//!
//! Run: `cargo test -p egregore-nexus --test codex_questions`

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use nexus::daemon::hook_decisions::{
    spawn_hook_decision_server, spawn_hook_decision_server_with_config, BrokerCheckpoint,
    DecisionReplyPayload, DecisionReplyResult, HookDecisionBroker, HookDecisionEndpoint,
    HookDecisionServerConfig,
};
use nexus::daemon::terminal_socket::{
    manifest_env_lock, read_terminal_frame, write_terminal_frame, TerminalFrame,
    TerminalSocketRegistry,
};
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::events::WsEvent;
use nexus_contracts::hook_decisions::NativeResolutionEvidence;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_harness_codex::app_server::protocol::method;
use nexus_harness_codex::app_server::questions::codex_request_user_input_to_acp_records;
use nexus_harness_codex::app_server::{
    spawn_codex_forwarder_with_questions, CodexQuestionConfig, CodexThreadScope, QuestionPort,
};
use nexus_harness_codex::{AutoApprove, CodexAppServerClient, CodexTurnTracker};
use nexus_harness_core::{
    AcpMapping, DecisionCancelReason, DecisionLifecycleState, ElicitationBrokerPort,
    ElicitationDecisionOutcome, ElicitationRequestRecord, NativeElicitationResolution,
    NativeElicitationSignal, OperatorInputObservation, OperatorInputProbe,
};
use nexus_pty::{ScreenModelBackend, TerminalAttachment, TerminalBackend, TerminalWriter};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::accept_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

const MAX_WS_MESSAGE_SIZE: usize = 128 << 20;

fn ws_cfg() -> WebSocketConfig {
    WebSocketConfig {
        max_frame_size: Some(MAX_WS_MESSAGE_SIZE),
        max_message_size: Some(MAX_WS_MESSAGE_SIZE),
        ..WebSocketConfig::default()
    }
}

fn temp_state_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("t465-codex-q-{label}-"))
        .tempdir()
        .expect("create temp state dir")
}

#[derive(Default)]
struct NullSink;

#[async_trait]
impl EventSink for NullSink {
    async fn emit(&self, _e: WsEvent) {}
}

async fn wait_for_socket(path: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    loop {
        if path.exists() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("socket {:?} never appeared", path);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct FakeCodexWsServer {
    sock_path: PathBuf,
    push_tx: mpsc::UnboundedSender<Value>,
    responses_rx: mpsc::UnboundedReceiver<Value>,
    task: tokio::task::JoinHandle<()>,
}

impl FakeCodexWsServer {
    async fn start(state_dir: &std::path::Path, main_thread_id: &str) -> Self {
        let sock_path = state_dir.join("fake-codex.sock");
        let sock_clone = sock_path.clone();
        let main_thread = main_thread_id.to_string();
        let (push_tx, mut push_rx) = mpsc::unbounded_channel::<Value>();
        let (responses_tx, responses_rx) = mpsc::unbounded_channel::<Value>();

        let task = tokio::spawn(async move {
            let _ = std::fs::remove_file(&sock_clone);
            let listener = UnixListener::bind(&sock_clone).expect("bind fake codex ws socket");
            let (stream, _) = listener.accept().await.expect("accept fake codex conn");
            let ws = accept_async_with_config(stream, Some(ws_cfg()))
                .await
                .expect("ws handshake");
            let (mut ws_sink, mut ws_stream) = ws.split();

            loop {
                tokio::select! {
                    maybe_out = push_rx.recv() => {
                        let Some(frame) = maybe_out else {
                            break;
                        };
                        let raw = serde_json::to_string(&frame).unwrap();
                        if ws_sink.send(Message::Text(raw.into())).await.is_err() {
                            break;
                        }
                    }
                    maybe_in = ws_stream.next() => {
                        let msg = match maybe_in {
                            Some(Ok(m)) => m,
                            _ => break,
                        };
                        let text = match msg {
                            Message::Text(t) => t,
                            Message::Close(_) => break,
                            _ => continue,
                        };
                        let frame: Value = match serde_json::from_str(&text) {
                            Ok(v) => v,
                            Err(_) => continue,
                        };
                        let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
                        if !method.is_empty() {
                            if let Some(id_val) = frame.get("id").cloned() {
                                let result = if method == "thread/start" {
                                    json!({ "thread": { "id": main_thread, "sessionId": main_thread } })
                                } else {
                                    json!({})
                                };
                                let reply = serde_json::to_string(&json!({
                                    "jsonrpc": "2.0",
                                    "id": id_val,
                                    "result": result,
                                }))
                                .unwrap();
                                let _ = ws_sink.send(Message::Text(reply.into())).await;
                            }
                        } else {
                            let _ = responses_tx.send(frame);
                        }
                    }
                }
            }
        });

        wait_for_socket(&sock_path).await;
        Self {
            sock_path,
            push_tx,
            responses_rx,
            task,
        }
    }

    fn push(&self, frame: Value) {
        self.push_tx
            .send(frame)
            .expect("fake codex server push channel open");
    }

    async fn recv_response(&mut self, timeout: Duration) -> Value {
        tokio::time::timeout(timeout, self.responses_rx.recv())
            .await
            .expect("timed out waiting for Codex JSON-RPC response")
            .expect("responses channel closed")
    }

    async fn assert_no_extra_response(&mut self, wait: Duration) {
        match tokio::time::timeout(wait, self.responses_rx.recv()).await {
            Err(_) => {}
            Ok(Some(frame)) => panic!("expected zero duplicate JSON-RPC responses, got: {frame}"),
            Ok(None) => {}
        }
    }

    fn shutdown(self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.sock_path);
    }
}

async fn subscribe_lens(
    endpoint: &HookDecisionEndpoint,
    session_id: Option<&str>,
) -> (
    BufReader<tokio::io::ReadHalf<UnixStream>>,
    tokio::io::WriteHalf<UnixStream>,
    Value,
) {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect hook decision socket");
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::new(read_half);
    let req = json!({
        "token": endpoint.token,
        "op": "subscribe",
        "sessionId": session_id,
    });
    write_half
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    write_half.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
        .await
        .expect("snapshot timeout")
        .expect("read snapshot");
    let snapshot: Value = serde_json::from_str(&line).expect("parse snapshot JSON");
    assert_eq!(snapshot["t"], "acp.requests.snapshot");
    assert_eq!(snapshot["seq"], 0);
    (reader, write_half, snapshot)
}

async fn read_event(reader: &mut BufReader<tokio::io::ReadHalf<UnixStream>>) -> Value {
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .expect("event timeout")
        .expect("read event");
    serde_json::from_str(&line).expect("parse event JSON")
}

async fn send_socket_op(endpoint: &HookDecisionEndpoint, req: Value) -> Value {
    let stream = UnixStream::connect(&endpoint.socket_path)
        .await
        .expect("connect socket op");
    let (r_in, mut r_out) = tokio::io::split(stream);
    let mut r_reader = BufReader::new(r_in);
    r_out
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    r_out.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(5), r_reader.read_line(&mut line))
        .await
        .expect("socket op timeout")
        .expect("read socket op response");
    serde_json::from_str(&line).expect("parse socket op JSON")
}

// ---------------------------------------------------------------------------
// Test 8: End-to-end Codex sync question through HookDecisionBroker + socket
// ---------------------------------------------------------------------------

#[tokio::test]
async fn codex_sync_question_end_to_end_through_hook_decision_broker_and_socket() {
    const PROMPT_SENTINEL: &str = "PROMPT_SECRET_SENTINEL_E2E_465";
    const ANSWER_SECRET: &str = "SUPER_SECRET_ANSWER_E2E_465";

    let dir = temp_state_dir("e2e");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let (mut lens_in, _lens_out, snap) =
        subscribe_lens(server.endpoint(), Some("s_codex_q_e2e")).await;
    assert_eq!(snap["items"].as_array().unwrap().len(), 0);

    let mut codex_srv = FakeCodexWsServer::start(dir.path(), "codex-thread-e2e").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    // Wire real HookDecisionBroker directly as Arc<dyn ElicitationBrokerPort>.
    let elicitation_port: Arc<dyn ElicitationBrokerPort> = broker.clone();
    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_q_e2e".into()),
        client,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: elicitation_port,
            agent_id: "a_codex_e2e".into(),
            runtime_id: "rt_codex_e2e".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 42,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-e2e",
            "turnId": "turn-e2e-1",
            "itemId": "item-e2e-1",
            "questions": [
                {
                    "id": "q_region",
                    "header": "Region",
                    "question": "Pick deployment region",
                    "isOther": true,
                    "isSecret": false,
                    "options": [
                        { "label": "us-east-1", "description": "Primary US" },
                        { "label": "eu-west-1", "description": "Primary EU" }
                    ]
                },
                {
                    "id": "q_secret",
                    "header": "Deploy Token",
                    "question": format!("Provide token {PROMPT_SENTINEL}"),
                    "isOther": false,
                    "isSecret": true,
                    "options": null
                }
            ]
        }
    }));

    // 1. Lens receives standard ACP v1 `acp.request` over Unix socket.
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "elicitation/create");
    assert_eq!(open_ev["harness"], "codex");
    assert_eq!(open_ev["agentId"], "a_codex_e2e");
    assert_eq!(open_ev["sessionId"], "s_codex_q_e2e");
    assert_eq!(open_ev["runtimeId"], "rt_codex_e2e");
    assert_eq!(open_ev["params"]["mode"], "form");
    assert_eq!(
        open_ev["params"]["requestedSchema"]["properties"]["question_1"]["_meta"]["isSecret"],
        json!(true)
    );
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let acp_rpc = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "elicitation/create",
        "params": open_ev["params"],
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_rpc).unwrap())
        .expect("Codex elicitation/create over socket must satisfy pinned ACP v1 schema");

    // 2. Unix socket `list` reflects the open pending item.
    let list_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "list",
            "sessionId": "s_codex_q_e2e",
        }),
    )
    .await;
    let listed = list_resp["items"].as_array().expect("list items array");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["requestId"], request_id);

    // 3. Record-first check: `hook_records.jsonl` exists before answer and is body-free.
    let records_before = broker.read_hook_records().expect("read hook records");
    assert_eq!(records_before.len(), 1);
    assert_eq!(records_before[0].harness, "codex");
    assert_eq!(records_before[0].event, method::TOOL_REQUEST_USER_INPUT);
    assert_eq!(records_before[0].acp_mapping, AcpMapping::ElicitationCreate);

    // 4. Lens submits `accept` reply over Unix socket -> 200 OK.
    let reply_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_q_e2e",
            "requestId": request_id,
            "body": {
                "runtimeId": "rt_codex_e2e",
                "method": "elicitation/create",
                "action": "accept",
                "content": {
                    "question_0": "eu-west-1",
                    "question_1": ANSWER_SECRET
                }
            }
        }),
    )
    .await;
    assert_eq!(reply_resp["status"], 200);
    assert_eq!(reply_resp["body"]["state"], "settled");
    assert_eq!(reply_resp["body"]["resolvedBy"], "lens");
    assert_eq!(reply_resp["body"]["selectedOptionId"], "accept");

    // 5. Codex WS receives the exact ToolRequestUserInputResponse payload.
    let codex_resp = codex_srv.recv_response(Duration::from_secs(2)).await;
    assert_eq!(codex_resp["id"], json!(42));
    assert_eq!(
        codex_resp["result"],
        json!({
            "answers": {
                "q_region": { "answers": ["eu-west-1"] },
                "q_secret": { "answers": [ANSWER_SECRET] }
            }
        })
    );

    // 6. Lens receives `acp.request.settled`.
    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "settled");
    assert_eq!(settled_ev["resolvedBy"], "lens");

    // 7. Durable journals (`hook_records.jsonl`, `decision_audit.jsonl`, `pending_decisions.jsonl`)
    //    are strictly body-free with zero `isSecret` leakage.
    let audits = broker.read_audit_records().expect("read audit records");
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].harness, "codex");
    assert_eq!(audits[0].selected_option_id.as_deref(), Some("accept"));

    for rel in [
        "hook-decisions/hook_records.jsonl",
        "hook-decisions/decision_audit.jsonl",
        "hook-decisions/pending_decisions.jsonl",
    ] {
        let disk = std::fs::read_to_string(dir.path().join(rel))
            .unwrap_or_else(|e| panic!("failed reading {rel}: {e}"));
        assert!(
            !disk.contains(PROMPT_SENTINEL),
            "{rel} leaked prompt body sentinel"
        );
        assert!(
            !disk.contains(ANSWER_SECRET),
            "{rel} leaked isSecret answer sentinel"
        );
    }

    fwd.abort();
    codex_srv.shutdown();
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Test 9: Duplicate or stale Lens reply returns 409 already_settled
// ---------------------------------------------------------------------------

#[tokio::test]
async fn codex_sync_question_duplicate_or_stale_lens_reply_returns_409_already_settled() {
    let dir = temp_state_dir("dup-stale");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server_with_config(
        broker.clone(),
        dir.path(),
        HookDecisionServerConfig {
            expiry_sweep_interval: Duration::from_millis(25),
            ..Default::default()
        },
    )
    .expect("spawn server");

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_codex_dup")).await;

    let mut codex_srv = FakeCodexWsServer::start(dir.path(), "codex-thread-dup").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    let elicitation_port: Arc<dyn ElicitationBrokerPort> = broker.clone();
    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_dup".into()),
        client,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: elicitation_port,
            agent_id: "a_codex_dup".into(),
            runtime_id: "rt_codex_dup".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 101,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-dup",
            "turnId": "turn-dup-1",
            "itemId": "item-dup-1",
            "questions": [
                {
                    "id": "q_dup",
                    "header": "Action",
                    "question": "Continue?",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Continue" }]
                }
            ]
        }
    }));

    let open_ev = read_event(&mut lens_in).await;
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // First reply succeeds (200 OK).
    let first = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_dup",
            "requestId": request_id,
            "body": {
                "runtimeId": "rt_codex_dup",
                "method": "elicitation/create",
                "action": "accept",
                "content": { "question_0": "Yes" }
            }
        }),
    )
    .await;
    assert_eq!(first["status"], 200);

    let codex_resp = codex_srv.recv_response(Duration::from_secs(2)).await;
    assert_eq!(codex_resp["id"], json!(101));
    assert_eq!(
        codex_resp["result"],
        json!({ "answers": { "q_dup": { "answers": ["Yes"] } } })
    );
    let _settled = read_event(&mut lens_in).await;

    // Duplicate second reply MUST return 409 already_settled and write zero duplicate frames.
    let duplicate = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_dup",
            "requestId": request_id,
            "body": {
                "runtimeId": "rt_codex_dup",
                "method": "elicitation/create",
                "action": "decline"
            }
        }),
    )
    .await;
    assert_eq!(duplicate["status"], 409);
    assert_eq!(duplicate["body"]["error"], "already_settled");
    assert_eq!(duplicate["body"]["state"], "settled");
    assert_eq!(duplicate["body"]["resolvedBy"], "lens");

    codex_srv
        .assert_no_extra_response(Duration::from_millis(120))
        .await;

    fwd.abort();
    codex_srv.shutdown();

    // Second part: stale reply after timeout also returns 409 already_settled with zero duplicate frames.
    let (mut lens_in_2, _lens_out_2, _snap_2) =
        subscribe_lens(server.endpoint(), Some("s_codex_stale")).await;
    let mut codex_srv_2 = FakeCodexWsServer::start(dir.path(), "codex-thread-stale").await;
    let client_2 = Arc::new(
        CodexAppServerClient::connect(&codex_srv_2.sock_path, "nexus-test-2")
            .await
            .expect("connect codex client 2"),
    );
    let thread_id_2 = client_2.thread_start().await.expect("thread_start 2");
    let fwd_2 = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_stale".into()),
        client_2,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id_2, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex_stale".into(),
            runtime_id: "rt_codex_stale".into(),
            deadline_ms: Some(150),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    codex_srv_2.push(json!({
        "jsonrpc": "2.0",
        "id": 102,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-stale",
            "turnId": "turn-stale-1",
            "itemId": "item-stale-1",
            "questions": [
                {
                    "id": "q_stale",
                    "header": "Stale",
                    "question": "Too late?",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Yes" }]
                }
            ]
        }
    }));

    let open_2 = read_event(&mut lens_in_2).await;
    let req_id_2 = open_2["requestId"].as_str().unwrap().to_string();

    let settled_2 = read_event(&mut lens_in_2).await;
    assert_eq!(settled_2["requestId"], req_id_2);
    assert_eq!(settled_2["state"], "expired");
    assert_eq!(settled_2["resolvedBy"], "timeout");

    // Remote card expiry MUST NOT fabricate an empty `{ "answers": {} }` reply to Codex (fail-closed invariant).
    codex_srv_2
        .assert_no_extra_response(Duration::from_millis(120))
        .await;

    let stale = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_stale",
            "requestId": req_id_2,
            "body": {
                "runtimeId": "rt_codex_stale",
                "method": "elicitation/create",
                "action": "accept",
                "content": { "question_0": "Yes" }
            }
        }),
    )
    .await;
    assert_eq!(stale["status"], 409);
    assert_eq!(stale["body"]["error"], "already_settled");
    assert_eq!(stale["body"]["state"], "expired");
    assert_eq!(stale["body"]["resolvedBy"], "timeout");

    codex_srv_2
        .assert_no_extra_response(Duration::from_millis(120))
        .await;

    fwd_2.abort();
    codex_srv_2.shutdown();
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Test 10: Short deadline expires remote Lens card WITHOUT fabricating Codex answer
//          (fail-closed invariant: deadline / local-answer race control)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct RecEvents(tokio::sync::Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for RecEvents {
    async fn emit(&self, e: WsEvent) {
        self.0.lock().await.push(e);
    }
}

#[tokio::test]
async fn codex_sync_question_timeout_expires_remote_card_without_fabricating_codex_answer() {
    let dir = temp_state_dir("timeout");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server_with_config(
        broker.clone(),
        dir.path(),
        HookDecisionServerConfig {
            expiry_sweep_interval: Duration::from_millis(25),
            ..Default::default()
        },
    )
    .expect("spawn server");

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_codex_timeout")).await;

    let mut codex_srv = FakeCodexWsServer::start(dir.path(), "codex-thread-timeout").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let sink = Arc::new(RecEvents::default());

    let elicitation_port: Arc<dyn ElicitationBrokerPort> = broker.clone();
    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_timeout".into()),
        client,
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: elicitation_port,
            agent_id: "a_codex_timeout".into(),
            runtime_id: "rt_codex_timeout".into(),
            deadline_ms: Some(150),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 201,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-timeout",
            "turnId": "turn-to-1",
            "itemId": "item-to-1",
            "questions": [
                {
                    "id": "q_timeout",
                    "header": "Approve",
                    "question": "Pick option before deadline",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Fast", "description": "Fast path" }]
                }
            ]
        }
    }));

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "elicitation/create");
    assert_eq!(open_ev["deadlineMs"], 150);
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Do NOT answer remotely: remote Lens card expires cleanly in broker.
    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "expired");
    assert_eq!(settled_ev["resolvedBy"], "timeout");

    // CRITICAL (fail-closed invariant): ZERO fabricated `{ "answers": {} }` JSON-RPC response may be
    // written to Codex on remote deadline expiry — the native Codex request stays open for local TUI!
    codex_srv
        .assert_no_extra_response(Duration::from_millis(200))
        .await;

    // Pending list is empty and late Lens click gets 409 already_settled.
    let list_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "list",
            "sessionId": "s_codex_timeout",
        }),
    )
    .await;
    assert_eq!(list_resp["items"].as_array().unwrap().len(), 0);

    let late_reply = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_timeout",
            "requestId": request_id,
            "body": {
                "runtimeId": "rt_codex_timeout",
                "method": "elicitation/create",
                "action": "accept",
                "content": { "question_0": "Fast" }
            }
        }),
    )
    .await;
    assert_eq!(late_reply["status"], 409);
    assert_eq!(late_reply["body"]["error"], "already_settled");
    assert_eq!(late_reply["body"]["state"], "expired");
    assert_eq!(late_reply["body"]["resolvedBy"], "timeout");

    // Still ZERO fabricated WS responses after the rejected late click.
    codex_srv
        .assert_no_extra_response(Duration::from_millis(120))
        .await;

    // And the native forwarder/connection stays alive (e.g. local TUI subsequently resolves the turn).
    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "method": method::AGENT_MESSAGE_DELTA,
        "params": {
            "threadId": "codex-thread-timeout",
            "turnId": "turn-to-1",
            "itemId": "am-after-local-tui",
            "delta": "continuing after local TUI answer"
        }
    }));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        let events = sink.0.lock().await.clone();
        if events.iter().any(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate { data, .. }
                    if data["text"].as_str() == Some("continuing after local TUI answer")
            )
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "forwarder must stay alive after remote card timeout; got events: {events:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Audit record confirms remote timeout retirement without writing to Codex.
    let audits = broker.read_audit_records().expect("read audit records");
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].cancel_reason, Some(DecisionCancelReason::Timeout));
    assert_eq!(audits[0].state, DecisionLifecycleState::RetiredUnattributed);

    fwd.abort();
    codex_srv.shutdown();
    server.shutdown().await;
}

// ---------------------------------------------------------------------------
// Native settlement through the actual attach socket, screen tracker, relay, and broker.
// ---------------------------------------------------------------------------

struct EvidenceTerminal {
    output: broadcast::Sender<Vec<u8>>,
    writer: Arc<EvidenceWriter>,
}

struct EvidenceWriter(mpsc::UnboundedSender<Vec<u8>>);

impl TerminalWriter for EvidenceWriter {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        self.0.send(bytes.to_vec()).map_err(|err| err.to_string())
    }
}

impl TerminalBackend for EvidenceTerminal {
    fn attach(&self) -> TerminalAttachment {
        TerminalAttachment {
            reader: self.output.subscribe(),
            writer: self.writer.clone(),
        }
    }

    fn resize(&self, _cols: u16, _rows: u16) -> Result<(), String> {
        Ok(())
    }
}

struct EvidenceAttach {
    screen: Arc<ScreenModelBackend>,
    stream: UnixStream,
    writes: mpsc::UnboundedReceiver<Vec<u8>>,
}

impl EvidenceAttach {
    async fn bind(registry: &TerminalSocketRegistry, runtime: &SessionId) -> Self {
        let (writer, writes) = mpsc::unbounded_channel();
        let screen = ScreenModelBackend::wrap(Arc::new(EvidenceTerminal {
            output: broadcast::channel(8).0,
            writer: Arc::new(EvidenceWriter(writer)),
        }));
        let endpoint = registry.bind(runtime.clone(), screen.clone()).unwrap();
        let mut stream = UnixStream::connect(&endpoint.path).await.unwrap();
        write_terminal_frame(&mut stream, TerminalFrame::Auth(endpoint.token))
            .await
            .unwrap();
        assert_eq!(
            read_terminal_frame(&mut stream).await.unwrap(),
            TerminalFrame::Hello {
                session_id: runtime.0.clone()
            }
        );
        Self {
            screen,
            stream,
            writes,
        }
    }

    async fn send(&mut self, bytes: &[u8]) {
        let before = self.screen.human_input_snapshot().seq;
        write_terminal_frame(&mut self.stream, TerminalFrame::Input(bytes.to_vec()))
            .await
            .unwrap();
        let forwarded = tokio::time::timeout(Duration::from_secs(2), self.writes.recv())
            .await
            .expect("terminal input was forwarded")
            .unwrap();
        assert_eq!(forwarded.as_slice(), bytes);
        assert_eq!(self.screen.human_input_snapshot().seq, before + 1);
    }
}

enum TerminalChange {
    Unchanged,
    MissingAtAsk,
    UnboundAfterAsk,
    Rebind,
    LoseHistory,
    InputBeforeAsk,
    InputAfterAsk(&'static [u8]),
}

async fn check_native_resolution(
    dir: &std::path::Path,
    change: TerminalChange,
    elapsed_ms: u64,
    answers: Option<Value>,
    expected_keys: Option<bool>,
    gave_up: bool,
) {
    const ANSWER_SENTINEL: &str = "NATIVE_ANSWER_BODY_MUST_STAY_PRIVATE";
    let broker = HookDecisionBroker::open(dir).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir).expect("spawn server");
    let session = SessionId("s_codex_native".into());
    let runtime = SessionId(format!("rt_codex_native_{}", uuid::Uuid::new_v4().simple()));
    let registry = TerminalSocketRegistry::default();
    let history_lost = Arc::new(AtomicBool::new(false));
    let mut attach = if matches!(change, TerminalChange::MissingAtAsk) {
        None
    } else {
        Some(EvidenceAttach::bind(&registry, &runtime).await)
    };
    if matches!(
        change,
        TerminalChange::InputBeforeAsk | TerminalChange::LoseHistory
    ) {
        attach.as_mut().unwrap().send(b"q").await;
    }

    let (mut lens_in, _lens_out, _snap) = subscribe_lens(server.endpoint(), Some(&session.0)).await;
    let mut codex_srv = FakeCodexWsServer::start(dir, "codex-thread-native").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let probe: OperatorInputProbe = {
        let registry = registry.clone();
        let runtime = runtime.clone();
        let history_lost = history_lost.clone();
        Arc::new(move |runtime_id: &str| {
            assert_eq!(runtime_id, runtime.0.as_str());
            match registry.key_input_snapshot(&runtime) {
                Some((incarnation, last_key_input_at)) => OperatorInputObservation::Observed {
                    incarnation,
                    last_key_input_at: if history_lost.load(Ordering::Relaxed) {
                        None
                    } else {
                        last_key_input_at
                    },
                },
                None => OperatorInputObservation::Unavailable,
            }
        })
    };
    let forwarder = spawn_codex_forwarder_with_questions(
        session.clone(),
        client,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex_native".into(),
            runtime_id: runtime.0.clone(),
            deadline_ms: None,
            revocation: CancellationToken::new(),
            operator_input: Some(probe),
        }),
    );
    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 301,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-native",
            "turnId": "turn-native-1",
            "itemId": "item-native-1",
            "questions": [{
                "id": "q_native", "header": "Native", "question": "Who answers?",
                "isOther": false, "isSecret": true,
                "options": [{ "label": "Yes", "description": "Yes" }]
            }]
        }
    }));
    let open = read_event(&mut lens_in).await;
    assert_eq!(open["t"], "acp.request");
    assert!(open.get("deadlineAtMs").is_none());
    assert!(open.get("deadlineMs").is_none());
    let request_id = open["requestId"].as_str().unwrap();

    match change {
        TerminalChange::MissingAtAsk | TerminalChange::Rebind => {
            let before = registry.key_input_snapshot(&runtime);
            let _replacement = EvidenceAttach::bind(&registry, &runtime).await;
            assert_ne!(registry.key_input_snapshot(&runtime), before);
        }
        TerminalChange::UnboundAfterAsk => registry.unbind(&runtime),
        TerminalChange::LoseHistory => history_lost.store(true, Ordering::Relaxed),
        TerminalChange::InputAfterAsk(bytes) => attach.as_mut().unwrap().send(bytes).await,
        TerminalChange::Unchanged | TerminalChange::InputBeforeAsk => {}
    }

    // Advance only the monotonic clock used by the relay. Resume it before doing socket I/O.
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(elapsed_ms)).await;
    tokio::time::resume();
    assert_eq!(broker.open_pending_for_session(&session.0).len(), 1);

    let empty_answers = answers
        .as_ref()
        .and_then(Value::as_object)
        .map(|map| map.is_empty());
    let mut params = json!({ "threadId": "codex-thread-native", "requestId": 301 });
    if let Some(answers) = answers {
        params["answers"] = answers;
    }
    let notification = json!({
        "jsonrpc": "2.0",
        "method": method::SERVER_REQUEST_RESOLVED,
        "params": params
    });
    // A foreign notification with the same RPC id cannot resolve the owned offer.
    let mut foreign = notification.clone();
    foreign["params"]["threadId"] = json!("codex-thread-foreign");
    codex_srv.push(foreign);
    codex_srv.push(notification.clone());

    let settled = read_event(&mut lens_in).await;
    assert_eq!(settled["t"], "acp.request.settled");
    assert_eq!(settled["requestId"], request_id);
    let (state, resolved_by) = if gave_up {
        ("expired", "timeout")
    } else {
        ("dismissed", "native")
    };
    assert_eq!(settled["state"], state, "{settled}");
    assert_eq!(settled["resolvedBy"], resolved_by, "{settled}");
    let recorded_elapsed = settled["nativeEvidence"]["elapsedMs"].as_u64().unwrap();
    assert!(recorded_elapsed >= elapsed_ms, "{settled}");
    let mut expected_evidence = json!({
        "trackerContinuous": expected_keys.is_some(),
        "elapsedMs": recorded_elapsed,
    });
    // Unknown values are omitted on the wire (the contract omits every None).
    if let Some(keys) = expected_keys {
        expected_evidence["keyInputAfterAsk"] = json!(keys);
    }
    if let Some(empty) = empty_answers {
        expected_evidence["emptyAnswers"] = json!(empty);
    }
    assert_eq!(settled["nativeEvidence"], expected_evidence);

    let reply = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token, "op": "respond", "sessionId": session.0,
            "requestId": request_id,
            "body": { "method": "elicitation/create", "runtimeId": runtime.0, "action": "decline" },
        }),
    )
    .await;
    assert_eq!(reply["status"], 409, "{reply}");
    assert_eq!(reply["body"]["resolvedBy"], resolved_by);
    assert_eq!(reply["body"]["nativeEvidence"], settled["nativeEvidence"]);

    let audit = std::fs::read_to_string(dir.join("hook-decisions/decision_audit.jsonl")).unwrap();
    assert!(!audit.contains(ANSWER_SENTINEL));
    let record: Value = serde_json::from_str(audit.trim()).unwrap();
    assert_eq!(record["answeredBy"], resolved_by);
    assert_eq!(record["nativeEvidence"], settled["nativeEvidence"]);
    codex_srv.push(notification);
    codex_srv
        .assert_no_extra_response(Duration::from_millis(25))
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(25), read_event(&mut lens_in))
            .await
            .is_err()
    );

    forwarder.abort();
    registry.unbind(&runtime);
    codex_srv.shutdown();
    server.shutdown().await;
}

struct RestoreManifestDir(Option<std::ffi::OsString>);

impl Drop for RestoreManifestDir {
    fn drop(&mut self) {
        match &self.0 {
            Some(path) => std::env::set_var("NEXUS_TERMINAL_MANIFEST_DIR", path),
            None => std::env::remove_var("NEXUS_TERMINAL_MANIFEST_DIR"),
        }
    }
}

#[test]
fn native_question_settlement_stays_neutral_and_keeps_key_only_diagnostics() {
    let _env = manifest_env_lock().lock().unwrap();
    let manifests = temp_state_dir("terminal-manifests");
    let _restore = RestoreManifestDir(std::env::var_os("NEXUS_TERMINAL_MANIFEST_DIR"));
    std::env::set_var("NEXUS_TERMINAL_MANIFEST_DIR", manifests.path());

    use TerminalChange::*;
    // Inside what used to be read as Codex's auto-resolve window (60 s twice).
    let threshold = 120_000;
    let empty = || Some(json!({}));
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for (name, change, elapsed, answers, keys, gave_up) in [
        (
            "untouched",
            Unchanged,
            threshold,
            empty(),
            Some(false),
            false,
        ),
        (
            "focus",
            InputAfterAsk(b"\x1b[I\x1b[O"),
            threshold,
            empty(),
            Some(false),
            false,
        ),
        (
            "mouse",
            InputAfterAsk(b"\x1b[M !!\x1b[<0;1;2m"),
            threshold,
            empty(),
            Some(false),
            false,
        ),
        (
            "cpr",
            InputAfterAsk(b"\x1b[2;3R"),
            threshold,
            empty(),
            Some(false),
            false,
        ),
        (
            "da",
            InputAfterAsk(b"\x1b[?1;2c\x1b[>0;276;0c"),
            threshold,
            empty(),
            Some(false),
            false,
        ),
        (
            "osc",
            InputAfterAsk(b"\x1b]10;red\x07\x1b]11;blue\x1b\\"),
            threshold,
            empty(),
            Some(false),
            false,
        ),
        (
            "key",
            InputAfterAsk(b"q"),
            threshold,
            empty(),
            Some(true),
            false,
        ),
        (
            "control",
            InputAfterAsk(b"\x01"),
            threshold,
            empty(),
            Some(true),
            false,
        ),
        (
            "paste",
            InputAfterAsk(b"\x1b[200~q\x1b[201~"),
            threshold,
            empty(),
            Some(true),
            false,
        ),
        (
            "before",
            InputBeforeAsk,
            threshold,
            empty(),
            Some(false),
            false,
        ),
        ("missing", MissingAtAsk, threshold, empty(), None, false),
        ("unbind", UnboundAfterAsk, threshold, empty(), None, false),
        ("rebind", Rebind, threshold, empty(), None, false),
        ("lost", LoseHistory, threshold, empty(), None, false),
        ("early", Unchanged, 0, empty(), Some(false), false),
        // The standard notification carries only ids: still no cause, so still neutral.
        ("omitted", Unchanged, threshold, None, Some(false), false),
        ("late", Unchanged, 135_000, None, Some(false), false),
        (
            "nonempty",
            Unchanged,
            threshold,
            Some(json!({
                "q_native": { "answers": ["NATIVE_ANSWER_BODY_MUST_STAY_PRIVATE"] }
            })),
            Some(false),
            false,
        ),
    ] {
        let dir = temp_state_dir(name);
        executor.block_on(check_native_resolution(
            dir.path(),
            change,
            elapsed,
            answers,
            keys,
            gave_up,
        ));
    }
}

#[tokio::test]
async fn native_resolution_vetoes_offer_open_and_lens_handoff() {
    const SESSION: &str = "s_codex_veto";
    let dir = temp_state_dir("veto");
    let broker = HookDecisionBroker::open(dir.path()).unwrap();
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).unwrap();
    let (mut lens, _lens_out, _snapshot) = subscribe_lens(server.endpoint(), Some(SESSION)).await;
    let request = |request_id: &str| {
        let params = json!({"questions":[{"id":"q", "header":"Q", "question":"Continue?"}]});
        let (hook_record, permission_record, acp_params) = codex_request_user_input_to_acp_records(
            &params,
            SESSION,
            SESSION,
            request_id,
            1,
            Some(5_000),
        )
        .unwrap();
        ElicitationRequestRecord {
            hook_record,
            permission_record,
            acp_params,
            agent_id: "a_codex_veto".into(),
        }
    };
    let evidence = NativeResolutionEvidence {
        tracker_continuous: false,
        key_input_after_ask: None,
        empty_answers: Some(true),
        elapsed_ms: 120_000,
    };
    let resolution = NativeElicitationResolution {
        gave_up: false,
        evidence,
    };
    let expected_cancelled = ElicitationDecisionOutcome::Cancelled {
        reason: DecisionCancelReason::Dismissed,
        answered_by: "native".into(),
    };
    let pre_open: NativeElicitationSignal = Arc::new(std::sync::Mutex::new(Some(resolution)));
    let outcome = broker
        .request_elicitation_unless_resolved(request("before-open"), pre_open)
        .await
        .unwrap();
    assert_eq!(outcome, expected_cancelled);
    assert!(broker.open_pending_for_session(SESSION).is_empty());

    let in_flight: NativeElicitationSignal = Arc::default();
    let waiter = tokio::spawn({
        let broker = broker.clone();
        let in_flight = in_flight.clone();
        let request = request("before-write");
        async move {
            broker
                .request_elicitation_unless_resolved(request, in_flight)
                .await
                .unwrap()
        }
    });
    let open = read_event(&mut lens).await;
    assert_eq!(open["requestId"], "before-write");
    broker.set_checkpoint_hook(Some(Arc::new(move |checkpoint, request_id| {
        if checkpoint == BrokerCheckpoint::AfterWriteIntendedBeforeExternalWrite
            && request_id == "before-write"
        {
            *in_flight.lock().unwrap() = Some(resolution);
        }
    })));
    let result = broker
        .respond_from_lens(
            SESSION,
            "before-write",
            DecisionReplyPayload::Elicitation {
                runtime_id: SESSION.into(),
                action: "decline".into(),
                content: None,
            },
        )
        .await;
    let DecisionReplyResult::AlreadySettled(refusal) = result else {
        panic!("expected native settlement to veto the reply: {result:?}");
    };
    assert_eq!(refusal.resolved_by, "native");
    assert_eq!(refusal.native_evidence, Some(evidence));
    assert_eq!(
        read_event(&mut lens).await["nativeEvidence"],
        json!(evidence)
    );
    assert_eq!(waiter.await.unwrap(), expected_cancelled);
    server.shutdown().await;
}

#[tokio::test]
async fn codex_untimed_question_port_omits_wire_deadline_pair_survives_sweep_and_accepts_late_answer(
) {
    let dir = temp_state_dir("untimed");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server_with_config(
        broker.clone(),
        dir.path(),
        HookDecisionServerConfig {
            expiry_sweep_interval: Duration::from_millis(25),
            ..Default::default()
        },
    )
    .expect("spawn server");

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_codex_untimed_e2e")).await;

    let mut codex_srv = FakeCodexWsServer::start(dir.path(), "codex-thread-untimed").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    let session = SessionId("s_codex_untimed_e2e".into());
    let port = QuestionPort {
        broker: broker.clone(),
        agent_id: "a_codex_untimed".into(),
        operator_input: None,
    };
    let cfg = port.config_for(&session);
    assert_eq!(cfg.deadline_ms, None);

    let fwd = spawn_codex_forwarder_with_questions(
        session,
        client,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(cfg),
    );

    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 301,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-untimed",
            "turnId": "turn-u-1",
            "itemId": "item-u-1",
            "questions": [
                {
                    "id": "q_env",
                    "header": "Target",
                    "question": "Pick target",
                    "isOther": true,
                    "isSecret": false,
                    "options": [{ "label": "staging", "description": "Staging" }]
                }
            ]
        }
    }));

    // 1. Live `acp.request` omits BOTH `deadlineMs` and `deadlineAtMs` together.
    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["method"], "elicitation/create");
    assert!(
        open_ev.get("deadlineAtMs").is_none(),
        "untimed Codex question acp.request must omit deadlineAtMs: {open_ev}"
    );
    assert!(
        open_ev.get("deadlineMs").is_none(),
        "untimed Codex question acp.request must omit deadlineMs: {open_ev}"
    );
    assert_eq!(
        open_ev["params"]["requestedSchema"]["properties"]["question_0_other"]["description"],
        "Type your own answer..."
    );
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // 2. Fresh `acp.requests.snapshot` ALSO omits BOTH `deadlineMs` and `deadlineAtMs` together.
    let (_snap_in, _snap_out, snap2) =
        subscribe_lens(server.endpoint(), Some("s_codex_untimed_e2e")).await;
    let snap_item = &snap2["items"][0];
    assert_eq!(snap_item["requestId"], request_id);
    assert!(
        snap_item.get("deadlineAtMs").is_none(),
        "untimed snapshot item must omit deadlineAtMs: {snap_item}"
    );
    assert!(
        snap_item.get("deadlineMs").is_none(),
        "untimed snapshot item must omit deadlineMs: {snap_item}"
    );

    // 3. Survives periodic sweeps cleanly without timing out.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(broker.sweep_expired(), 0);
    assert_eq!(
        broker.open_pending_for_session("s_codex_untimed_e2e").len(),
        1
    );

    // 4. Late Lens answer still succeeds cleanly.
    let reply_resp = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_untimed_e2e",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_codex_untimed_e2e",
                "method": "elicitation/create",
                "action": "accept",
                "content": { "question_0": "staging", "question_0_other": "canary" }
            }
        }),
    )
    .await;
    assert_eq!(reply_resp["status"], 200);
    assert_eq!(reply_resp["body"]["state"], "settled");
    assert_eq!(reply_resp["body"]["resolvedBy"], "lens");

    let codex_resp = codex_srv.recv_response(Duration::from_secs(2)).await;
    assert_eq!(codex_resp["id"], json!(301));
    assert_eq!(
        codex_resp["result"],
        json!({ "answers": { "q_env": { "answers": ["canary"] } } })
    );

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "settled");

    fwd.abort();
    codex_srv.shutdown();
    server.shutdown().await;
}

#[tokio::test]
async fn codex_untimed_question_vendor_server_request_resolved_retires_offer_with_zero_codex_write()
{
    let dir = temp_state_dir("vendor-resolved");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server(broker.clone(), dir.path()).expect("spawn server");

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_codex_vendor_resolved")).await;

    let mut codex_srv = FakeCodexWsServer::start(dir.path(), "codex-thread-resolved").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    let session = SessionId("s_codex_vendor_resolved".into());
    let port = QuestionPort {
        broker: broker.clone(),
        agent_id: "a_codex_resolved".into(),
        operator_input: None,
    };
    let fwd = spawn_codex_forwarder_with_questions(
        session.clone(),
        client,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(port.config_for(&session)),
    );

    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 302,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-resolved",
            "turnId": "turn-vr-1",
            "itemId": "item-vr-1",
            "questions": [
                {
                    "id": "q_vr",
                    "header": "Local TUI",
                    "question": "Resolve in Codex TUI?",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Yes" }]
                }
            ]
        }
    }));

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert!(open_ev.get("deadlineAtMs").is_none());
    assert!(open_ev.get("deadlineMs").is_none());
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    // Simulate Codex 0.172.0 native settlement (`serverRequest/resolved` at ~120s).
    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "method": method::SERVER_REQUEST_RESOLVED,
        "params": {
            "threadId": "codex-thread-resolved",
            "requestId": 302
        }
    }));

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "dismissed");
    assert_eq!(settled_ev["resolvedBy"], "native");

    // ZERO Nexus JSON-RPC response may be written back to Codex!
    codex_srv
        .assert_no_extra_response(Duration::from_millis(150))
        .await;

    // Late Lens click is rejected cleanly as already_settled (dismissed / tui).
    let late = send_socket_op(
        server.endpoint(),
        json!({
            "token": server.endpoint().token,
            "op": "respond",
            "sessionId": "s_codex_vendor_resolved",
            "requestId": request_id,
            "body": {
                "runtimeId": "s_codex_vendor_resolved",
                "method": "elicitation/create",
                "action": "accept",
                "content": { "question_0": "Yes" }
            }
        }),
    )
    .await;
    assert_eq!(late["status"], 409);
    assert_eq!(late["body"]["error"], "already_settled");
    assert_eq!(late["body"]["state"], "dismissed");
    assert_eq!(late["body"]["resolvedBy"], "native");

    codex_srv
        .assert_no_extra_response(Duration::from_millis(100))
        .await;

    fwd.abort();
    codex_srv.shutdown();
    server.shutdown().await;
}

#[tokio::test]
async fn codex_explicit_finite_deadline_emits_both_deadline_fields_and_expires() {
    let dir = temp_state_dir("finite-pair");
    let broker = HookDecisionBroker::open(dir.path()).expect("open broker");
    let server = spawn_hook_decision_server_with_config(
        broker.clone(),
        dir.path(),
        HookDecisionServerConfig {
            expiry_sweep_interval: Duration::from_millis(25),
            ..Default::default()
        },
    )
    .expect("spawn server");

    let (mut lens_in, _lens_out, _snap) =
        subscribe_lens(server.endpoint(), Some("s_codex_finite_pair")).await;

    let mut codex_srv = FakeCodexWsServer::start(dir.path(), "codex-thread-finite").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&codex_srv.sock_path, "nexus-test")
            .await
            .expect("connect codex client"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    let session = SessionId("s_codex_finite_pair".into());
    let cfg = CodexQuestionConfig::new(broker.clone(), "a_codex_finite", &session.0)
        .with_deadline_ms(250);
    assert_eq!(cfg.deadline_ms, Some(250));

    let fwd = spawn_codex_forwarder_with_questions(
        session,
        client,
        Arc::new(NullSink),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(cfg),
    );

    codex_srv.push(json!({
        "jsonrpc": "2.0",
        "id": 303,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "codex-thread-finite",
            "turnId": "turn-fp-1",
            "itemId": "item-fp-1",
            "questions": [
                {
                    "id": "q_fp",
                    "header": "Finite",
                    "question": "Pick within budget?",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Yes" }]
                }
            ]
        }
    }));

    let open_ev = read_event(&mut lens_in).await;
    assert_eq!(open_ev["t"], "acp.request");
    assert_eq!(open_ev["deadlineMs"], 250);
    assert!(
        open_ev["deadlineAtMs"].as_u64().is_some(),
        "finite acp.request must include deadlineAtMs alongside deadlineMs: {open_ev}"
    );
    let request_id = open_ev["requestId"].as_str().unwrap().to_string();

    let (_snap_in, _snap_out, snap2) =
        subscribe_lens(server.endpoint(), Some("s_codex_finite_pair")).await;
    if let Some(snap_item) = snap2["items"].as_array().and_then(|items| items.first()) {
        assert_eq!(snap_item["requestId"], request_id);
        assert_eq!(snap_item["deadlineMs"], 250);
        assert!(
            snap_item["deadlineAtMs"].as_u64().is_some(),
            "finite snapshot item must include deadlineAtMs alongside deadlineMs: {snap_item}"
        );
    }

    let settled_ev = read_event(&mut lens_in).await;
    assert_eq!(settled_ev["t"], "acp.request.settled");
    assert_eq!(settled_ev["requestId"], request_id);
    assert_eq!(settled_ev["state"], "expired");
    assert_eq!(settled_ev["resolvedBy"], "timeout");

    codex_srv
        .assert_no_extra_response(Duration::from_millis(120))
        .await;

    fwd.abort();
    codex_srv.shutdown();
    server.shutdown().await;
}
