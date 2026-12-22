#![cfg(unix)]

//! RED integration & contract tests for T-465 Codex Questions (`item/tool/requestUserInput`
//! + observation-only async `agentMessage` questions).
//!
//! Covers:
//! 1. Strict ACP v1 `elicitation/create` (`mode: "form"`) schema parity with Claude
//!    `AskUserQuestion`, including `EnumOption { const, title, _meta: { description } }`,
//!    `default: options[0].label`, `question_<n>_other`, `_meta.isSecret`, and strictly
//!    body-free `HarnessHookRecord`.
//! 2. Exact `ToolRequestUserInputResponse` (`{ "answers": { <id>: { "answers": [...] } } }`)
//!    mapping including `_other` override precedence, explicit `decline`/`cancel` returning
//!    `{ "answers": {} }`, and remote Lens deadline timeout writing ZERO fabricated responses
//!    (fail-closed invariant: leave native Codex request open for local TUI).
//! 3. Non-blocking reader liveness: holding a sync question open must never block concurrent
//!    parent `AgentUpdate` or foreign `ChildAgentUpdate` notifications (`< 200ms`).
//! 4. Positive thread attribution (fail-closed invariant): foreign child `threadId` AND
//!    missing/empty/malformed `threadId` never reach the parent broker and fail closed with
//!    `{ "answers": {} }`.
//! 5. Revoked runtime gating (fail-closed invariant): pre-revoked runtime opens 0 requests and
//!    writes 0 WS responses; mid-wait revoked runtime writes 0 `client.respond` frames.
//! 6. Secret redaction (`isSecret`): secret sentinel reaches Codex WS response ONLY; zero
//!    occurrences in `HarnessHookRecord`, `PermissionRequestRecord`, broker metadata, or
//!    captured tracing diagnostics.
//! 7. Async `agentMessage` questions observation-only (fail-closed invariant): streamed delta +
//!    completed `agentMessage` with `delivery: "async"` + `questions[]` followed by unrelated
//!    `userMessage`/echo preserves assistant text once without duplication, opens 0
//!    uncorrelated interactive elicitations, never falsely settles as `resolvedBy: "tui"`,
//!    and emits 0 blind plain-text `turn/steer`/`turn/start` frames.
//!
//! Run: `cargo test -p nexus-harness-codex --test app_server_questions`

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::AgentUpdateKind;
use nexus_harness_codex::app_server::protocol::method;
use nexus_harness_codex::app_server::questions::{
    codex_request_user_input_response, codex_request_user_input_to_acp_records,
};
use nexus_harness_codex::app_server::{
    spawn_codex_forwarder_with_questions, CodexQuestionConfig, CodexThreadScope, QuestionPort,
};
use nexus_harness_codex::{AutoApprove, CodexAppServerClient, CodexTurnTracker};
use nexus_harness_core::{
    AcpMapping, DecisionCancelReason, ElicitationBrokerPort, ElicitationDecisionOutcome,
    ElicitationRequestRecord, HarnessMode, HookKind, HookPortError, HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Value};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot, Mutex};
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

fn tmp_sock(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "nexus-codex-questions-{}-{}-{}.sock",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
        tag,
    ))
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

#[derive(Default)]
struct RecSink(Mutex<Vec<WsEvent>>);

#[async_trait]
impl EventSink for RecSink {
    async fn emit(&self, e: WsEvent) {
        self.0.lock().await.push(e);
    }
}

/// Interactive in-process fake Codex app-server over WebSocket-over-Unix-socket.
///
/// Handles `initialize` and `thread/start` (returning `thread.id = main_thread_id`),
/// allows tests to push arbitrary server→client notifications or requests via `push_tx`,
/// and records:
/// - every client→server JSON-RPC response (no `method`, has `id`) on `responses_rx`
/// - every post-handshake client→server JSON-RPC request (`method` != `initialize`/`initialized`/`thread/start`)
///   in `client_requests`
struct FakeCodexServer {
    sock_path: PathBuf,
    push_tx: mpsc::UnboundedSender<Value>,
    responses_rx: mpsc::UnboundedReceiver<Value>,
    client_requests: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}

impl FakeCodexServer {
    async fn start(tag: &str, main_thread_id: &str) -> Self {
        let sock_path = tmp_sock(tag);
        let sock_clone = sock_path.clone();
        let main_thread = main_thread_id.to_string();
        let (push_tx, mut push_rx) = mpsc::unbounded_channel::<Value>();
        let (responses_tx, responses_rx) = mpsc::unbounded_channel::<Value>();
        let client_requests = Arc::new(Mutex::new(Vec::new()));
        let recorded_reqs = client_requests.clone();

        let task = tokio::spawn(async move {
            let _ = std::fs::remove_file(&sock_clone);
            let listener = UnixListener::bind(&sock_clone).expect("bind fake codex socket");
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
                            if !matches!(method, "initialize" | "initialized" | "thread/start") {
                                recorded_reqs.lock().await.push(frame.clone());
                            }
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
            client_requests,
            task,
        }
    }

    fn push(&self, frame: Value) {
        self.push_tx
            .send(frame)
            .expect("fake server push channel open");
    }

    async fn recv_response(&mut self, timeout: Duration) -> Value {
        tokio::time::timeout(timeout, self.responses_rx.recv())
            .await
            .expect("timed out waiting for client response frame")
            .expect("responses channel closed")
    }

    async fn assert_no_response(&mut self, wait: Duration) {
        match tokio::time::timeout(wait, self.responses_rx.recv()).await {
            Err(_) => {}
            Ok(Some(frame)) => panic!("expected zero client.respond frames, got: {frame}"),
            Ok(None) => {}
        }
    }

    async fn recorded_client_requests(&self) -> Vec<Value> {
        self.client_requests.lock().await.clone()
    }

    fn shutdown(self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.sock_path);
    }
}

/// Scripted fake `ElicitationBrokerPort` for unit/integration tests in `nexus-harness-codex`.
struct ScriptedBroker {
    opened_count: AtomicUsize,
    records: StdMutex<Vec<ElicitationRequestRecord>>,
    outcomes: StdMutex<VecDeque<Result<ElicitationDecisionOutcome, HookPortError>>>,
}

impl ScriptedBroker {
    fn new(outcomes: Vec<Result<ElicitationDecisionOutcome, HookPortError>>) -> Arc<Self> {
        Arc::new(Self {
            opened_count: AtomicUsize::new(0),
            records: StdMutex::new(Vec::new()),
            outcomes: StdMutex::new(outcomes.into()),
        })
    }

    fn opened_count(&self) -> usize {
        self.opened_count.load(Ordering::SeqCst)
    }

    fn captured_records(&self) -> Vec<ElicitationRequestRecord> {
        self.records.lock().unwrap().clone()
    }
}

#[async_trait]
impl ElicitationBrokerPort for ScriptedBroker {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.opened_count.fetch_add(1, Ordering::SeqCst);
        self.records.lock().unwrap().push(request);
        self.outcomes
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| {
                Ok(ElicitationDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Refused,
                    answered_by: "test".to_string(),
                })
            })
    }
}

/// Gated fake `ElicitationBrokerPort` that signals when a question enters the broker
/// and blocks until the test releases it via a oneshot channel.
struct GatedBroker {
    opened_count: AtomicUsize,
    dismissed: StdMutex<Vec<String>>,
    opened_tx: StdMutex<Option<oneshot::Sender<ElicitationRequestRecord>>>,
    release_rx: Mutex<Option<oneshot::Receiver<Result<ElicitationDecisionOutcome, HookPortError>>>>,
}

impl GatedBroker {
    fn new() -> (
        Arc<Self>,
        oneshot::Receiver<ElicitationRequestRecord>,
        oneshot::Sender<Result<ElicitationDecisionOutcome, HookPortError>>,
    ) {
        let (opened_tx, opened_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let broker = Arc::new(Self {
            opened_count: AtomicUsize::new(0),
            dismissed: StdMutex::new(Vec::new()),
            opened_tx: StdMutex::new(Some(opened_tx)),
            release_rx: Mutex::new(Some(release_rx)),
        });
        (broker, opened_rx, release_tx)
    }

    fn opened_count(&self) -> usize {
        self.opened_count.load(Ordering::SeqCst)
    }

    fn dismissed_ids(&self) -> Vec<String> {
        self.dismissed.lock().unwrap().clone()
    }
}

#[async_trait]
impl ElicitationBrokerPort for GatedBroker {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.opened_count.fetch_add(1, Ordering::SeqCst);
        if let Some(tx) = self.opened_tx.lock().unwrap().take() {
            let _ = tx.send(request);
        }
        let rx = self
            .release_rx
            .lock()
            .await
            .take()
            .expect("GatedBroker release_rx already consumed");
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(HookPortError::DecisionUnavailable(
                "gated broker closed".to_string(),
            )),
        }
    }

    fn settle_native_elicitation(&self, request_id: &str) -> bool {
        self.dismissed.lock().unwrap().push(request_id.to_string());
        true
    }
}

/// Minimal zero-dependency `tracing::Subscriber` that captures every tracing event's
/// fields and formatted values so secret-redaction tests can assert zero diagnostic leaks.
struct LogCaptureVisitor(String);

impl tracing::field::Visit for LogCaptureVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={:?} ", field.name(), value);
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={} ", field.name(), value);
    }
}

struct GlobalCaptureSubscriber {
    lines: &'static StdMutex<Vec<String>>,
}

impl tracing::Subscriber for GlobalCaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = LogCaptureVisitor(format!("[{}] ", event.metadata().target()));
        event.record(&mut visitor);
        self.lines.lock().unwrap().push(visitor.0);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn captured_tracing_lines() -> &'static StdMutex<Vec<String>> {
    // The subscriber is installed once, owned by `tracing`; it records into this shared buffer.
    static LINES: OnceLock<&'static StdMutex<Vec<String>>> = OnceLock::new();
    LINES.get_or_init(|| {
        let lines: &'static StdMutex<Vec<String>> = Box::leak(Box::new(StdMutex::new(Vec::new())));
        let _ = tracing::subscriber::set_global_default(GlobalCaptureSubscriber { lines });
        lines
    })
}

// ---------------------------------------------------------------------------
// Test 1: Strict ACP v1 form schema & body-free HarnessHookRecord
// ---------------------------------------------------------------------------

#[test]
fn codex_tool_request_user_input_produces_strict_acp_form_schema() {
    let params = json!({
        "threadId": "fake-thread",
        "turnId": "turn-42",
        "itemId": "item-ask-1",
        "questions": [
            {
                "id": "deploy_env",
                "header": "Target Environment",
                "question": "Which environment should receive the build? PROMPT_BODY_SENTINEL_0",
                "isOther": true,
                "isSecret": false,
                "options": [
                    { "label": "staging", "description": "Staging cluster DESC_SENTINEL_A" },
                    { "label": "production", "description": "Production cluster DESC_SENTINEL_B" }
                ]
            },
            {
                "id": "deploy_token",
                "header": "Deploy Token",
                "question": "Paste short-lived deploy token PROMPT_BODY_SENTINEL_1",
                "isOther": false,
                "isSecret": true,
                "options": null
            }
        ]
    });

    let (hook_record, perm_record, acp_params) = codex_request_user_input_to_acp_records(
        &params,
        "s_codex_schema",
        "rt_codex_schema",
        "req_codex_schema_1",
        1_700_000_000_000,
        Some(30_000),
    )
    .expect("valid item/tool/requestUserInput must translate cleanly");

    // 1. Strict validation against the pinned ACP v1 JSON Schema (`schema-v1.25.0`).
    let acp_rpc = json!({
        "jsonrpc": "2.0",
        "id": "req_codex_schema_1",
        "method": "elicitation/create",
        "params": acp_params,
    });
    AcpMessage::parse(1, &serde_json::to_string(&acp_rpc).unwrap()).expect(
        "Codex requestUserInput must produce strictly valid standard ACP v1 elicitation/create",
    );

    // 2. Verify exact form schema matching Claude AskUserQuestion conventions.
    assert_eq!(acp_params["sessionId"], "s_codex_schema");
    assert_eq!(acp_params["toolCallId"], "item-ask-1");
    assert_eq!(acp_params["mode"], "form");
    assert_eq!(acp_params["requestedSchema"]["type"], "object");

    let props = acp_params["requestedSchema"]["properties"]
        .as_object()
        .expect("requestedSchema.properties object");

    // question_0: titled single-select enum with strict EnumOption + default = options[0].label
    let q0 = props.get("question_0").expect("question_0 present");
    assert_eq!(q0["type"], "string");
    assert_eq!(q0["title"], "Target Environment");
    assert_eq!(
        q0["description"],
        "Which environment should receive the build? PROMPT_BODY_SENTINEL_0"
    );
    assert_eq!(
        q0["default"], "staging",
        "single-select Codex question must default to options[0].label"
    );
    let one_of = q0["oneOf"].as_array().expect("question_0.oneOf array");
    assert_eq!(one_of.len(), 2);
    assert_eq!(
        one_of[0],
        json!({
            "const": "staging",
            "title": "staging",
            "_meta": { "description": "Staging cluster DESC_SENTINEL_A" }
        }),
        "EnumOption must match Claude schema shape strictly ({{ const, title, _meta: {{ description }} }})"
    );
    assert_eq!(
        one_of[1],
        json!({
            "const": "production",
            "title": "production",
            "_meta": { "description": "Production cluster DESC_SENTINEL_B" }
        })
    );
    assert!(
        one_of[0].get("description").is_none(),
        "EnumOption description must live under _meta.description (matching Claude AskUserQuestion)"
    );

    // question_0_other: free-text companion emitted when isOther == true
    let q0_other = props
        .get("question_0_other")
        .expect("question_0_other companion must be emitted when isOther is true");
    assert_eq!(q0_other["type"], "string");
    assert_eq!(q0_other["title"], "Target Environment (Other)");
    assert_eq!(q0_other["description"], "Type your own answer...");

    // question_1: free-text secret input with _meta.isSecret == true
    let q1 = props.get("question_1").expect("question_1 present");
    assert_eq!(q1["type"], "string");
    assert_eq!(q1["title"], "Deploy Token");
    assert_eq!(
        q1["description"],
        "Paste short-lived deploy token PROMPT_BODY_SENTINEL_1"
    );
    assert_eq!(q1["_meta"]["isSecret"], json!(true));
    assert!(
        props.get("question_1_other").is_none(),
        "free-text question with isOther=false must not emit a duplicate _other field"
    );

    // 3. Strictly body-free HarnessHookRecord & PermissionRequestRecord.
    assert_eq!(hook_record.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
    assert_eq!(hook_record.harness, "codex");
    assert_eq!(hook_record.mode, HarnessMode::AppServer);
    assert_eq!(hook_record.kind, HookKind::Request);
    assert_eq!(hook_record.event, method::TOOL_REQUEST_USER_INPUT);
    assert_eq!(hook_record.acp_mapping, AcpMapping::ElicitationCreate);
    assert_eq!(hook_record.payload["questionCount"], 2);
    assert_eq!(hook_record.payload["hasSecretQuestion"], true);

    let hook_json = serde_json::to_string(&hook_record).unwrap();
    let perm_json = serde_json::to_string(&perm_record).unwrap();
    for forbidden in [
        "PROMPT_BODY_SENTINEL_0",
        "PROMPT_BODY_SENTINEL_1",
        "DESC_SENTINEL_A",
        "DESC_SENTINEL_B",
        "Target Environment",
        "Deploy Token",
    ] {
        assert!(
            !hook_json.contains(forbidden),
            "HarnessHookRecord must be strictly body-free; leaked '{forbidden}' in {hook_json}"
        );
        assert!(
            !perm_json.contains(forbidden),
            "PermissionRequestRecord must be strictly body-free; leaked '{forbidden}' in {perm_json}"
        );
    }

    assert!(perm_record.has_offered_option("accept"));
    assert!(perm_record.has_offered_option("decline"));
    assert!(perm_record.has_offered_option("cancel"));
}

// ---------------------------------------------------------------------------
// Test 2: Accept answers map (_other precedence) + explicit decline/cancel -> {}
//         while timeout writes ZERO fabricated responses (fail-closed invariant)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sync_request_user_input_accept_returns_exact_answers_map_and_decline_cancel_return_empty_while_timeout_writes_nothing(
) {
    let question_params = json!({
        "threadId": "fake-thread",
        "turnId": "turn-1",
        "itemId": "item-q-map",
        "questions": [
            {
                "id": "env_id",
                "header": "Environment",
                "question": "Select environment",
                "isOther": true,
                "isSecret": false,
                "options": [
                    { "label": "staging", "description": "Staging" },
                    { "label": "prod", "description": "Prod" }
                ]
            },
            {
                "id": "note_id",
                "header": "Note",
                "question": "Optional note",
                "isOther": false,
                "isSecret": false,
                "options": null
            }
        ]
    });

    // Direct helper check: _other overrides selected enum option.
    let other_override = codex_request_user_input_response(
        &question_params,
        &ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({
                "question_0": "staging",
                "question_0_other": "canary-eu-west",
                "question_1": "ship after smoke"
            })),
            answered_by: "lens".to_string(),
        },
    );
    assert_eq!(
        other_override,
        Some(json!({
            "answers": {
                "env_id": { "answers": ["canary-eu-west"] },
                "note_id": { "answers": ["ship after smoke"] }
            }
        })),
        "_other free-text must take precedence over primary enum selection"
    );

    // Direct helper check: explicit decline/cancel return Some({"answers": {}}),
    // whereas timeout/dismissal return None (NEVER fabricate an empty answer for Codex!).
    assert_eq!(
        codex_request_user_input_response(
            &question_params,
            &ElicitationDecisionOutcome::Answered {
                action: "decline".to_string(),
                content: None,
                answered_by: "lens".to_string(),
            },
        ),
        Some(json!({ "answers": {} }))
    );
    assert_eq!(
        codex_request_user_input_response(
            &question_params,
            &ElicitationDecisionOutcome::Answered {
                action: "cancel".to_string(),
                content: None,
                answered_by: "lens".to_string(),
            },
        ),
        Some(json!({ "answers": {} }))
    );
    assert_eq!(
        codex_request_user_input_response(
            &question_params,
            &ElicitationDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Timeout,
                answered_by: "timeout".to_string(),
            },
        ),
        None,
        "remote Lens timeout must return None and never fabricate {{\"answers\":{{}}}} to Codex"
    );

    // End-to-end forwarder check across: accept, accept+_other, decline, cancel, and timeout.
    let mut server = FakeCodexServer::start("answers-map", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    let broker = ScriptedBroker::new(vec![
        // 1. Accept normal selection
        Ok(ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({
                "question_0": "prod",
                "question_1": "release v2"
            })),
            answered_by: "lens".to_string(),
        }),
        // 2. Accept with _other override precedence
        Ok(ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({
                "question_0": "staging",
                "question_0_other": "custom-sandbox",
                "question_1": "override check"
            })),
            answered_by: "lens".to_string(),
        }),
        // 3. Explicit operator decline -> { "answers": {} }
        Ok(ElicitationDecisionOutcome::Answered {
            action: "decline".to_string(),
            content: None,
            answered_by: "lens".to_string(),
        }),
        // 4. Explicit operator cancel -> { "answers": {} }
        Ok(ElicitationDecisionOutcome::Answered {
            action: "cancel".to_string(),
            content: None,
            answered_by: "lens".to_string(),
        }),
        // 5. Remote card timeout (no human action) -> ZERO WS frames written!
        Err(HookPortError::DecisionTimeout { deadline_ms: 150 }),
    ]);

    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_answers".into()),
        client,
        Arc::new(RecSink::default()),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex".into(),
            runtime_id: "rt_codex".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    let reply_cases = [
        (
            11,
            json!({
                "answers": {
                    "env_id": { "answers": ["prod"] },
                    "note_id": { "answers": ["release v2"] }
                }
            }),
        ),
        (
            12,
            json!({
                "answers": {
                    "env_id": { "answers": ["custom-sandbox"] },
                    "note_id": { "answers": ["override check"] }
                }
            }),
        ),
        (13, json!({ "answers": {} })),
        (14, json!({ "answers": {} })),
    ];

    for (req_id, expected_result) in reply_cases {
        server.push(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method::TOOL_REQUEST_USER_INPUT,
            "params": question_params,
        }));
        let resp = server.recv_response(Duration::from_secs(2)).await;
        assert_eq!(resp["id"], json!(req_id));
        assert_eq!(
            resp["result"], expected_result,
            "unexpected result for server-request id={req_id}; got {resp}"
        );
    }

    // Case 5: timeout must NOT fabricate `{ "answers": {} }` to Codex.
    server.push(json!({
        "jsonrpc": "2.0",
        "id": 15,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": question_params,
    }));
    server.assert_no_response(Duration::from_millis(150)).await;

    assert_eq!(broker.opened_count(), 5);
    fwd.abort();
    server.shutdown();
}

// ---------------------------------------------------------------------------
// Test 3: Open sync question must NOT block parent or child notifications
// ---------------------------------------------------------------------------

#[tokio::test]
async fn open_sync_question_does_not_block_concurrent_parent_or_child_notifications() {
    let mut server = FakeCodexServer::start("non-blocking", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let sink = Arc::new(RecSink::default());
    let (broker, opened_rx, release_tx) = GatedBroker::new();

    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_liveness".into()),
        client,
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex_live".into(),
            runtime_id: "rt_codex_live".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    // 1. Open a blocking sync question and wait until the broker is holding it open.
    server.push(json!({
        "jsonrpc": "2.0",
        "id": 55,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "fake-thread",
            "turnId": "turn-live",
            "itemId": "item-q-live",
            "questions": [
                {
                    "id": "confirm",
                    "header": "Confirm",
                    "question": "Proceed?",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Continue" }]
                }
            ]
        }
    }));

    tokio::time::timeout(Duration::from_secs(2), opened_rx)
        .await
        .expect("question must enter broker")
        .expect("opened channel");

    // 2. While the question is HELD OPEN, emit BOTH a parent notification AND a foreign child notification.
    let started = tokio::time::Instant::now();
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::AGENT_MESSAGE_DELTA,
        "params": {
            "threadId": "fake-thread",
            "turnId": "turn-live",
            "itemId": "am-live",
            "delta": "parent stream stays live"
        }
    }));
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::AGENT_MESSAGE_DELTA,
        "params": {
            "threadId": "child-thread-9",
            "turnId": "child-turn-1",
            "itemId": "am-child",
            "delta": "child stream stays live"
        }
    }));

    // 3. Assert both parent AgentUpdate and foreign ChildAgentUpdate arrive within < 200ms BEFORE answering!
    let deadline = started + Duration::from_millis(200);
    loop {
        let events = sink.0.lock().await.clone();
        let saw_parent = events.iter().any(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::Text,
                    data,
                    ..
                } if data["text"].as_str() == Some("parent stream stays live")
            )
        });
        let saw_child = events.iter().any(|e| {
            matches!(
                e,
                WsEvent::ChildAgentUpdate {
                    child,
                    kind: AgentUpdateKind::Text,
                    data,
                    ..
                } if child.id.as_deref() == Some("child-thread-9")
                    && data["text"].as_str() == Some("child stream stays live")
            )
        });
        if saw_parent && saw_child {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "open sync question blocked reader loop (>200ms); events so far: {events:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 4. Now answer the held question and confirm Codex receives the response.
    let _ = release_tx.send(Ok(ElicitationDecisionOutcome::Answered {
        action: "accept".to_string(),
        content: Some(json!({ "question_0": "Yes" })),
        answered_by: "lens".to_string(),
    }));
    let resp = server.recv_response(Duration::from_secs(2)).await;
    assert_eq!(resp["id"], json!(55));
    assert_eq!(
        resp["result"],
        json!({ "answers": { "confirm": { "answers": ["Yes"] } } })
    );

    fwd.abort();
    server.shutdown();
}

// ---------------------------------------------------------------------------
// Test 4: Foreign child or unresolved threadId never reaches parent broker
// ---------------------------------------------------------------------------

#[tokio::test]
async fn foreign_child_or_unresolved_request_user_input_never_reaches_parent_broker() {
    let mut server = FakeCodexServer::start("foreign-thread", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let broker = ScriptedBroker::new(vec![]);

    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_scope".into()),
        client,
        Arc::new(RecSink::default()),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex_scope".into(),
            runtime_id: "rt_codex_scope".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    let base_questions = json!([
        {
            "id": "q1",
            "header": "Subagent Q",
            "question": "Should subagent proceed?",
            "isOther": false,
            "isSecret": false,
            "options": [{ "label": "Yes", "description": "Proceed" }]
        }
    ]);

    let foreign_cases = [
        // Foreign child threadId
        (
            61,
            json!({
                "threadId": "child-thread-foreign",
                "turnId": "t-child",
                "itemId": "i-child",
                "questions": base_questions,
            }),
        ),
        // Missing threadId
        (
            62,
            json!({
                "turnId": "t-missing",
                "itemId": "i-missing",
                "questions": base_questions,
            }),
        ),
        // Empty threadId
        (
            63,
            json!({
                "threadId": "",
                "turnId": "t-empty",
                "itemId": "i-empty",
                "questions": base_questions,
            }),
        ),
        // Malformed (non-string) threadId
        (
            64,
            json!({
                "threadId": 99999,
                "turnId": "t-malformed",
                "itemId": "i-malformed",
                "questions": base_questions,
            }),
        ),
    ];

    for (req_id, params) in foreign_cases {
        server.push(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method::TOOL_REQUEST_USER_INPUT,
            "params": params,
        }));
        let resp = server.recv_response(Duration::from_secs(2)).await;
        assert_eq!(resp["id"], json!(req_id));
        assert_eq!(
            resp["result"],
            json!({ "answers": {} }),
            "foreign/unresolved requestUserInput id={req_id} must fail closed with empty answers"
        );
    }

    assert_eq!(
        broker.opened_count(),
        0,
        "foreign child or unresolved requestUserInput must NEVER open a request in the parent broker"
    );

    fwd.abort();
    server.shutdown();
}

// ---------------------------------------------------------------------------
// Test 5: Revoked runtime never opens or answers a Codex question
// ---------------------------------------------------------------------------

#[tokio::test]
async fn revoked_runtime_never_opens_or_answers_codex_question() {
    let question_params = json!({
        "threadId": "fake-thread",
        "turnId": "turn-rev",
        "itemId": "item-rev",
        "questions": [
            {
                "id": "q_rev",
                "header": "Revoke Test",
                "question": "Confirm?",
                "isOther": false,
                "isSecret": false,
                "options": [{ "label": "Yes", "description": "Continue" }]
            }
        ]
    });

    // Subcase A: Pre-revoked runtime opens 0 requests and writes 0 WS responses.
    {
        let mut server = FakeCodexServer::start("pre-revoked", "fake-thread").await;
        let client = Arc::new(
            CodexAppServerClient::connect(&server.sock_path, "nexus-test")
                .await
                .expect("connect"),
        );
        let thread_id = client.thread_start().await.expect("thread_start");
        let broker = ScriptedBroker::new(vec![]);
        let revocation = CancellationToken::new();
        revocation.cancel();

        let fwd = spawn_codex_forwarder_with_questions(
            SessionId("s_codex_prerev".into()),
            client,
            Arc::new(RecSink::default()),
            Arc::new(AutoApprove),
            CodexTurnTracker::default(),
            None,
            CodexThreadScope::bound(thread_id, None),
            Some(CodexQuestionConfig {
                broker: broker.clone(),
                agent_id: "a_codex_prerev".into(),
                runtime_id: "rt_codex_prerev".into(),
                deadline_ms: Some(5_000),
                revocation,
                operator_input: None,
            }),
        );

        server.push(json!({
            "jsonrpc": "2.0",
            "id": 71,
            "method": method::TOOL_REQUEST_USER_INPUT,
            "params": question_params,
        }));

        server.assert_no_response(Duration::from_millis(150)).await;
        assert_eq!(
            broker.opened_count(),
            0,
            "pre-revoked runtime must open 0 requests in the broker"
        );

        fwd.abort();
        server.shutdown();
    }

    // Subcase B: Mid-wait revoked runtime writes 0 client.respond frames even if broker later answers.
    {
        let mut server = FakeCodexServer::start("mid-revoked", "fake-thread").await;
        let client = Arc::new(
            CodexAppServerClient::connect(&server.sock_path, "nexus-test")
                .await
                .expect("connect"),
        );
        let thread_id = client.thread_start().await.expect("thread_start");
        let (broker, opened_rx, release_tx) = GatedBroker::new();
        let revocation = CancellationToken::new();

        let fwd = spawn_codex_forwarder_with_questions(
            SessionId("s_codex_midrev".into()),
            client,
            Arc::new(RecSink::default()),
            Arc::new(AutoApprove),
            CodexTurnTracker::default(),
            None,
            CodexThreadScope::bound(thread_id, None),
            Some(CodexQuestionConfig {
                broker: broker.clone(),
                agent_id: "a_codex_midrev".into(),
                runtime_id: "rt_codex_midrev".into(),
                deadline_ms: Some(5_000),
                revocation: revocation.clone(),
                operator_input: None,
            }),
        );

        server.push(json!({
            "jsonrpc": "2.0",
            "id": 72,
            "method": method::TOOL_REQUEST_USER_INPUT,
            "params": question_params,
        }));

        tokio::time::timeout(Duration::from_secs(2), opened_rx)
            .await
            .expect("question entered broker")
            .expect("opened channel");
        assert_eq!(broker.opened_count(), 1);

        // Revoke runtime mid-wait, then simulate a racing late answer from the broker.
        revocation.cancel();
        tokio::time::sleep(Duration::from_millis(25)).await;
        let _ = release_tx.send(Ok(ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": "Yes" })),
            answered_by: "lens".to_string(),
        }));

        server.assert_no_response(Duration::from_millis(150)).await;

        fwd.abort();
        server.shutdown();
    }
}

// ---------------------------------------------------------------------------
// Test 6: Secret answer (`isSecret: true`) redacted from records & logs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn is_secret_answer_is_redacted_from_records_and_logs() {
    let log_buf = captured_tracing_lines();
    let log_start_idx = log_buf.lock().unwrap().len();

    const SECRET_ANSWER: &str = "T465_SECRET_TOKEN_DO_NOT_LOG_8f3a1c";
    const SECRET_PROMPT: &str = "T465_SECRET_PROMPT_BODY_4d2e9b";

    let mut server = FakeCodexServer::start("secret-redact", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");

    let broker = ScriptedBroker::new(vec![Ok(ElicitationDecisionOutcome::Answered {
        action: "accept".to_string(),
        content: Some(json!({ "question_0": SECRET_ANSWER })),
        answered_by: "lens".to_string(),
    })]);

    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_secret".into()),
        client,
        Arc::new(RecSink::default()),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex_secret".into(),
            runtime_id: "rt_codex_secret".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    server.push(json!({
        "jsonrpc": "2.0",
        "id": 88,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "fake-thread",
            "turnId": "turn-sec",
            "itemId": "item-sec",
            "questions": [
                {
                    "id": "secret_q",
                    "header": "API Secret",
                    "question": format!("Enter secret key {SECRET_PROMPT}"),
                    "isOther": false,
                    "isSecret": true,
                    "options": null
                }
            ]
        }
    }));

    // 1. Secret sentinel MUST reach the Codex WS response.
    let resp = server.recv_response(Duration::from_secs(2)).await;
    assert_eq!(resp["id"], json!(88));
    assert_eq!(
        resp["result"],
        json!({
            "answers": {
                "secret_q": { "answers": [SECRET_ANSWER] }
            }
        })
    );

    // 2. Zero occurrences in HarnessHookRecord & broker metadata (`PermissionRequestRecord`).
    let captured = broker.captured_records();
    assert_eq!(captured.len(), 1);
    let hook_json = serde_json::to_string(&captured[0].hook_record).unwrap();
    let hook_dbg = format!("{:?}", captured[0].hook_record);
    let perm_json = serde_json::to_string(&captured[0].permission_record).unwrap();
    let perm_dbg = format!("{:?}", captured[0].permission_record);
    for text in [&hook_json, &hook_dbg, &perm_json, &perm_dbg] {
        assert!(
            !text.contains(SECRET_ANSWER),
            "secret answer leaked into record/metadata: {text}"
        );
        assert!(
            !text.contains(SECRET_PROMPT),
            "prompt body leaked into body-free record/metadata: {text}"
        );
    }

    // 3. Zero occurrences in captured tracing diagnostics.
    let new_logs: Vec<String> = log_buf.lock().unwrap()[log_start_idx..].to_vec();
    for line in &new_logs {
        assert!(
            !line.contains(SECRET_ANSWER),
            "secret answer leaked into tracing diagnostics: {line}"
        );
    }

    fwd.abort();
    server.shutdown();
}

// ---------------------------------------------------------------------------
// Test 7: Async `agentMessage` questions are observation-only
// ---------------------------------------------------------------------------

#[tokio::test]
async fn async_agent_message_questions_observation_only_and_never_false_settles_on_user_message() {
    let server = FakeCodexServer::start("async-questions", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let sink = Arc::new(RecSink::default());
    let broker = ScriptedBroker::new(vec![]);

    let fwd = spawn_codex_forwarder_with_questions(
        SessionId("s_codex_async_q".into()),
        client,
        sink.clone(),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(CodexQuestionConfig {
            broker: broker.clone(),
            agent_id: "a_codex_async".into(),
            runtime_id: "rt_codex_async".into(),
            deadline_ms: Some(5_000),
            revocation: CancellationToken::new(),
            operator_input: None,
        }),
    );

    // 1. Streamed agentMessage delta + completed agentMessage carrying `delivery: "async"` + `questions[]`.
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::AGENT_MESSAGE_DELTA,
        "params": {
            "threadId": "fake-thread",
            "turnId": "t-async-1",
            "itemId": "am-async-1",
            "delta": "Should I proceed with Option A or B? "
        }
    }));
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::AGENT_MESSAGE_DELTA,
        "params": {
            "threadId": "fake-thread",
            "turnId": "t-async-1",
            "itemId": "am-async-1",
            "delta": "Reply whenever ready."
        }
    }));
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::ITEM_COMPLETED,
        "params": {
            "threadId": "fake-thread",
            "turnId": "t-async-1",
            "item": {
                "type": "agentMessage",
                "id": "am-async-1",
                "text": "Should I proceed with Option A or B? Reply whenever ready.",
                "delivery": "async",
                "questions": [
                    {
                        "id": "q_async_1",
                        "header": "Approach",
                        "question": "Should I proceed with Option A or B?",
                        "options": [
                            { "label": "Option A", "description": "Fast path" },
                            { "label": "Option B", "description": "Thorough path" }
                        ]
                    }
                ]
            }
        }
    }));
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::TURN_COMPLETED,
        "params": {
            "threadId": "fake-thread",
            "turnId": "t-async-1"
        }
    }));
    // 2. Unrelated userMessage / echo arrives afterward.
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::ITEM_COMPLETED,
        "params": {
            "threadId": "fake-thread",
            "turnId": "t-async-2",
            "item": {
                "type": "userMessage",
                "id": "um-unrelated-1",
                "content": [
                    { "type": "text", "text": "unrelated status ping" }
                ]
            }
        }
    }));

    // Wait for both TurnEnd and UserInput to land in the sink.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let events = loop {
        let got = sink.0.lock().await.clone();
        let saw_turn_end = got.iter().any(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::TurnEnd,
                    ..
                }
            )
        });
        let saw_user_input = got.iter().any(|e| {
            matches!(
                e,
                WsEvent::AgentUpdate {
                    kind: AgentUpdateKind::UserInput,
                    ..
                }
            )
        });
        if saw_turn_end && saw_user_input {
            break got;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for async agentMessage + userMessage; got: {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };

    // 3. Assistant text preserved cleanly ONCE without duplication.
    let assistant_text: String = events
        .iter()
        .filter_map(|e| match e {
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::Text,
                data,
                ..
            } => data.get("text").and_then(Value::as_str),
            _ => None,
        })
        .collect();
    assert_eq!(
        assistant_text, "Should I proceed with Option A or B? Reply whenever ready.",
        "streamed async agentMessage text must be preserved without duplication"
    );

    // 4. Zero uncorrelated interactive elicitations opened and zero false TUI settlements.
    assert_eq!(
        broker.opened_count(),
        0,
        "async agentMessage questions are observation-only and must open 0 interactive elicitations"
    );
    let serialized_events = serde_json::to_string(&events).unwrap();
    assert!(
        !serialized_events.contains(r#""resolvedBy":"tui""#),
        "unrelated userMessage must never fabricate a false resolvedBy:tui settlement"
    );

    // 5. Zero blind plain-text `turn/steer` or `turn/start` frames emitted back to Codex.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let client_reqs = server.recorded_client_requests().await;
    let blind_turns: Vec<&Value> = client_reqs
        .iter()
        .filter(|req| {
            matches!(
                req.get("method").and_then(Value::as_str),
                Some(method::TURN_STEER | method::TURN_START)
            )
        })
        .collect();
    assert!(
        blind_turns.is_empty(),
        "observation-only async questions must emit 0 blind turn/steer or turn/start frames; got: {blind_turns:?}"
    );

    fwd.abort();
    server.shutdown();
}

// ---------------------------------------------------------------------------
// Test 8: Untimed QuestionPort default omits deadline & wakes cleanly on
//         serverRequest/resolved with ZERO Nexus response written back
// ---------------------------------------------------------------------------

#[tokio::test]
async fn untimed_question_port_omits_deadline_survives_delay_and_accepts_late_answer() {
    let mut server = FakeCodexServer::start("untimed-q", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let (broker, opened_rx, release_tx) = GatedBroker::new();

    let port = QuestionPort {
        broker: broker.clone(),
        agent_id: "a_codex_untimed".into(),
        operator_input: None,
    };
    let session = SessionId("s_codex_untimed".into());
    let cfg = port.config_for(&session);
    assert_eq!(
        cfg.deadline_ms, None,
        "QuestionPort::config_for must default to untimed (deadline_ms: None)"
    );

    let fwd = spawn_codex_forwarder_with_questions(
        session,
        client,
        Arc::new(RecSink::default()),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(cfg),
    );

    server.push(json!({
        "jsonrpc": "2.0",
        "id": 91,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "fake-thread",
            "turnId": "turn-untimed",
            "itemId": "item-untimed",
            "questions": [
                {
                    "id": "confirm",
                    "header": "Confirm",
                    "question": "Proceed after long review?",
                    "isOther": true,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Continue" }]
                }
            ]
        }
    }));

    let req = tokio::time::timeout(Duration::from_secs(2), opened_rx)
        .await
        .expect("question entered broker")
        .expect("opened request");
    assert_eq!(req.permission_record.deadline_ms, None);
    assert!(
        req.hook_record.payload.get("deadlineMs").is_none(),
        "untimed HarnessHookRecord must omit deadlineMs: {}",
        req.hook_record.payload
    );
    assert_eq!(
        req.acp_params["requestedSchema"]["properties"]["question_0_other"]["description"],
        "Type your own answer..."
    );

    // Wait >120ms without any Nexus-side timeout, then deliver late accept.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = release_tx.send(Ok(ElicitationDecisionOutcome::Answered {
        action: "accept".to_string(),
        content: Some(json!({ "question_0": "Yes" })),
        answered_by: "lens".to_string(),
    }));

    let resp = server.recv_response(Duration::from_secs(2)).await;
    assert_eq!(resp["id"], json!(91));
    assert_eq!(
        resp["result"],
        json!({ "answers": { "confirm": { "answers": ["Yes"] } } })
    );

    fwd.abort();
    server.shutdown();
}

#[tokio::test]
async fn untimed_question_resolved_elsewhere_wakes_without_writing_codex_response() {
    let mut server = FakeCodexServer::start("untimed-resolved", "fake-thread").await;
    let client = Arc::new(
        CodexAppServerClient::connect(&server.sock_path, "nexus-test")
            .await
            .expect("connect"),
    );
    let thread_id = client.thread_start().await.expect("thread_start");
    let (broker, opened_rx, _release_tx) = GatedBroker::new();

    let port = QuestionPort {
        broker: broker.clone(),
        agent_id: "a_codex_resolved".into(),
        operator_input: None,
    };
    let session = SessionId("s_codex_resolved".into());
    let cfg = port.config_for(&session);
    assert_eq!(cfg.deadline_ms, None);

    let fwd = spawn_codex_forwarder_with_questions(
        session,
        client,
        Arc::new(RecSink::default()),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(thread_id, None),
        Some(cfg),
    );

    server.push(json!({
        "jsonrpc": "2.0",
        "id": 92,
        "method": method::TOOL_REQUEST_USER_INPUT,
        "params": {
            "threadId": "fake-thread",
            "turnId": "turn-resolved",
            "itemId": "item-resolved",
            "questions": [
                {
                    "id": "confirm",
                    "header": "Confirm",
                    "question": "Answer in local TUI?",
                    "isOther": false,
                    "isSecret": false,
                    "options": [{ "label": "Yes", "description": "Continue" }]
                }
            ]
        }
    }));

    let req = tokio::time::timeout(Duration::from_secs(2), opened_rx)
        .await
        .expect("question entered broker")
        .expect("opened request");

    // Simulate Codex vendor `serverRequest/resolved` while the untimed broker wait is open.
    server.push(json!({
        "jsonrpc": "2.0",
        "method": method::SERVER_REQUEST_RESOLVED,
        "params": {
            "threadId": "fake-thread",
            "requestId": 92
        }
    }));

    // Relay wakes via QuestionSignal, calls dismiss_answered_elsewhere, and writes ZERO response frames.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if broker.dismissed_ids() == vec![req.permission_record.request_id.clone()] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "serverRequest/resolved did not call dismiss_answered_elsewhere; got: {:?}",
            broker.dismissed_ids()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    server.assert_no_response(Duration::from_millis(150)).await;

    fwd.abort();
    server.shutdown();
}
