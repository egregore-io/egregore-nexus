#![cfg(unix)]

//! T-341 Slice B integration tests for Codex app-server [`HookRecordPort`] wiring and unified
//! elicitation (`item/tool/requestUserInput`) + approval (`item/*/requestApproval`) alignment.
//!
//! Run: `cargo test -p nexus-harness-codex --test app_server_hooks`

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use nexus_contracts::events::WsEvent;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_harness_codex::app_server::protocol::method;
use nexus_harness_codex::app_server::{
    spawn_codex_forwarder_with_hooks, CodexQuestionConfig, CodexThreadScope,
};
use nexus_harness_codex::{
    ApprovalAnswer, ApprovalHandler, AutoApprove, BrokeredApprovals, CodexAppServerClient,
    CodexTurnTracker,
};
use nexus_harness_core::{
    AcpMapping, ElicitationBrokerPort, ElicitationDecisionOutcome, ElicitationRequestRecord,
    HarnessHookRecord, HarnessMode, HookDecisionPort, HookKind, HookPortError, HookRecordPort,
    NativeElicitationSignal, PermissionDecisionOutcome, PermissionRequestRecord, RecordReceipt,
    HOOK_CONTRACT_SCHEMA_VERSION,
};
use serde_json::{json, Value};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, Notify};
use tokio_tungstenite::accept_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

const MAX_WS_MESSAGE_SIZE: usize = 128 << 20;
const MAIN_THREAD: &str = "thread-main-hooks";

fn ws_cfg() -> WebSocketConfig {
    WebSocketConfig {
        max_frame_size: Some(MAX_WS_MESSAGE_SIZE),
        max_message_size: Some(MAX_WS_MESSAGE_SIZE),
        ..WebSocketConfig::default()
    }
}

fn tmp_sock(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "nexus-t341-codex-hooks-{}-{}-{}.sock",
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
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "socket {path:?} never appeared"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct ChannelSink(mpsc::UnboundedSender<WsEvent>);

#[async_trait]
impl EventSink for ChannelSink {
    async fn emit(&self, e: WsEvent) {
        let _ = self.0.send(e);
    }
}

struct FakeCodexServer {
    sock_path: PathBuf,
    push: mpsc::UnboundedSender<Value>,
    responses: mpsc::UnboundedReceiver<Value>,
    task: tokio::task::JoinHandle<()>,
}

impl FakeCodexServer {
    async fn start(tag: &str) -> Self {
        let sock_path = tmp_sock(tag);
        let sock_clone = sock_path.clone();
        let (push_tx, mut push_rx) = mpsc::unbounded_channel::<Value>();
        let (resp_tx, resp_rx) = mpsc::unbounded_channel::<Value>();
        let task = tokio::spawn(async move {
            let _ = std::fs::remove_file(&sock_clone);
            let listener = UnixListener::bind(&sock_clone).expect("bind fake codex socket");
            let (stream, _) = listener.accept().await.expect("accept fake codex conn");
            let ws = accept_async_with_config(stream, Some(ws_cfg()))
                .await
                .expect("ws handshake");
            let (mut sink, mut stream) = ws.split();
            loop {
                tokio::select! {
                    pushed = push_rx.recv() => {
                        let Some(frame) = pushed else { break };
                        let _ = sink.send(Message::Text(frame.to_string().into())).await;
                    }
                    incoming = stream.next() => {
                        let Some(Ok(Message::Text(text))) = incoming else { break };
                        let Ok(frame) = serde_json::from_str::<Value>(&text) else { continue };
                        let method = frame.get("method").and_then(Value::as_str).unwrap_or("");
                        if method.is_empty() {
                            let _ = resp_tx.send(frame);
                            continue;
                        }
                        if let Some(id) = frame.get("id").cloned() {
                            let result = if method == "thread/start" {
                                json!({ "thread": { "id": MAIN_THREAD, "sessionId": MAIN_THREAD } })
                            } else {
                                json!({})
                            };
                            let reply = json!({ "jsonrpc": "2.0", "id": id, "result": result });
                            let _ = sink.send(Message::Text(reply.to_string().into())).await;
                        }
                    }
                }
            }
        });
        wait_for_socket(&sock_path).await;
        Self {
            sock_path,
            push: push_tx,
            responses: resp_rx,
            task,
        }
    }

    async fn connect_and_start(&self) -> Arc<CodexAppServerClient> {
        let client = Arc::new(
            CodexAppServerClient::connect(&self.sock_path, "t341-codex-hooks")
                .await
                .expect("connect fake codex"),
        );
        let thread_id = client.thread_start().await.expect("thread/start");
        assert_eq!(thread_id, MAIN_THREAD);
        client
    }

    fn shutdown(self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.sock_path);
    }
}

struct RecordingHookPort {
    seq: AtomicU64,
    fail: bool,
    records: StdMutex<Vec<HarnessHookRecord>>,
    timeline: Arc<StdMutex<Vec<String>>>,
    notify: Notify,
}

impl RecordingHookPort {
    fn new(timeline: Arc<StdMutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(0),
            fail: false,
            records: StdMutex::new(Vec::new()),
            timeline,
            notify: Notify::new(),
        })
    }

    fn failing(timeline: Arc<StdMutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(0),
            fail: true,
            records: StdMutex::new(Vec::new()),
            timeline,
            notify: Notify::new(),
        })
    }

    fn snapshot(&self) -> Vec<HarnessHookRecord> {
        self.records.lock().unwrap().clone()
    }

    async fn wait_for_len(&self, expected: usize) -> Vec<HarnessHookRecord> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let current = self.snapshot();
            if current.len() >= expected {
                return current;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {expected} hook records (have {}): {:?}",
                current.len(),
                current
                    .iter()
                    .map(|r| (&r.event, &r.occurrence_id))
                    .collect::<Vec<_>>()
            );
            let step = remaining.min(Duration::from_millis(10));
            let _ = tokio::time::timeout(step, self.notify.notified()).await;
        }
    }
}

#[async_trait]
impl HookRecordPort for RecordingHookPort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        self.timeline
            .lock()
            .unwrap()
            .push(format!("record:{}", record.event));
        if self.fail {
            return Err(HookPortError::RecordAppendFailed(
                "simulated disk failure".to_string(),
            ));
        }
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let occurrence_id = record.occurrence_id.clone();
        self.records.lock().unwrap().push(record);
        self.notify.notify_one();
        Ok(RecordReceipt {
            sequence: seq,
            occurrence_id,
        })
    }
}

#[derive(Clone)]
enum DecisionScript {
    Select(&'static str),
    Hold(Arc<Notify>, &'static str),
}

struct RecordingDecisionPort {
    script: DecisionScript,
    timeline: Arc<StdMutex<Vec<String>>>,
    requests: StdMutex<Vec<PermissionRequestRecord>>,
    entered: Notify,
}

impl RecordingDecisionPort {
    fn new(script: DecisionScript, timeline: Arc<StdMutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            script,
            timeline,
            requests: StdMutex::new(Vec::new()),
            entered: Notify::new(),
        })
    }
}

#[async_trait]
impl HookDecisionPort for RecordingDecisionPort {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.timeline
            .lock()
            .unwrap()
            .push(format!("offer:{}", request.request_id));
        self.requests.lock().unwrap().push(request);
        self.entered.notify_one();
        match &self.script {
            DecisionScript::Select(option_id) => Ok(PermissionDecisionOutcome::Selected {
                option_id: (*option_id).to_string(),
                answered_by: "operator:owner".to_string(),
            }),
            DecisionScript::Hold(release, option_id) => {
                release.notified().await;
                Ok(PermissionDecisionOutcome::Selected {
                    option_id: (*option_id).to_string(),
                    answered_by: "operator:owner".to_string(),
                })
            }
        }
    }
}

enum ElicitationScript {
    Answer(ElicitationDecisionOutcome),
    Timeout,
    Hold(Arc<Notify>),
}

struct RecordingElicitationBroker {
    scripts: StdMutex<std::collections::VecDeque<ElicitationScript>>,
    opened: StdMutex<Vec<ElicitationRequestRecord>>,
    retired: StdMutex<Vec<String>>,
    opened_notify: Notify,
    retired_notify: Notify,
}

impl RecordingElicitationBroker {
    fn new(scripts: Vec<ElicitationScript>) -> Arc<Self> {
        Arc::new(Self {
            scripts: StdMutex::new(scripts.into()),
            opened: StdMutex::new(Vec::new()),
            retired: StdMutex::new(Vec::new()),
            opened_notify: Notify::new(),
            retired_notify: Notify::new(),
        })
    }

    async fn wait_opened_len(&self, expected: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if self.opened.lock().unwrap().len() >= expected {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {expected} opened elicitations"
            );
            let step = remaining.min(Duration::from_millis(10));
            let _ = tokio::time::timeout(step, self.opened_notify.notified()).await;
        }
    }

    async fn wait_retired_len(&self, expected: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if self.retired.lock().unwrap().len() >= expected {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {expected} retired elicitations"
            );
            let step = remaining.min(Duration::from_millis(10));
            let _ = tokio::time::timeout(step, self.retired_notify.notified()).await;
        }
    }
}

#[async_trait]
impl ElicitationBrokerPort for RecordingElicitationBroker {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.opened.lock().unwrap().push(request);
        self.opened_notify.notify_one();
        let next = self
            .scripts
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted elicitation outcome");
        match next {
            ElicitationScript::Answer(outcome) => Ok(outcome),
            ElicitationScript::Timeout => Err(HookPortError::DecisionTimeout { deadline_ms: 50 }),
            ElicitationScript::Hold(release) => {
                release.notified().await;
                Err(HookPortError::DecisionUnavailable("released".into()))
            }
        }
    }

    async fn request_elicitation_unless_resolved(
        &self,
        request: ElicitationRequestRecord,
        _resolved: NativeElicitationSignal,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.request_elicitation(request).await
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.retired.lock().unwrap().push(request_id.to_string());
        self.retired_notify.notify_one();
        true
    }
}

#[tokio::test]
async fn forwarder_records_body_free_main_thread_lifecycle_events_and_skips_deltas_and_children() {
    let srv = FakeCodexServer::start("lifecycle").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline);

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_lifecycle".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    // Push main-thread lifecycle events + delta + foreign child turn/completed.
    for frame in [
        json!({
            "jsonrpc": "2.0",
            "method": method::THREAD_STARTED,
            "params": { "thread": { "id": MAIN_THREAD, "preview": "SECRET_PREVIEW_XYZ" } }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::TURN_STARTED,
            "params": { "threadId": MAIN_THREAD, "turn": { "id": "turn-1" } }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::AGENT_MESSAGE_DELTA,
            "params": { "threadId": MAIN_THREAD, "itemId": "m-1", "delta": "SECRET_DELTA_XYZ" }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::THREAD_COMPACTED,
            "params": { "threadId": MAIN_THREAD, "turnId": "turn-1" }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::TURN_COMPLETED,
            "params": { "threadId": "child-thread-9", "turn": { "id": "child-turn", "status": "completed" } }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::TURN_COMPLETED,
            "params": { "threadId": MAIN_THREAD, "turn": { "id": "turn-1", "status": "completed" } }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::TURN_FAILED,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": "turn-2",
                "willRetry": false,
                "error": { "message": "SECRET_ERR_XYZ" }
            }
        }),
    ] {
        srv.push.send(frame).unwrap();
    }

    let records = hook_port.wait_for_len(5).await;
    // Wait briefly to confirm no extra delta/child records sneak in.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let records = hook_port.snapshot();
    assert_eq!(records.len(), 5, "only the 5 main-thread lifecycle events");

    let events: Vec<&str> = records.iter().map(|r| r.event.as_str()).collect();
    assert_eq!(
        events,
        vec![
            method::THREAD_STARTED,
            method::TURN_STARTED,
            method::THREAD_COMPACTED,
            method::TURN_COMPLETED,
            method::TURN_FAILED,
        ]
    );
    for rec in &records {
        assert_eq!(rec.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(rec.harness, "codex");
        assert_eq!(rec.mode, HarnessMode::AppServer);
        assert_eq!(rec.kind, HookKind::Listener);
        assert_eq!(rec.session_id, "s_codex_lifecycle");
        assert_eq!(rec.runtime_id, "s_codex_lifecycle");
        assert_eq!(rec.acp_mapping, AcpMapping::SessionUpdate);
        assert_eq!(rec.payload["threadId"], MAIN_THREAD);
        let raw = serde_json::to_string(rec).unwrap();
        for secret in ["SECRET_PREVIEW_XYZ", "SECRET_DELTA_XYZ", "SECRET_ERR_XYZ"] {
            assert!(!raw.contains(secret), "leaked {secret} in {raw}");
        }
    }
    assert_eq!(records[3].payload["status"], "completed");
    assert_eq!(records[4].payload["willRetry"], false);

    // Ensure the normal stream still delivered TurnEnd.
    let mut saw_turn_end = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if matches!(
            ev,
            WsEvent::AgentUpdate {
                kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                ..
            }
        ) {
            saw_turn_end = true;
        }
    }
    assert!(saw_turn_end, "forwarder must preserve stream TurnEnd");

    forwarder.abort();
    srv.shutdown();
}

#[tokio::test]
async fn approval_records_observed_before_offer_and_settled_body_free() {
    let mut srv = FakeCodexServer::start("approval-order").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline.clone());
    let decision_port =
        RecordingDecisionPort::new(DecisionScript::Select("allow_once"), timeline.clone());
    let approvals = Arc::new(
        BrokeredApprovals::new(Some(decision_port.clone() as Arc<dyn HookDecisionPort>))
            .with_hook_records(Some(hook_port.clone() as Arc<dyn HookRecordPort>))
            .with_deadline_ms(5_000),
    );

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_approve".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        approvals,
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    srv.push
        .send(json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": method::CMD_REQUEST_APPROVAL,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": "turn-7",
                "itemId": "item-cmd-11",
                "command": "curl -H 'Authorization: Bearer SECRET_CMD_TOKEN_99' https://example.test",
                "reason": "SECRET_REASON_99"
            }
        }))
        .unwrap();

    let resp = tokio::time::timeout(Duration::from_secs(3), srv.responses.recv())
        .await
        .expect("codex response")
        .expect("channel open");
    assert_eq!(resp["id"], json!(11));
    assert_eq!(resp["result"], json!({ "decision": "accept" }));

    let records = hook_port.wait_for_len(2).await;
    assert_eq!(records[0].kind, HookKind::Request);
    assert_eq!(records[0].event, method::CMD_REQUEST_APPROVAL);
    assert_eq!(records[0].acp_mapping, AcpMapping::SessionRequestPermission);
    assert_eq!(records[0].session_id, "s_codex_approve");
    assert_eq!(records[0].payload["threadId"], MAIN_THREAD);
    assert_eq!(records[0].payload["turnId"], "turn-7");

    assert_eq!(records[1].kind, HookKind::Listener);
    assert_eq!(
        records[1].event,
        format!("{}.settled", method::CMD_REQUEST_APPROVAL)
    );
    assert_eq!(records[1].acp_mapping, AcpMapping::None);
    assert_eq!(records[1].payload["outcomeKind"], "selected");
    assert_eq!(records[1].payload["selectedOptionId"], "allow_once");
    assert_eq!(records[1].payload["state"], "response_written_locally");
    assert_eq!(records[1].payload["threadId"], MAIN_THREAD);

    // Record-before-offer invariant (T-209 / T-65).
    let order = timeline.lock().unwrap().clone();
    assert_eq!(
        order.len(),
        3,
        "expected observed -> offer -> settled: {order:?}"
    );
    assert_eq!(order[0], format!("record:{}", method::CMD_REQUEST_APPROVAL));
    assert!(
        order[1].starts_with("offer:codex:s_codex_approve:"),
        "{order:?}"
    );
    assert_eq!(
        order[2],
        format!("record:{}.settled", method::CMD_REQUEST_APPROVAL)
    );

    // Zero command or reason secret leakage in either HookRecord.
    for rec in &records {
        let raw = serde_json::to_string(rec).unwrap();
        assert!(
            !raw.contains("SECRET_CMD_TOKEN_99"),
            "leaked command in {raw}"
        );
        assert!(!raw.contains("SECRET_REASON_99"), "leaked reason in {raw}");
    }

    forwarder.abort();
    srv.shutdown();
}

#[tokio::test]
async fn approval_record_write_failure_fails_closed_without_opening_offer() {
    let mut srv = FakeCodexServer::start("approval-rec-fail").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::failing(timeline.clone());
    let decision_port =
        RecordingDecisionPort::new(DecisionScript::Select("allow_once"), timeline.clone());
    let approvals = Arc::new(
        BrokeredApprovals::new(Some(decision_port.clone() as Arc<dyn HookDecisionPort>))
            .with_hook_records(Some(hook_port.clone() as Arc<dyn HookRecordPort>))
            .with_deadline_ms(5_000),
    );

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_rec_fail".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        approvals,
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port as Arc<dyn HookRecordPort>),
    );

    srv.push
        .send(json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": method::CMD_REQUEST_APPROVAL,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": "turn-8",
                "itemId": "item-cmd-12",
                "command": "rm -rf /"
            }
        }))
        .unwrap();

    let resp = tokio::time::timeout(Duration::from_secs(3), srv.responses.recv())
        .await
        .expect("fail-closed decline")
        .expect("channel open");
    assert_eq!(resp["id"], json!(12));
    assert_eq!(resp["result"], json!({ "decision": "decline" }));
    assert!(
        decision_port.requests.lock().unwrap().is_empty(),
        "decision port must never be offered when record-first append fails"
    );

    forwarder.abort();
    srv.shutdown();
}

#[tokio::test]
async fn approval_native_dismissal_emits_settled_dismissed_record_without_response() {
    let mut srv = FakeCodexServer::start("approval-dismiss").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline.clone());
    let release = Arc::new(Notify::new());
    let decision_port = RecordingDecisionPort::new(
        DecisionScript::Hold(release.clone(), "allow_once"),
        timeline,
    );
    let approvals = Arc::new(
        BrokeredApprovals::new(Some(decision_port.clone() as Arc<dyn HookDecisionPort>))
            .with_hook_records(Some(hook_port.clone() as Arc<dyn HookRecordPort>)),
    );

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_dismiss".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        approvals,
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    srv.push
        .send(json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": method::FILE_REQUEST_APPROVAL,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": "turn-9",
                "itemId": "item-file-13",
                "grantRoot": "/secret/path"
            }
        }))
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), decision_port.entered.notified())
        .await
        .expect("offer reached decision port");

    srv.push
        .send(json!({
            "jsonrpc": "2.0",
            "method": method::SERVER_REQUEST_RESOLVED,
            "params": {
                "threadId": MAIN_THREAD,
                "requestId": 13
            }
        }))
        .unwrap();

    let records = hook_port.wait_for_len(2).await;
    assert_eq!(records[0].event, method::FILE_REQUEST_APPROVAL);
    assert_eq!(
        records[1].event,
        format!("{}.settled", method::FILE_REQUEST_APPROVAL)
    );
    assert_eq!(records[1].payload["outcomeKind"], "cancelled");
    assert_eq!(records[1].payload["cancelReason"], "dismissed");
    assert_eq!(records[1].payload["state"], "retired_unattributed");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), srv.responses.recv())
            .await
            .is_err(),
        "native dismissal must write zero JSON-RPC responses"
    );

    release.notify_waiters();
    forwarder.abort();
    srv.shutdown();
}

#[tokio::test]
async fn elicitation_accept_decline_timeout_and_disconnect_emit_body_free_audits_and_retire() {
    let mut srv = FakeCodexServer::start("elicitation-lifecycle").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline);
    let hold_release = Arc::new(Notify::new());
    let broker = RecordingElicitationBroker::new(vec![
        ElicitationScript::Answer(ElicitationDecisionOutcome::Answered {
            action: "accept".to_string(),
            content: Some(json!({ "question_0": "SECRET_ANSWER_TOKEN_77" })),
            answered_by: "operator:owner".to_string(),
        }),
        ElicitationScript::Answer(ElicitationDecisionOutcome::Answered {
            action: "decline".to_string(),
            content: None,
            answered_by: "operator:owner".to_string(),
        }),
        ElicitationScript::Timeout,
        ElicitationScript::Hold(hold_release.clone()),
    ]);

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_elicit".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        Some(CodexQuestionConfig::new(
            broker.clone() as Arc<dyn ElicitationBrokerPort>,
            "a_codex_elicit",
            "s_codex_elicit",
        )),
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    let make_question = |id: u64, item_id: &str| {
        json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method::TOOL_REQUEST_USER_INPUT,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": format!("turn-{id}"),
                "itemId": item_id,
                "questions": [{
                    "id": "api_key",
                    "header": "SECRET_HEADER_77",
                    "question": "Paste SECRET_PROMPT_77",
                    "isOther": false,
                    "isSecret": true
                }]
            }
        })
    };

    // 1. Accept -> exact answers map sent to Codex, body-free settled record persisted.
    srv.push.send(make_question(21, "item-q-21")).unwrap();
    let resp1 = tokio::time::timeout(Duration::from_secs(3), srv.responses.recv())
        .await
        .expect("accept response")
        .unwrap();
    assert_eq!(resp1["id"], json!(21));
    assert_eq!(
        resp1["result"],
        json!({ "answers": { "api_key": { "answers": ["SECRET_ANSWER_TOKEN_77"] } } })
    );
    let _ = hook_port.wait_for_len(1).await;

    // 2. Decline -> `{ answers: {} }` sent to Codex, body-free settled record persisted.
    srv.push.send(make_question(22, "item-q-22")).unwrap();
    let resp2 = tokio::time::timeout(Duration::from_secs(3), srv.responses.recv())
        .await
        .expect("decline response")
        .unwrap();
    assert_eq!(resp2["id"], json!(22));
    assert_eq!(resp2["result"], json!({ "answers": {} }));
    let _ = hook_port.wait_for_len(2).await;

    // 3. Timeout -> ZERO response written to Codex (left to local TUI), settled record persisted.
    srv.push.send(make_question(23, "item-q-23")).unwrap();
    let records = hook_port.wait_for_len(3).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), srv.responses.recv())
            .await
            .is_err(),
        "elicitation timeout must write zero fabricated responses"
    );

    // Verify observed hook_record passed to broker carries canonical session_id + Codex threadId provenance.
    {
        let opened = broker.opened.lock().unwrap();
        assert_eq!(opened.len(), 3);
        assert_eq!(opened[0].hook_record.session_id, "s_codex_elicit");
        assert_eq!(opened[0].hook_record.payload["threadId"], MAIN_THREAD);
        assert_eq!(opened[0].hook_record.payload["turnId"], "turn-21");
        let opened_raw = serde_json::to_string(&opened[0].hook_record).unwrap();
        assert!(!opened_raw.contains("SECRET_PROMPT_77"));
        assert!(!opened_raw.contains("SECRET_HEADER_77"));
    }

    assert_eq!(records[0].payload["outcomeKind"], "answered");
    assert_eq!(records[0].payload["action"], "accept");
    assert_eq!(records[0].payload["responded"], true);
    assert_eq!(records[0].payload["state"], "response_written_locally");
    assert_eq!(records[0].payload["threadId"], MAIN_THREAD);

    assert_eq!(records[1].payload["outcomeKind"], "answered");
    assert_eq!(records[1].payload["action"], "decline");
    assert_eq!(records[1].payload["responded"], true);

    assert_eq!(records[2].payload["outcomeKind"], "cancelled");
    assert_eq!(records[2].payload["cancelReason"], "timeout");
    assert_eq!(records[2].payload["responded"], false);
    assert_eq!(records[2].payload["state"], "retired_unattributed");

    for rec in &records {
        assert_eq!(
            rec.event,
            format!("{}.settled", method::TOOL_REQUEST_USER_INPUT)
        );
        assert_eq!(rec.session_id, "s_codex_elicit");
        let raw = serde_json::to_string(rec).unwrap();
        for secret in [
            "SECRET_ANSWER_TOKEN_77",
            "SECRET_PROMPT_77",
            "SECRET_HEADER_77",
        ] {
            assert!(
                !raw.contains(secret),
                "elicitation record leaked {secret}: {raw}"
            );
        }
    }

    // 4. Disconnect/abort mid-wait retires the open offer on ElicitationBrokerPort.
    srv.push.send(make_question(24, "item-q-24")).unwrap();
    broker.wait_opened_len(4).await;
    forwarder.abort();
    broker.wait_retired_len(1).await;
    assert_eq!(broker.retired.lock().unwrap().len(), 1);

    hold_release.notify_waiters();
    srv.shutdown();
}

#[tokio::test]
async fn approval_local_write_transport_error_records_delivery_unknown() {
    let srv = FakeCodexServer::start("approval-write-err").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline.clone());
    let release = Arc::new(Notify::new());
    let decision_port = RecordingDecisionPort::new(
        DecisionScript::Hold(release.clone(), "allow_once"),
        timeline,
    );
    let approvals = Arc::new(
        BrokeredApprovals::new(Some(decision_port.clone() as Arc<dyn HookDecisionPort>))
            .with_hook_records(Some(hook_port.clone() as Arc<dyn HookRecordPort>))
            .with_deadline_ms(5_000),
    );

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_write_err".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        approvals,
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    srv.push
        .send(json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": method::CMD_REQUEST_APPROVAL,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": "turn-14",
                "itemId": "item-cmd-14",
                "command": "echo test"
            }
        }))
        .unwrap();

    tokio::time::timeout(Duration::from_secs(3), decision_port.entered.notified())
        .await
        .expect("offer reached decision port");
    let _ = hook_port.wait_for_len(1).await;

    // Tear down the Codex server socket before the authorized response is written.
    srv.shutdown();
    release.notify_waiters();

    let records = hook_port.wait_for_len(2).await;
    assert_eq!(records[0].event, method::CMD_REQUEST_APPROVAL);
    assert_eq!(
        records[1].event,
        format!("{}.settled", method::CMD_REQUEST_APPROVAL)
    );
    assert_eq!(records[1].payload["outcomeKind"], "selected");
    assert_eq!(records[1].payload["selectedOptionId"], "allow_once");
    assert_eq!(records[1].payload["state"], "delivery_unknown");

    forwarder.abort();
}

struct ResolveAfterAnswer {
    inner: Arc<BrokeredApprovals>,
}

#[async_trait]
impl ApprovalHandler for ResolveAfterAnswer {
    async fn ask(&self, session: &SessionId, method: &str, params: &Value) -> Value {
        self.inner.ask(session, method, params).await
    }

    async fn answer(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<Value> {
        self.inner.answer(session, rpc_id, method, params).await
    }

    async fn answer_with_audit(
        &self,
        session: &SessionId,
        rpc_id: &Value,
        method: &str,
        params: &Value,
    ) -> Option<ApprovalAnswer> {
        let answer = self
            .inner
            .answer_with_audit(session, rpc_id, method, params)
            .await;
        // Simulate `serverRequest/resolved` arriving after `WriteAuthorized` and before socket write.
        self.inner.resolved_elsewhere(session, rpc_id);
        answer
    }

    fn resolved_elsewhere(&self, session: &SessionId, rpc_id: &Value) {
        self.inner.resolved_elsewhere(session, rpc_id);
    }

    fn admit(&self, session: &SessionId, rpc_id: &Value, method: &str) {
        self.inner.admit(session, rpc_id, method);
    }
}

#[tokio::test]
async fn approval_resolved_before_socket_write_retires_without_writing() {
    let mut srv = FakeCodexServer::start("approval-pre-write-resolve").await;
    let client = srv.connect_and_start().await;
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline.clone());
    let decision_port = RecordingDecisionPort::new(DecisionScript::Select("allow_once"), timeline);
    let inner = Arc::new(
        BrokeredApprovals::new(Some(decision_port as Arc<dyn HookDecisionPort>))
            .with_hook_records(Some(hook_port.clone() as Arc<dyn HookRecordPort>))
            .with_deadline_ms(5_000),
    );
    let approvals: Arc<dyn ApprovalHandler> = Arc::new(ResolveAfterAnswer { inner });

    let forwarder = spawn_codex_forwarder_with_hooks(
        SessionId("s_codex_pre_write_resolve".into()),
        client,
        Arc::new(ChannelSink(ev_tx)),
        approvals,
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    srv.push
        .send(json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": method::CMD_REQUEST_APPROVAL,
            "params": {
                "threadId": MAIN_THREAD,
                "turnId": "turn-15",
                "itemId": "item-cmd-15",
                "command": "ls"
            }
        }))
        .unwrap();

    let records = hook_port.wait_for_len(2).await;
    assert_eq!(records[0].event, method::CMD_REQUEST_APPROVAL);
    assert_eq!(
        records[1].event,
        format!("{}.settled", method::CMD_REQUEST_APPROVAL)
    );
    assert_eq!(records[1].payload["outcomeKind"], "cancelled");
    assert_eq!(records[1].payload["cancelReason"], "dismissed");
    assert_eq!(records[1].payload["state"], "retired_unattributed");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), srv.responses.recv())
            .await
            .is_err(),
        "pre-write resolution must write zero JSON-RPC responses"
    );

    forwarder.abort();
    srv.shutdown();
}

#[tokio::test]
async fn forwarder_replacement_for_same_session_emits_distinct_listener_occurrence_ids() {
    let timeline = Arc::new(StdMutex::new(Vec::new()));
    let hook_port = RecordingHookPort::new(timeline);
    let session = SessionId("s_codex_replace_sid".into());

    // Incarnation 1
    let first_server = FakeCodexServer::start("replace-1").await;
    let client1 = first_server.connect_and_start().await;
    let (ev_tx1, _ev_rx1) = mpsc::unbounded_channel();
    let fwd1 = spawn_codex_forwarder_with_hooks(
        session.clone(),
        client1,
        Arc::new(ChannelSink(ev_tx1)),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    for frame in [
        json!({
            "jsonrpc": "2.0",
            "method": method::THREAD_STARTED,
            "params": { "thread": { "id": MAIN_THREAD } }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::TURN_STARTED,
            "params": { "threadId": MAIN_THREAD, "turn": { "id": "turn-1" } }
        }),
    ] {
        first_server.push.send(frame).unwrap();
    }
    let _ = hook_port.wait_for_len(2).await;
    fwd1.abort();
    first_server.shutdown();

    // Incarnation 2 for the exact same canonical SessionId (local `hook_listener_seq` resets to 0).
    let second_server = FakeCodexServer::start("replace-2").await;
    let client2 = second_server.connect_and_start().await;
    let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
    let fwd2 = spawn_codex_forwarder_with_hooks(
        session.clone(),
        client2,
        Arc::new(ChannelSink(ev_tx2)),
        Arc::new(AutoApprove),
        CodexTurnTracker::default(),
        None,
        CodexThreadScope::bound(MAIN_THREAD, None),
        None,
        None,
        Some(hook_port.clone() as Arc<dyn HookRecordPort>),
    );

    for frame in [
        json!({
            "jsonrpc": "2.0",
            "method": method::THREAD_STARTED,
            "params": { "thread": { "id": MAIN_THREAD } }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": method::TURN_STARTED,
            "params": { "threadId": MAIN_THREAD, "turn": { "id": "turn-1" } }
        }),
    ] {
        second_server.push.send(frame).unwrap();
    }
    let records = hook_port.wait_for_len(4).await;
    assert_eq!(records.len(), 4);
    assert_eq!(records[0].event, records[2].event);
    assert_eq!(records[1].event, records[3].event);
    for rec in &records {
        assert_eq!(rec.session_id, "s_codex_replace_sid");
    }

    let unique_ids: HashSet<&str> = records.iter().map(|r| r.occurrence_id.as_str()).collect();
    assert_eq!(
        unique_ids.len(),
        4,
        "forwarder replacement for same SID must never repeat occurrence_ids: {:?}",
        records
            .iter()
            .map(|r| (&r.event, &r.occurrence_id))
            .collect::<Vec<_>>()
    );

    fwd2.abort();
    second_server.shutdown();
}
