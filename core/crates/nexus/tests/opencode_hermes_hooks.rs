//! Hermetic integration tests for T-341 Slice C:
//! - Strictly body-free `HookRecordPort` recording on `OpenCodePluginBridge` and
//!   `HermesGatewayBridge`
//! - Zero per-token text/thinking/user-input flooding and zero prompt/reply/secret leakage
//! - Bounded non-blocking behavior when `HookRecordPort` fails or hangs
//! - Per-bridge-instance collision-free `occurrence_id`s across same-session restarts

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Write};
#[cfg(windows)]
use std::net::TcpStream as BridgeTestStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream as BridgeTestStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::hermes_gateway::HermesGatewayBridge;
use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus_contracts::events::{AgentUpdateKind, WsEvent};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_dispatch::Bell;
use nexus_harness_core::{
    AcpMapping, HarnessHookRecord, HarnessMode, HookKind, HookPortError, HookRecordPort,
    RecordReceipt, HOOK_CONTRACT_SCHEMA_VERSION,
};
use nexus_pty::HarnessInput;
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Default)]
struct CaptureSink {
    events: Mutex<Vec<WsEvent>>,
}

#[async_trait]
impl EventSink for CaptureSink {
    async fn emit(&self, event: WsEvent) {
        self.events.lock().unwrap().push(event);
    }
}

struct RecordingHookPort {
    seq: AtomicU64,
    records: Mutex<Vec<HarnessHookRecord>>,
}

impl RecordingHookPort {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seq: AtomicU64::new(0),
            records: Mutex::new(Vec::new()),
        })
    }

    fn snapshot(&self) -> Vec<HarnessHookRecord> {
        self.records.lock().unwrap().clone()
    }
}

#[async_trait]
impl HookRecordPort for RecordingHookPort {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let occurrence_id = record.occurrence_id.clone();
        self.records.lock().unwrap().push(record);
        Ok(RecordReceipt {
            sequence: seq,
            occurrence_id,
        })
    }
}

struct DropWitness(Arc<AtomicBool>);

impl Drop for DropWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

enum FaultBehavior {
    Fail,
    Hang,
}

struct FaultHookPort {
    behavior: FaultBehavior,
    calls: AtomicUsize,
    dropped: Arc<AtomicBool>,
}

impl FaultHookPort {
    fn new(behavior: FaultBehavior) -> Arc<Self> {
        Arc::new(Self {
            behavior,
            calls: AtomicUsize::new(0),
            dropped: Arc::new(AtomicBool::new(false)),
        })
    }
}

#[async_trait]
impl HookRecordPort for FaultHookPort {
    async fn append_record(
        &self,
        _record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.behavior {
            FaultBehavior::Fail => Err(HookPortError::RecordAppendFailed(
                "injected bridge hook record failure".into(),
            )),
            FaultBehavior::Hang => {
                let _witness = DropWitness(self.dropped.clone());
                std::future::pending::<()>().await;
                unreachable!();
            }
        }
    }
}

async fn opencode_http_json(
    bridge: &OpenCodePluginBridge,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (u16, Value) {
    let token = bridge.endpoint().token();
    let body = body.map(|v| v.to_string()).unwrap_or_default();
    let address = bridge
        .endpoint()
        .base_url()
        .strip_prefix("http://")
        .expect("loopback http url")
        .to_string();
    let mut stream = TcpStream::connect(address).await.expect("connect bridge");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: bridge\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write request");

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("read response");
    let response = String::from_utf8(response).expect("utf8 response");
    let status = response
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("status code");
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.trim())
        .filter(|b| !b.is_empty())
        .and_then(|b| serde_json::from_str::<Value>(b).ok())
        .unwrap_or(Value::Null);
    (status, body)
}

#[cfg(unix)]
fn connect_hermes_bridge(bridge: &HermesGatewayBridge) -> BridgeTestStream {
    BridgeTestStream::connect(bridge.endpoint()).expect("connect Unix Hermes bridge")
}

#[cfg(windows)]
fn connect_hermes_bridge(bridge: &HermesGatewayBridge) -> BridgeTestStream {
    let address = bridge
        .endpoint()
        .strip_prefix("tcp://")
        .expect("Windows Hermes bridge endpoint must be loopback TCP");
    BridgeTestStream::connect(address).expect("connect TCP Hermes bridge")
}

async fn wait_for_events(port: &RecordingHookPort, required: &[&str]) -> Vec<HarnessHookRecord> {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let records = port.snapshot();
            if required
                .iter()
                .all(|needle| records.iter().any(|r| r.event == *needle))
            {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for events {:?}; observed {:?}",
            required,
            port.snapshot()
                .iter()
                .map(|r| r.event.as_str())
                .collect::<Vec<_>>()
        )
    })
}

#[tokio::test]
async fn opencode_plugin_bridge_records_body_free_lifecycle_events_and_skips_text_deltas() {
    let sink = Arc::new(CaptureSink::default());
    let hook_port = RecordingHookPort::new();
    let bridge = OpenCodePluginBridge::start(
        SessionId("s_oc_hooks".into()),
        sink.clone(),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(5),
        },
    )
    .await
    .unwrap()
    .with_hook_record_port(hook_port.clone());

    assert!(bridge.bind_child_root("ses_oc_root_1"));
    // Repeated identical bind is idempotent and must not emit a duplicate `session.bound`.
    assert!(bridge.bind_child_root("ses_oc_root_1"));

    // Status transitions emit on change only; duplicate identical status is suppressed.
    assert_eq!(
        opencode_http_json(&bridge, "POST", "/status", Some(json!({"busy": true})))
            .await
            .0,
        204
    );
    assert_eq!(
        opencode_http_json(&bridge, "POST", "/status", Some(json!({"busy": true})))
            .await
            .0,
        204
    );
    assert_eq!(
        opencode_http_json(&bridge, "POST", "/status", Some(json!({"busy": false})))
            .await
            .0,
        204
    );

    // Turn 1: full lifecycle (bind -> accepted -> streaming deltas skipped -> tool_call -> turn_end -> complete).
    let input = bridge.input();
    let turn1_handle =
        tokio::spawn(async move { input.send_turn("SECRET_OPENCODE_PROMPT_SENTINEL_111").await });
    let (status, turn1) = opencode_http_json(&bridge, "GET", "/turn/next", None).await;
    assert_eq!(status, 200);
    let turn1_id = turn1["id"].as_str().expect("turn1 id").to_string();

    assert_eq!(
        opencode_http_json(
            &bridge,
            "POST",
            &format!("/turn/{turn1_id}/bind"),
            Some(json!({"sessionID": "ses_oc_root_1", "messageID": "msg_oc_1"})),
        )
        .await
        .0,
        204
    );
    assert_eq!(
        opencode_http_json(
            &bridge,
            "POST",
            &format!("/turn/{turn1_id}/accepted"),
            Some(json!({
                "sessionID": "ses_oc_root_1",
                "messageID": "msg_oc_1",
                "text": "SECRET_OPENCODE_PROMPT_SENTINEL_111",
            })),
        )
        .await
        .0,
        200
    );

    // Streaming text/thinking/user_input deltas must NOT produce hook records.
    for (kind, secret) in [
        ("text", "SECRET_OPENCODE_REPLY_SENTINEL_222"),
        ("thinking", "SECRET_OPENCODE_THINKING_SENTINEL_333"),
        ("user_input", "SECRET_OPENCODE_USER_SENTINEL_444"),
    ] {
        assert_eq!(
            opencode_http_json(
                &bridge,
                "POST",
                "/event",
                Some(json!({"kind": kind, "data": {"text": secret}})),
            )
            .await
            .0,
            204
        );
    }

    // Coarse tool_call and turn_end events produce strictly body-free hook records.
    assert_eq!(
        opencode_http_json(
            &bridge,
            "POST",
            "/event",
            Some(json!({
                "kind": "tool_call",
                "data": {
                    "id": "call_oc_1",
                    "tool": "bash",
                    "title": "SECRET_OPENCODE_TOOL_TITLE_500",
                    "status": "completed",
                    "input": {"cmd": "SECRET_OPENCODE_TOOL_INPUT_555"},
                    "content": "SECRET_OPENCODE_TOOL_OUTPUT_666"
                }
            })),
        )
        .await
        .0,
        204
    );
    assert_eq!(
        opencode_http_json(
            &bridge,
            "POST",
            "/event",
            Some(json!({"kind": "turn_end", "data": {}})),
        )
        .await
        .0,
        204
    );
    assert_eq!(
        opencode_http_json(
            &bridge,
            "POST",
            &format!("/turn/{turn1_id}/complete"),
            Some(json!({})),
        )
        .await
        .0,
        204
    );
    turn1_handle
        .await
        .unwrap()
        .expect("turn 1 should complete cleanly");

    // Turn 2: error path records `turn.error` with zero error/provider bodies.
    let input2 = bridge.input();
    let turn2_handle =
        tokio::spawn(async move { input2.send_turn("SECRET_OPENCODE_PROMPT_ERR_700").await });
    let (status, turn2) = opencode_http_json(&bridge, "GET", "/turn/next", None).await;
    assert_eq!(status, 200);
    let turn2_id = turn2["id"].as_str().expect("turn2 id").to_string();
    assert_eq!(
        opencode_http_json(
            &bridge,
            "POST",
            &format!("/turn/{turn2_id}/error"),
            Some(json!({
                "error": "SECRET_OPENCODE_ERROR_777",
                "providerError": {"reason": "rate_limit", "token": "SECRET_OPENCODE_PROVIDER_888"}
            })),
        )
        .await
        .0,
        204
    );
    assert!(turn2_handle.await.unwrap().is_err());

    let records = wait_for_events(
        &hook_port,
        &[
            "session.bound",
            "session.status",
            "turn.bound",
            "turn.accepted",
            "tool.call",
            "turn.end",
            "turn.completed",
            "turn.error",
        ],
    )
    .await;

    let status_count = records
        .iter()
        .filter(|r| r.event == "session.status")
        .count();
    assert_eq!(
        status_count, 2,
        "duplicate identical /status pings must not emit extra records"
    );
    let bound_count = records
        .iter()
        .filter(|r| r.event == "session.bound")
        .count();
    assert_eq!(
        bound_count, 1,
        "idempotent bind_child_root must emit session.bound once"
    );

    let tool_rec = records
        .iter()
        .find(|r| r.event == "tool.call")
        .expect("tool.call record");
    assert_eq!(tool_rec.payload["tool"], "bash");
    assert_eq!(tool_rec.payload["toolCallId"], "call_oc_1");
    assert_eq!(tool_rec.payload["status"], "completed");
    assert_eq!(tool_rec.payload["nativeSessionId"], "ses_oc_root_1");

    let err_rec = records
        .iter()
        .find(|r| r.event == "turn.error")
        .expect("turn.error record");
    assert_eq!(err_rec.payload["hasProviderError"], true);

    let mut occurrence_ids = HashSet::new();
    for rec in &records {
        assert_eq!(rec.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(rec.harness, "opencode");
        assert_eq!(rec.mode, HarnessMode::Headed);
        assert_eq!(rec.kind, HookKind::Listener);
        assert_eq!(rec.acp_mapping, AcpMapping::SessionUpdate);
        assert!(
            occurrence_ids.insert(rec.occurrence_id.clone()),
            "duplicate occurrence_id: {}",
            rec.occurrence_id
        );
    }

    let all_json = serde_json::to_string(&records).unwrap();
    assert!(
        !all_json.contains("SECRET_OPENCODE_"),
        "OpenCode hook records must stay strictly body-free: {all_json}"
    );
}

#[tokio::test]
async fn opencode_plugin_bridge_never_stalls_on_failing_or_hung_hook_record_port() {
    let sink = Arc::new(CaptureSink::default());
    let hung_port = FaultHookPort::new(FaultBehavior::Hang);
    let bridge = OpenCodePluginBridge::start(
        SessionId("s_oc_hung".into()),
        sink.clone(),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(5),
        },
    )
    .await
    .unwrap()
    .with_hook_record_port(hung_port.clone())
    .with_hook_record_timeout(Duration::from_millis(60));

    let (status, _) = tokio::time::timeout(
        Duration::from_secs(2),
        opencode_http_json(
            &bridge,
            "POST",
            "/event",
            Some(json!({
                "kind": "tool_call",
                "data": {"id": "tc_1", "tool": "read", "status": "completed"}
            })),
        ),
    )
    .await
    .expect("hung HookRecordPort must be bounded and never stall HTTP /event");
    assert_eq!(status, 204);
    assert!(
        hung_port.dropped.load(Ordering::SeqCst),
        "hung append_record future must be dropped on timeout"
    );
    assert!(
        sink.events.lock().unwrap().iter().any(|ev| matches!(
            ev,
            WsEvent::AgentUpdate {
                kind: AgentUpdateKind::ToolCall,
                ..
            }
        )),
        "EventSink must still receive the live tool_call update after bounded hook timeout"
    );

    // Failing HookRecordPort is also non-fatal.
    let fail_sink = Arc::new(CaptureSink::default());
    let fail_port = FaultHookPort::new(FaultBehavior::Fail);
    let fail_bridge = OpenCodePluginBridge::start(
        SessionId("s_oc_fail".into()),
        fail_sink,
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap()
    .with_hook_record_port(fail_port.clone());
    assert_eq!(
        opencode_http_json(&fail_bridge, "POST", "/status", Some(json!({"busy": true})))
            .await
            .0,
        204
    );
    assert_eq!(fail_port.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn opencode_plugin_bridge_restart_mints_distinct_occurrence_ids() {
    let hook_port = RecordingHookPort::new();
    let bridge1 = OpenCodePluginBridge::start(
        SessionId("s_oc_restart".into()),
        Arc::new(CaptureSink::default()),
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap()
    .with_hook_record_port(hook_port.clone());
    assert_eq!(
        opencode_http_json(&bridge1, "POST", "/status", Some(json!({"busy": true})))
            .await
            .0,
        204
    );
    drop(bridge1);

    let bridge2 = OpenCodePluginBridge::start(
        SessionId("s_oc_restart".into()),
        Arc::new(CaptureSink::default()),
        OpenCodePluginBridgeOptions::default(),
    )
    .await
    .unwrap()
    .with_hook_record_port(hook_port.clone());
    assert_eq!(
        opencode_http_json(&bridge2, "POST", "/status", Some(json!({"busy": true})))
            .await
            .0,
        204
    );

    let records = hook_port.snapshot();
    assert_eq!(records.len(), 2);
    assert_ne!(
        records[0].occurrence_id, records[1].occurrence_id,
        "restarted OpenCode bridges for the same session must mint distinct occurrence_ids"
    );
}

struct TestHermesModelCapture {
    profile: nexus_contracts::model_report::ModelProfileIdentity,
    closed: AtomicBool,
    root: Mutex<Option<String>>,
}

impl nexus_contracts::model_report::ModelObservationSink for TestHermesModelCapture {
    fn accepts_profile(
        &self,
        profile: &nexus_contracts::model_report::ModelProfileIdentity,
    ) -> bool {
        !self.closed.load(Ordering::SeqCst) && self.profile.matches(profile)
    }

    fn bind_native_root(&self, root: &str) -> bool {
        if self.closed.load(Ordering::SeqCst) {
            return false;
        }
        let mut current = self.root.lock().unwrap();
        if current.as_deref().is_some_and(|old| old != root) {
            return false;
        }
        *current = Some(root.to_string());
        true
    }

    fn observe(&self, update: nexus_contracts::model_report::NativeModelUpdate) -> bool {
        !self.closed.load(Ordering::SeqCst)
            && self.root.lock().unwrap().as_deref() == Some(update.native_session_id.as_str())
    }

    fn revoke(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    fn observe_telemetry(&self, update: nexus_contracts::telemetry::NativeTelemetryUpdate) -> bool {
        !self.closed.load(Ordering::SeqCst)
            && self.root.lock().unwrap().as_deref() == Some(update.native_session_id())
    }
}

fn hermes_test_model_capture() -> (
    Arc<TestHermesModelCapture>,
    nexus_agent::adapter::NativeModelReporting,
) {
    let profile = nexus_agent::adapter::hermes::native::model_profile();
    let sink = Arc::new(TestHermesModelCapture {
        profile: profile.identity().clone(),
        closed: AtomicBool::new(false),
        root: Mutex::new(None),
    });
    let reporting = profile.capture(sink.clone()).unwrap();
    (sink, reporting)
}

#[tokio::test(flavor = "multi_thread")]
async fn hermes_gateway_bridge_records_body_free_lifecycle_events_and_skips_text_deltas() {
    let dir = tempdir().unwrap();
    let sink = Arc::new(CaptureSink::default());
    let hook_port = RecordingHookPort::new();
    let (_model_sink, reporting) = hermes_test_model_capture();
    let bridge = HermesGatewayBridge::start_observed(
        SessionId("s_hermes_hooks".into()),
        dir.path().join("bridge.sock"),
        "hermes-tok".into(),
        sink.clone(),
        Bell::new(),
        reporting,
    )
    .unwrap();
    bridge.attach_hook_record_port(hook_port.clone());

    let mut plugin = connect_hermes_bridge(&bridge);
    plugin
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut reader = BufReader::new(plugin.try_clone().unwrap());

    writeln!(
        plugin,
        "{}",
        json!({"t": "subscribe", "token": "hermes-tok"})
    )
    .unwrap();
    writeln!(
        plugin,
        "{}",
        json!({
            "t": "model_binding",
            "token": "hermes-tok",
            "sessionId": "hermes_root_1"
        })
    )
    .unwrap();

    // Native HOOK.yaml `agent:start` frame (on a separate hook socket connection, like model_hook.py).
    {
        let mut hook_sock = connect_hermes_bridge(&bridge);
        hook_sock
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        writeln!(
            hook_sock,
            "{}",
            json!({
                "t": "model_source",
                "token": "hermes-tok",
                "sequence": 1,
                "event": "agent:start",
                "context": {
                    "platform": "nexus",
                    "user_id": "nexus",
                    "chat_id": "nexus",
                    "thread_id": "",
                    "chat_type": "dm",
                    "session_id": "hermes_root_1"
                },
                "row": {
                    "id": "hermes_root_1",
                    "model": "SECRET_HERMES_ROW_111",
                    "model_config": "{\"api_key\":\"SECRET_HERMES_KEY_222\"}"
                }
            })
        )
        .unwrap();
        let mut reply = String::new();
        let _ = BufReader::new(hook_sock).read_line(&mut reply);
    }

    // Drive one rendered turn over the gateway bridge.
    let send_bridge = bridge.clone();
    let send_task = tokio::spawn(async move {
        send_bridge
            .send_rendered_turn("SECRET_HERMES_PROMPT_333")
            .await
    });
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let incoming: Value = serde_json::from_str(&line).expect("incoming frame");
    let turn_id = incoming["id"].as_str().expect("incoming turn id");

    writeln!(
        plugin,
        "{}",
        json!({
            "t": "processing_started",
            "token": "hermes-tok",
            "id": turn_id,
            "text": "SECRET_HERMES_PROMPT_333"
        })
    )
    .unwrap();
    send_task
        .await
        .unwrap()
        .expect("send_rendered_turn settles on processing_started");

    // Streaming text/thinking updates must NOT produce hook records.
    for (kind, secret) in [
        ("text", "SECRET_HERMES_TEXT_444"),
        ("thinking", "SECRET_HERMES_THINKING_555"),
    ] {
        writeln!(
            plugin,
            "{}",
            json!({
                "t": "agent_update",
                "token": "hermes-tok",
                "kind": kind,
                "data": {"text": secret}
            })
        )
        .unwrap();
    }

    // Coarse tool_call, turn_end, and delivered frames.
    writeln!(
        plugin,
        "{}",
        json!({
            "t": "agent_update",
            "token": "hermes-tok",
            "kind": "tool_call",
            "data": {
                "id": "tc_hermes_1",
                "tool": "shell",
                "title": "SECRET_HERMES_TOOL_TITLE_600",
                "status": "completed",
                "input": {"cmd": "SECRET_HERMES_TOOL_IN_666"},
                "content": "SECRET_HERMES_TOOL_OUT_777"
            }
        })
    )
    .unwrap();
    writeln!(
        plugin,
        "{}",
        json!({
            "t": "agent_update",
            "token": "hermes-tok",
            "kind": "turn_end",
            "data": {"reason": "SECRET_HERMES_TURN_END_888"}
        })
    )
    .unwrap();
    writeln!(
        plugin,
        "{}",
        json!({
            "t": "delivered",
            "token": "hermes-tok",
            "id": turn_id
        })
    )
    .unwrap();

    // Native HOOK.yaml `agent:end` and `source_closed` frames.
    for (seq, event_name) in [(2u64, "agent:end"), (3u64, "source_closed")] {
        let mut hook_sock = connect_hermes_bridge(&bridge);
        hook_sock
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        writeln!(
            hook_sock,
            "{}",
            json!({
                "t": "model_source",
                "token": "hermes-tok",
                "sequence": seq,
                "event": event_name,
                "context": {
                    "platform": "nexus",
                    "user_id": "nexus",
                    "chat_id": "nexus",
                    "thread_id": "",
                    "chat_type": "dm",
                    "session_id": "hermes_root_1"
                },
                "row": null
            })
        )
        .unwrap();
        let mut reply = String::new();
        let _ = BufReader::new(hook_sock).read_line(&mut reply);
    }

    let records = wait_for_events(
        &hook_port,
        &[
            "gateway.subscribed",
            "agent:start",
            "turn.processing_started",
            "tool.call",
            "turn.end",
            "turn.delivered",
            "agent:end",
            "source_closed",
        ],
    )
    .await;

    assert_eq!(
        records.len(),
        8,
        "text/thinking deltas must not produce hook records; observed: {records:?}"
    );
    let tool_rec = records
        .iter()
        .find(|r| r.event == "tool.call")
        .expect("hermes tool.call record");
    assert_eq!(tool_rec.payload["tool"], "shell");
    assert_eq!(tool_rec.payload["toolCallId"], "tc_hermes_1");
    assert_eq!(tool_rec.payload["status"], "completed");

    let mut occurrence_ids = HashSet::new();
    for rec in &records {
        assert_eq!(rec.schema_version, HOOK_CONTRACT_SCHEMA_VERSION);
        assert_eq!(rec.harness, "hermes");
        assert_eq!(rec.mode, HarnessMode::Headed);
        assert_eq!(rec.kind, HookKind::Listener);
        assert_eq!(rec.acp_mapping, AcpMapping::SessionUpdate);
        assert!(
            occurrence_ids.insert(rec.occurrence_id.clone()),
            "duplicate occurrence_id: {}",
            rec.occurrence_id
        );
    }

    let all_json = serde_json::to_string(&records).unwrap();
    assert!(
        !all_json.contains("SECRET_HERMES_"),
        "Hermes hook records must stay strictly body-free: {all_json}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hermes_gateway_bridge_never_stalls_on_hung_hook_record_port() {
    let dir = tempdir().unwrap();
    let sink = Arc::new(CaptureSink::default());
    let hung_port = FaultHookPort::new(FaultBehavior::Hang);
    let bridge = HermesGatewayBridge::start(
        SessionId("s_hermes_hung".into()),
        dir.path().join("bridge.sock"),
        "hung-tok".into(),
        sink.clone(),
        Bell::new(),
    )
    .unwrap();
    bridge.attach_hook_record_port(hung_port.clone());
    bridge.set_hook_record_timeout(Duration::from_millis(60));

    let mut plugin = connect_hermes_bridge(&bridge);
    writeln!(plugin, "{}", json!({"t": "subscribe", "token": "hung-tok"})).unwrap();
    writeln!(
        plugin,
        "{}",
        json!({
            "t": "agent_update",
            "token": "hung-tok",
            "kind": "tool_call",
            "data": {"id": "tc_hung", "tool": "shell", "status": "completed"}
        })
    )
    .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let received = sink.events.lock().unwrap().iter().any(|ev| {
                matches!(
                    ev,
                    WsEvent::AgentUpdate {
                        kind: AgentUpdateKind::ToolCall,
                        ..
                    }
                )
            });
            if received && hung_port.dropped.load(Ordering::SeqCst) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("hung HookRecordPort must time out promptly without stalling Hermes gateway relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn hermes_gateway_bridge_restart_mints_distinct_occurrence_ids() {
    let dir = tempdir().unwrap();
    let hook_port = RecordingHookPort::new();

    for idx in 1..=2 {
        let bridge = HermesGatewayBridge::start(
            SessionId("s_hermes_restart".into()),
            dir.path().join(format!("bridge_{idx}.sock")),
            "tok".into(),
            Arc::new(CaptureSink::default()),
            Bell::new(),
        )
        .unwrap();
        bridge.attach_hook_record_port(hook_port.clone());
        let mut plugin = connect_hermes_bridge(&bridge);
        writeln!(plugin, "{}", json!({"t": "subscribe", "token": "tok"})).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while hook_port.snapshot().len() < idx {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("subscribe hook record expected");
    }

    let records = hook_port.snapshot();
    assert_eq!(records.len(), 2);
    assert_ne!(
        records[0].occurrence_id, records[1].occurrence_id,
        "restarted Hermes bridges for the same session must mint distinct occurrence_ids"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hermes_model_source_gates_lifecycle_audit_on_admitted_authority() {
    fn send_model_source(
        bridge: &HermesGatewayBridge,
        token: &str,
        seq: u64,
        event_name: &str,
        root: &str,
    ) -> bool {
        let mut sock = connect_hermes_bridge(bridge);
        sock.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        writeln!(
            sock,
            "{}",
            json!({
                "t": "model_source",
                "token": token,
                "sequence": seq,
                "event": event_name,
                "context": {
                    "platform": "nexus",
                    "user_id": "nexus",
                    "chat_id": "nexus",
                    "thread_id": "",
                    "chat_type": "dm",
                    "session_id": root
                },
                "row": {
                    "id": root,
                    "model": "hermes-model",
                    "parent_session_id": null,
                    "model_config": "{}"
                }
            })
        )
        .unwrap();
        let mut reply = String::new();
        BufReader::new(sock).read_line(&mut reply).unwrap();
        serde_json::from_str::<Value>(reply.trim())
            .ok()
            .and_then(|v| v["accepted"].as_bool())
            .unwrap_or(false)
    }

    let dir = tempdir().unwrap();

    // 1. No-capture negative: unobserved bridge rejects model_source and records ZERO lifecycle
    //    audit events for it.
    let no_cap_port = RecordingHookPort::new();
    let no_cap_bridge = HermesGatewayBridge::start(
        SessionId("s_hermes_no_cap".into()),
        dir.path().join("no_cap.sock"),
        "tok-nc".into(),
        Arc::new(CaptureSink::default()),
        Bell::new(),
    )
    .unwrap();
    no_cap_bridge.attach_hook_record_port(no_cap_port.clone());
    assert!(!send_model_source(
        &no_cap_bridge,
        "tok-nc",
        1,
        "agent:start",
        "root_1"
    ));
    assert!(
        no_cap_bridge
            .drain_hook_records(Duration::from_secs(1))
            .await
    );
    assert!(
        no_cap_port.snapshot().is_empty(),
        "rejected model_source on unobserved bridge must emit zero lifecycle audit records"
    );

    // 2. Observed bridge: admitted root records `agent:start`, and revoked sink rejects
    //    `agent:end` with zero audit record.
    let obs_port = RecordingHookPort::new();
    let (model_sink, reporting) = hermes_test_model_capture();
    let obs_bridge = HermesGatewayBridge::start_observed(
        SessionId("s_hermes_obs".into()),
        dir.path().join("obs.sock"),
        "tok-obs".into(),
        Arc::new(CaptureSink::default()),
        Bell::new(),
        reporting,
    )
    .unwrap();
    obs_bridge.attach_hook_record_port(obs_port.clone());

    let mut plugin = connect_hermes_bridge(&obs_bridge);
    writeln!(plugin, "{}", json!({"t": "subscribe", "token": "tok-obs"})).unwrap();
    writeln!(
        plugin,
        "{}",
        json!({"t": "model_binding", "token": "tok-obs", "sessionId": "hermes_root_ok"})
    )
    .unwrap();
    let _ = wait_for_events(&obs_port, &["gateway.subscribed"]).await;

    // Admitted root positive: accepted -> `agent:start` audit record persisted.
    assert!(send_model_source(
        &obs_bridge,
        "tok-obs",
        1,
        "agent:start",
        "hermes_root_ok"
    ));
    let _ = wait_for_events(&obs_port, &["gateway.subscribed", "agent:start"]).await;

    // Revoked sink negative: rejected -> no `agent:end` audit record.
    model_sink.closed.store(true, Ordering::SeqCst);
    assert!(!send_model_source(
        &obs_bridge,
        "tok-obs",
        2,
        "agent:end",
        "hermes_root_ok"
    ));
    assert!(obs_bridge.drain_hook_records(Duration::from_secs(1)).await);

    let events: Vec<String> = obs_port.snapshot().into_iter().map(|r| r.event).collect();
    assert_eq!(
        events,
        vec!["gateway.subscribed".to_string(), "agent:start".to_string()],
        "only admitted model_source frames may emit lifecycle audit records"
    );

    // 3. Foreign-root negative: observed bridge bound to `hermes_root_ok` rejects a foreign root
    //    and records ZERO `agent:end` audit event for it.
    let foreign_port = RecordingHookPort::new();
    let (_foreign_sink, foreign_reporting) = hermes_test_model_capture();
    let foreign_bridge = HermesGatewayBridge::start_observed(
        SessionId("s_hermes_foreign".into()),
        dir.path().join("foreign.sock"),
        "tok-foreign".into(),
        Arc::new(CaptureSink::default()),
        Bell::new(),
        foreign_reporting,
    )
    .unwrap();
    foreign_bridge.attach_hook_record_port(foreign_port.clone());
    assert!(send_model_source(
        &foreign_bridge,
        "tok-foreign",
        1,
        "agent:start",
        "hermes_root_ok"
    ));
    let _ = wait_for_events(&foreign_port, &["agent:start"]).await;
    assert!(!send_model_source(
        &foreign_bridge,
        "tok-foreign",
        2,
        "agent:end",
        "foreign_root_999"
    ));
    assert!(
        foreign_bridge
            .drain_hook_records(Duration::from_secs(1))
            .await
    );
    let foreign_events: Vec<String> = foreign_port
        .snapshot()
        .into_iter()
        .map(|r| r.event)
        .collect();
    assert_eq!(
        foreign_events,
        vec!["agent:start".to_string()],
        "foreign-root model_source must be rejected without emitting lifecycle audit"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn hook_decision_broker_append_record_offloads_blocking_io_and_honors_timeout() {
    use nexus::daemon::hook_decisions::HookDecisionBroker;
    use std::sync::mpsc as std_mpsc;

    let dir = tempdir().unwrap();
    let broker = HookDecisionBroker::open(dir.path()).unwrap();

    // Hold the broker's synchronous `io_lock` on a background OS thread to model a blocked
    // filesystem/mutex append.
    let (locked_tx, locked_rx) = std_mpsc::channel();
    let (release_tx, release_rx) = std_mpsc::channel();
    let broker_for_thread = broker.clone();
    let holder = std::thread::spawn(move || {
        let _guard = broker_for_thread.lock_io_for_test();
        let _ = locked_tx.send(());
        let _ = release_rx.recv();
    });
    locked_rx.recv().unwrap();

    let rec = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: "occ_blocked_1".into(),
        harness: "hermes".into(),
        mode: HarnessMode::Headed,
        kind: HookKind::Listener,
        event: "tool.call".into(),
        session_id: "s_block".into(),
        runtime_id: "s_block".into(),
        recorded_at_ms: 1,
        acp_mapping: AcpMapping::None,
        payload: json!({"tool": "shell"}),
    };

    // Sibling async task on this single-threaded runtime must keep making progress while the
    // blocking append is held on the blocking pool.
    let sibling_done = Arc::new(AtomicBool::new(false));
    let sibling_flag = sibling_done.clone();
    let sibling = tokio::spawn(async move {
        tokio::task::yield_now().await;
        sibling_flag.store(true, Ordering::SeqCst);
    });

    let started = std::time::Instant::now();
    let timed = tokio::time::timeout(Duration::from_millis(60), broker.append_record(rec)).await;
    assert!(
        timed.is_err(),
        "tokio::time::timeout must expire promptly even while broker io_lock is held"
    );
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "timeout was stalled by synchronous io_lock on the async worker: {:?}",
        started.elapsed()
    );
    sibling.await.unwrap();
    assert!(
        sibling_done.load(Ordering::SeqCst),
        "sibling async task must make progress while append_record is blocked on io_lock"
    );

    let _ = release_tx.send(());
    holder.join().unwrap();

    // Once io_lock is released, subsequent appends succeed cleanly.
    let ok_rec = HarnessHookRecord {
        schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
        occurrence_id: "occ_after_release".into(),
        harness: "hermes".into(),
        mode: HarnessMode::Headed,
        kind: HookKind::Listener,
        event: "turn.end".into(),
        session_id: "s_block".into(),
        runtime_id: "s_block".into(),
        recorded_at_ms: 2,
        acp_mapping: AcpMapping::None,
        payload: json!({}),
    };
    broker
        .append_record(ok_rec)
        .await
        .expect("append_record must succeed after io_lock release");
}

#[tokio::test(flavor = "multi_thread")]
async fn hermes_gateway_hook_worker_preserves_fifo_order_bounds_saturation_and_drains_on_teardown()
{
    struct GatedOrderHookPort {
        first_entered: tokio::sync::Notify,
        first_entered_flag: AtomicBool,
        release_first: tokio::sync::Notify,
        released: AtomicBool,
        seq: AtomicU64,
        records: Mutex<Vec<HarnessHookRecord>>,
    }

    #[async_trait]
    impl HookRecordPort for GatedOrderHookPort {
        async fn append_record(
            &self,
            record: HarnessHookRecord,
        ) -> Result<RecordReceipt, HookPortError> {
            let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
            if seq == 1 && !self.released.load(Ordering::SeqCst) {
                self.first_entered_flag.store(true, Ordering::SeqCst);
                self.first_entered.notify_waiters();
                while !self.released.load(Ordering::SeqCst) {
                    self.release_first.notified().await;
                }
            }
            let occurrence_id = record.occurrence_id.clone();
            self.records.lock().unwrap().push(record);
            Ok(RecordReceipt {
                sequence: seq,
                occurrence_id,
            })
        }
    }

    let dir = tempdir().unwrap();
    let sink = Arc::new(CaptureSink::default());
    let gated_port = Arc::new(GatedOrderHookPort {
        first_entered: tokio::sync::Notify::new(),
        first_entered_flag: AtomicBool::new(false),
        release_first: tokio::sync::Notify::new(),
        released: AtomicBool::new(false),
        seq: AtomicU64::new(0),
        records: Mutex::new(Vec::new()),
    });

    let bridge = HermesGatewayBridge::start(
        SessionId("s_hermes_fifo".into()),
        dir.path().join("fifo.sock"),
        "tok-fifo".into(),
        sink.clone(),
        Bell::new(),
    )
    .unwrap();
    bridge.set_hook_record_queue_capacity(2);
    bridge.attach_hook_record_port(gated_port.clone());

    let mut plugin = connect_hermes_bridge(&bridge);
    writeln!(plugin, "{}", json!({"t": "subscribe", "token": "tok-fifo"})).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !gated_port.first_entered_flag.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("first record (gateway.subscribed) should park inside FIFO audit worker");

    // While the audit worker is parked on record #1, send ToolCall -> Text -> TurnEnd plus extra
    // ToolCalls to saturate the 2-slot audit queue. Live events must arrive in strict wire FIFO
    // order without stalling on audit persistence, and excess audit events must increment dropped.
    writeln!(
        plugin,
        "{}",
        json!({"t": "agent_update", "token": "tok-fifo", "kind": "tool_call", "data": {"id": "tc1", "tool": "shell", "status": "completed"}})
    )
    .unwrap();
    writeln!(
        plugin,
        "{}",
        json!({"t": "agent_update", "token": "tok-fifo", "kind": "text", "data": {"text": "hello"}})
    )
    .unwrap();
    writeln!(
        plugin,
        "{}",
        json!({"t": "agent_update", "token": "tok-fifo", "kind": "turn_end", "data": {}})
    )
    .unwrap();
    for extra in 2..=5 {
        writeln!(
            plugin,
            "{}",
            json!({"t": "agent_update", "token": "tok-fifo", "kind": "tool_call", "data": {"id": format!("tc{extra}"), "tool": "shell", "status": "completed"}})
        )
        .unwrap();
    }

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if sink.events.lock().unwrap().len() >= 7 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("live agent_update events must relay promptly despite blocked audit worker");

    let live_kinds: Vec<AgentUpdateKind> = sink
        .events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|ev| match ev {
            WsEvent::AgentUpdate { kind, .. } => Some(*kind),
            _ => None,
        })
        .take(3)
        .collect();
    assert_eq!(
        live_kinds,
        vec![
            AgentUpdateKind::ToolCall,
            AgentUpdateKind::Text,
            AgentUpdateKind::TurnEnd,
        ],
        "Text must never overtake a preceding ToolCall when audit persistence is delayed"
    );
    assert!(
        bridge.dropped_hook_records() > 0,
        "saturating the 2-slot observational queue must record explicit drops"
    );

    // Release the parked first record and drain cleanly on teardown: queued records persist in
    // strict FIFO order (`gateway.subscribed` -> `tool.call` -> `turn.end`).
    gated_port.released.store(true, Ordering::SeqCst);
    gated_port.release_first.notify_waiters();
    assert!(
        bridge.drain_hook_records(Duration::from_secs(2)).await,
        "teardown drain should complete cleanly once persistence unblocks"
    );

    let persisted_events: Vec<String> = gated_port
        .records
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.event.clone())
        .collect();
    assert_eq!(
        persisted_events,
        vec![
            "gateway.subscribed".to_string(),
            "tool.call".to_string(),
            "turn.end".to_string(),
        ],
        "bounded FIFO worker must preserve arrival order without racing spawns"
    );
}
