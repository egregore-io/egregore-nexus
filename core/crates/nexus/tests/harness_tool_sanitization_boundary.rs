//! End-to-end JS -> Python wire-boundary verification across all four harnesses
//! (Antigravity, Claude, Codex, OpenCode Plugin + Native DB) through the real
//! `gateway_agent_hook` (`WsSink` + authenticated `serve_gateway_stream_connection`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus::daemon::gateway_stream_socket::{
    serve_gateway_stream_connection, write_gateway_client_frame, GatewayStreamClientFrame,
    GatewayStreamPublisher,
};
use nexus::daemon::opencode_plugin_bridge::{OpenCodePluginBridge, OpenCodePluginBridgeOptions};
use nexus::daemon::WsSink;
use nexus_agent::adapter::opencode::native::{
    translate_event_row, OpenCodeEventRow, OpenCodeForwardState,
};
use nexus_contracts::processing::{
    ProcessingBinding, ProcessingDocument, ProcessingEvent, ProcessingProtocol, ProcessingRequest,
};
use nexus_contracts::{AgentUpdateKind, EventSink, GatewayHookCapabilities, SessionId, WsEvent};
use nexus_harness_antigravity::native::codec as antigravity_codec;
use nexus_harness_antigravity::native::transcript::AntigravityToolUpdate;
use nexus_harness_claude::native::codec as claude_codec;
use nexus_harness_claude::native::transcript::ClaudeToolUpdate;
use nexus_harness_codex::app_server::{method as codex_method, translate_codex};
use nexus_store::repos::{AgentRuntimes, Agents, NewAgent, NewAgentRuntime, NewSession, Sessions};
use nexus_store::Store;
use serde_json::{json, Map, Value};
use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;

const SESSION: &str = "s_tool_sanitize_boundary";
const AGENT: &str = "a_tool_sanitize_boundary";
const MAX_FIELD_BYTES: usize = 8 * 1024;
const OMITTED: &str = "[omitted]";
const MAX_PORTABLE_INT: u64 = 9_007_199_254_740_991;

// Exact constants from `nexus_pact_recorder/{protocol.py,pipeline_codec.py,hook_codec.py}`.
const PYTHON_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
const PYTHON_SMALL_RECORD_BYTES: usize = 512 * 1024;
const PYTHON_CHUNK_BYTES: usize = 256 * 1024;
const PYTHON_MAX_RECORD_BYTES: usize = 1024 * 1024;
const PYTHON_MAX_DEPTH: usize = 64;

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

impl CaptureSink {
    fn events(&self) -> Vec<WsEvent> {
        self.events.lock().unwrap().clone()
    }
}

async fn post_raw_json(base_url: &str, path: &str, token: &str, body: &str) -> (u16, String) {
    let addr = base_url.strip_prefix("http://").expect("http loopback url");
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let text = String::from_utf8_lossy(&resp).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("HTTP status code");
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

/// Exact Python `json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True,
/// separators=(",", ":")).encode() + b"\n"` serializer (mirrors `nexus_pact_recorder/protocol.py`).
fn python_encode_response(value: &Value) -> Vec<u8> {
    let mut out = String::new();
    write_python_ascii_json(value, &mut out);
    out.push('\n');
    out.into_bytes()
}

fn write_python_ascii_json(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(s) => write_python_ascii_str(s, out),
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_python_ascii_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (idx, key) in keys.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_python_ascii_str(key, out);
                out.push(':');
                write_python_ascii_json(&map[*key], out);
            }
            out.push('}');
        }
    }
}

fn write_python_ascii_str(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        let code = ch as u32;
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ if code < 0x20 => out.push_str(&format!("\\u{code:04x}")),
            _ if code <= 0x7E => out.push(ch),
            _ if code <= 0xFFFF => out.push_str(&format!("\\u{code:04x}")),
            _ => {
                // Python json.dumps(ensure_ascii=True) encodes astral code points as UTF-16
                // surrogate pairs (\ud8xx\udcxx = 12 ASCII bytes for 4 UTF-8 bytes = 3x bloat).
                let mut pair = [0u16; 2];
                let units = ch.encode_utf16(&mut pair);
                for unit in units {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
        }
    }
    out.push('"');
}

fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(items) => items.iter().map(|v| 1 + json_depth(v)).max().unwrap_or(0),
        Value::Object(map) => map.values().map(|v| 1 + json_depth(v)).max().unwrap_or(0),
        _ => 0,
    }
}

fn assert_portable_json(value: &Value, depth: usize, label: &str) {
    assert!(
        depth <= PYTHON_MAX_DEPTH,
        "{label}: depth {depth} exceeds Python/JS limit {PYTHON_MAX_DEPTH}"
    );
    match value {
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                assert!(u <= MAX_PORTABLE_INT, "{label}: u64 {u} > 2^53 - 1");
            } else if let Some(i) = n.as_i64() {
                assert!(
                    i.unsigned_abs() <= MAX_PORTABLE_INT,
                    "{label}: i64 {i} out of safe range"
                );
            } else if let Some(f) = n.as_f64() {
                assert!(f.is_finite(), "{label}: non-finite float");
                assert!(
                    f.abs() <= MAX_PORTABLE_INT as f64,
                    "{label}: float {f} out of safe range"
                );
                assert!(
                    !(f == 0.0 && f.is_sign_negative()),
                    "{label}: negative zero -0.0"
                );
            }
        }
        Value::Array(items) => {
            for item in items {
                assert_portable_json(item, depth + 1, label);
            }
        }
        Value::Object(map) => {
            for entry in map.values() {
                assert_portable_json(entry, depth + 1, label);
            }
        }
        _ => {}
    }
}

/// Models the exact `nexus_pact_recorder/hook_codec.py::validate_event` + `encode_records` +
/// `hook_storage.py::record` batch encoding checks (including `ensure_ascii=True` expansion AND
/// double-escaped 256 KiB JSON-text chunks!).
fn assert_passes_full_js_and_python_wire_boundary(event: &Value, label: &str) {
    // 1. Core + JS processingAdapter.ts contract validation (`nexus.processing/v1`).
    let doc = &event["document"];
    let data = doc["data"]
        .as_object()
        .unwrap_or_else(|| panic!("{label}: document.data must be a JSON object"));
    let kind: AgentUpdateKind =
        serde_json::from_value(doc["kind"].clone()).expect("valid AgentUpdateKind");
    let req = ProcessingRequest {
        protocol: ProcessingProtocol::V1,
        request_id: event["invocationId"].as_str().unwrap().into(),
        invocation_id: event["invocationId"].as_str().unwrap().into(),
        generation: "nexus-pact-hook-v1".into(),
        event: ProcessingEvent::Output,
        binding: ProcessingBinding {
            agent_id: event["binding"]["agentId"].as_str().unwrap().into(),
            runtime_id: event["binding"]["runtimeId"].as_str().unwrap().into(),
            session_id: event["binding"]["sessionId"].as_str().unwrap().into(),
        },
        document: ProcessingDocument {
            kind,
            data: data.clone(),
            purpose: None,
        },
    };
    req.validate()
        .unwrap_or_else(|e| panic!("{label}: ProcessingRequest::validate failed: {e:?}"));

    // 2. Python `hook_codec.validate_event`: portable + depth <= 64 + encode_response(event) <= 8 MiB.
    assert_portable_json(event, 0, label);
    let event_depth = json_depth(event);
    assert!(
        event_depth <= PYTHON_MAX_DEPTH,
        "{label}: event depth {event_depth} > {PYTHON_MAX_DEPTH}"
    );
    let raw_event_ascii = python_encode_response(event);
    assert!(
        raw_event_ascii.len() <= PYTHON_MAX_FRAME_BYTES,
        "{label}: Python ensure_ascii=True event size {} > {PYTHON_MAX_FRAME_BYTES}",
        raw_event_ascii.len()
    );

    // 3. Python `hook_codec.encode_records` inline vs double-escaped chunked + batch limits.
    let binding = json!({
        "gateway": "http://127.0.0.1:17700",
        "agentId": AGENT,
        "sessionId": SESSION,
    });
    let small = json!({
        "schema": "nexus.recording.hook.v1",
        "kind": "nexus.recording.hook.v1",
        "record_id": "hook_0000000000000000000000000000000000000000000000000000000000000000",
        "payload": {
            "version": 1,
            "binding": binding,
            "generation": "nexus-pact-hook-v1",
            "event": event,
        },
        "content_refs": [],
        "external_refs": [],
        "index_keys": ["nexus-hook:0000000000000000000000000000000000000000000000000000000000000000"],
    });
    let small_bytes = python_encode_response(&small);
    let small_depth = json_depth(&small);
    assert!(
        small_depth <= PYTHON_MAX_DEPTH,
        "{label}: wrapped small record depth {small_depth} > {PYTHON_MAX_DEPTH}"
    );

    // Verify chunked double-escaped path unconditionally too (even when small fits inline!) so we
    // prove double-escaping never breaches per-chunk 1 MiB or batch 8 MiB ceilings.
    let mut chunks = Vec::new();
    for (index, slice) in raw_event_ascii.chunks(PYTHON_CHUNK_BYTES).enumerate() {
        let data_str = std::str::from_utf8(slice).expect("ensure_ascii=True produces pure ASCII");
        let row = json!({
            "schema": "nexus.recording.hook.chunk.v1",
            "kind": "nexus.recording.hook.chunk.v1",
            "record_id": format!("hook_test_{index}"),
            "payload": {
                "version": 1,
                "encoding": "json-text",
                "index": index,
                "data": data_str,
            },
            "content_refs": [],
            "external_refs": [],
            "index_keys": [],
        });
        let row_bytes = python_encode_response(&row);
        assert!(
            row_bytes.len() <= PYTHON_MAX_RECORD_BYTES,
            "{label}: double-escaped chunk {index} size {} > {PYTHON_MAX_RECORD_BYTES}",
            row_bytes.len()
        );
        chunks.push(row);
    }
    let chunk_ids: Vec<Value> = chunks.iter().map(|r| r["record_id"].clone()).collect();
    chunks.push(json!({
        "schema": "nexus.recording.hook.v1",
        "kind": "nexus.recording.hook.v1",
        "record_id": "hook_test",
        "payload": {
            "version": 1,
            "binding": binding,
            "generation": "nexus-pact-hook-v1",
            "encoding": "json-text",
            "byteLength": raw_event_ascii.len(),
            "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
            "chunkIds": chunk_ids,
        },
        "content_refs": [],
        "external_refs": [],
        "index_keys": ["nexus-hook:0000000000000000000000000000000000000000000000000000000000000000"],
    }));
    let chunks_val = Value::Array(chunks);
    let batch = json!({
        "source": "nexus-hook:0000000000000000000000000000000000000000000000000000000000000000",
        "batch_id": "hook_test",
        "expected": {
            "file_identity": "0000000000000000000000000000000000000000000000000000000000000000",
            "generation": 1,
            "branch_id": "main",
            "revision": 0,
        },
        "previous_checkpoint": null,
        "checkpoint": null,
        "records": chunks_val,
    });
    let batch_bytes = python_encode_response(&batch);
    assert!(
        small_bytes.len() <= PYTHON_SMALL_RECORD_BYTES,
        "{label}: sanitized tool_call should stay compact enough for inline small record (got {} bytes > {PYTHON_SMALL_RECORD_BYTES})",
        small_bytes.len()
    );
    assert!(
        batch_bytes.len() <= PYTHON_MAX_FRAME_BYTES,
        "{label}: double-escaped Python batch size {} > {PYTHON_MAX_FRAME_BYTES}",
        batch_bytes.len()
    );
}

fn adversarial_wide_payload(keys: usize) -> Value {
    // Each string is <= 8 KiB UTF-8 (evading a naive per-string-only 8 KiB check) and packed with
    // 4-byte emoji (3x ensure_ascii=True expansion), quotes/backslashes (double-escaped in chunks),
    // and control chars (6x ensure_ascii=True expansion), plus non-portable numbers and depth 80.
    let hostile_str = "😀\"\\\u{0001}".repeat(950);
    assert!(hostile_str.len() <= MAX_FIELD_BYTES);
    let mut deep = json!("leaf");
    for _ in 0..80 {
        deep = json!({ "d": deep });
    }
    let mut map = Map::new();
    map.insert("u64_max".into(), json!(u64::MAX));
    map.insert("i64_min".into(), json!(i64::MIN));
    map.insert("neg_zero".into(), serde_json::from_str("-0.0").unwrap());
    map.insert("deep".into(), deep);
    map.insert(
        "base64_blob".into(),
        Value::String(format!("data:image/png;base64,{}", "A".repeat(256))),
    );
    map.insert(
        "oversized".into(),
        Value::String("Z".repeat(MAX_FIELD_BYTES + 1)),
    );
    for idx in 0..keys {
        map.insert(format!("w_{idx:04}"), Value::String(hostile_str.clone()));
    }
    Value::Object(map)
}

#[tokio::test]
async fn opencode_plugin_event_rejects_non_object_data_with_400() {
    let sink = Arc::new(CaptureSink::default());
    let bridge = OpenCodePluginBridge::start(
        SessionId("s_opencode_non_obj".into()),
        sink.clone(),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(2),
        },
    )
    .await
    .expect("bridge starts");

    for (label, data) in [
        ("null", json!(null)),
        ("array", json!([1, 2, 3])),
        ("string", json!("not an object")),
        ("number", json!(42)),
        ("bool", json!(true)),
    ] {
        let body = json!({ "kind": "tool_call", "data": data }).to_string();
        let (status, _) = post_raw_json(
            bridge.endpoint().base_url(),
            "/event",
            bridge.endpoint().token(),
            &body,
        )
        .await;
        assert_eq!(
            status, 400,
            "POST /event must reject non-object data ({label}) with 400"
        );
    }

    // Missing `data` field defaults to Value::Null, which must also be rejected with 400.
    let (status, _) = post_raw_json(
        bridge.endpoint().base_url(),
        "/event",
        bridge.endpoint().token(),
        r#"{"kind":"tool_call"}"#,
    )
    .await;
    assert_eq!(
        status, 400,
        "POST /event with omitted/null data must return 400"
    );

    assert!(
        sink.events().is_empty(),
        "rejected non-object events must never reach EventSink"
    );
}

#[tokio::test]
async fn opencode_plugin_tool_call_sanitizes_input_content_output_and_non_portable_json() {
    let sink = Arc::new(CaptureSink::default());
    let bridge = OpenCodePluginBridge::start(
        SessionId("s_opencode_tool_sanitize".into()),
        sink.clone(),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(2),
        },
    )
    .await
    .expect("bridge starts");

    let neg_zero: Value = serde_json::from_str("-0.0").unwrap();
    let mut deep = json!("leaf");
    for _ in 0..80 {
        deep = json!({ "n": deep });
    }
    let body = json!({
        "kind": "tool_call",
        "data": {
            "id": "call_plugin_1",
            "tool": "bash",
            "title": "bash",
            "status": "completed",
            "input": {
                "cmd": "echo hi",
                "big": "x".repeat(MAX_FIELD_BYTES + 1),
                "img": "data:image/png;base64,AAAA",
                "u64_max": u64::MAX,
                "neg_zero": neg_zero,
                "deep": deep.clone(),
            },
            "content": "y".repeat(MAX_FIELD_BYTES + 1),
            "output": {
                "blob": "data:image/jpeg;base64,/9j/4AAQ",
                "i64_min": i64::MIN,
                "deep": deep,
            }
        }
    })
    .to_string();

    let (status, _) = post_raw_json(
        bridge.endpoint().base_url(),
        "/event",
        bridge.endpoint().token(),
        &body,
    )
    .await;
    assert_eq!(status, 204);

    let events = sink.events();
    assert_eq!(events.len(), 1);
    let WsEvent::AgentUpdate { kind, data, .. } = &events[0] else {
        panic!("expected AgentUpdate");
    };
    assert_eq!(*kind, AgentUpdateKind::ToolCall);
    assert_eq!(data["id"], "call_plugin_1");
    assert_eq!(data["tool"], "bash");
    assert_eq!(data["input"]["cmd"], "echo hi");
    assert_eq!(data["input"]["big"], OMITTED);
    assert_eq!(data["input"]["img"], OMITTED);
    assert_eq!(data["input"]["u64_max"], u64::MAX.to_string());
    assert_eq!(data["content"], OMITTED);
    assert_eq!(data["output"]["blob"], OMITTED);
    assert_eq!(data["output"]["i64_min"], i64::MIN.to_string());
    assert_portable_json(data, 0, "opencode_plugin");
    assert!(json_depth(data) <= 32, "depth got {}", json_depth(data));
}

async fn read_frame(reader: &mut tokio::io::ReadHalf<tokio::io::DuplexStream>) -> Value {
    let len = timeout(Duration::from_secs(5), reader.read_u32())
        .await
        .expect("frame length timeout")
        .unwrap() as usize;
    let mut buf = vec![0u8; len];
    timeout(Duration::from_secs(5), reader.read_exact(&mut buf))
        .await
        .expect("frame body timeout")
        .unwrap();
    serde_json::from_slice::<Value>(&buf).unwrap()
}

#[tokio::test]
async fn all_four_harnesses_adversarial_unicode_and_double_escape_payloads_pass_gateway_hook_and_python_wire_boundary(
) {
    let store = Arc::new(Store::open(":memory:").await.unwrap());
    store.migrate().await.unwrap();
    Agents::new(&store)
        .create(NewAgent {
            agent_id: AGENT.into(),
            project: "default".into(),
            name: Some("sanitize-boundary".into()),
            default_harness: Some("claude".into()),
            role: None,
            tier: Some("agent".into()),
            owner: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .create(NewSession {
            session_id: SessionId(SESSION.into()),
            name: Some("sanitize-boundary".into()),
            agent: Some("claude".into()),
            kind: "agent".into(),
            role: None,
            tier: "agent".into(),
            harness_session_id: None,
            client_key: Some("sanitize-boundary-key".into()),
            cwd: None,
            project: "default".into(),
            transport: None,
        })
        .await
        .unwrap();
    Sessions::new(&store)
        .set_agent_id(&SessionId(SESSION.into()), AGENT)
        .await
        .unwrap();
    AgentRuntimes::new(&store)
        .create(NewAgentRuntime {
            runtime_id: SESSION.into(),
            agent_id: AGENT.into(),
            harness: "claude".into(),
            cwd: None,
            transport: None,
            presence: Some("busy".into()),
            active: true,
        })
        .await
        .unwrap();

    let publisher = GatewayStreamPublisher::new(16);
    let sink =
        Arc::new(WsSink::new(16, Some(store.clone())).with_gateway_stream(publisher.clone()));

    let (client, server) = duplex(1024 * 1024);
    let server_task = tokio::spawn(serve_gateway_stream_connection(
        server,
        store.clone(),
        publisher.clone(),
        "boundary-token".into(),
        "boot-boundary".into(),
    ));
    let (mut reader, mut writer) = tokio::io::split(client);
    write_gateway_client_frame(
        &mut writer,
        &GatewayStreamClientFrame::Hello {
            version: 1,
            token: "boundary-token".into(),
            subscriptions: vec![],
            hooks: Some(GatewayHookCapabilities {
                protocol_version: 1,
                generation: "nexus-pact-hook-v1".into(),
                events: vec!["agent.output".into()],
                active_events: None,
                ..Default::default()
            }),
        },
    )
    .await
    .unwrap();

    assert_eq!(read_frame(&mut reader).await["t"], "ready");
    assert_eq!(read_frame(&mut reader).await["t"], "agent.hook.ready");

    // Large adversarial payload (500 keys × 7.6 KiB ≈ 3.8 MiB UTF-8, > 12 MiB Python ASCII)
    let large_adversarial = adversarial_wide_payload(500);
    // Plugin HTTP payload sized under Axum's 2 MiB DefaultBodyLimit (70 keys × 2 fields × ~13.3 KiB
    // JSON-encoded ≈ 1.86 MiB HTTP body, which expands to ~2.93 MiB under Python ensure_ascii=True
    // and > 3.5 MiB double-escaped if unsanitized, plus non-portable numbers and depth 80).
    let plugin_adversarial = adversarial_wide_payload(70);

    // 1. Antigravity
    let agy_event = antigravity_codec::tool_event(&AntigravityToolUpdate::Start {
        id: "agy_call_1".into(),
        name: "run_command".into(),
        input: Some(large_adversarial.clone()),
    });
    // 2. Claude
    let claude_event = claude_codec::tool_event(&ClaudeToolUpdate::Start {
        id: "claude_call_1".into(),
        name: "Bash".into(),
        input: Some(large_adversarial.clone()),
    });
    // 3. Codex
    let codex_event = translate_codex(
        codex_method::ITEM_COMPLETED,
        &json!({
            "item": {
                "type": "mcpToolCall",
                "id": "codex_call_1",
                "server": "srv",
                "tool": "dump",
                "status": "completed",
                "arguments": large_adversarial.clone(),
                "result": large_adversarial.clone(),
            }
        }),
    )
    .expect("codex tool event");
    // 4a. OpenCode Native DB
    let opencode_db_events = translate_event_row(
        &OpenCodeEventRow {
            seq: 1,
            event_type: "message.part.updated.1".into(),
            data: json!({
                "sessionID": "ses_boundary",
                "part": {
                    "id": "prt_boundary",
                    "sessionID": "ses_boundary",
                    "messageID": "msg_boundary",
                    "type": "tool",
                    "callID": "opencode_db_call_1",
                    "tool": "bash",
                    "state": {
                        "status": "completed",
                        "input": large_adversarial.clone(),
                        "output": large_adversarial,
                    }
                }
            }),
        },
        &mut OpenCodeForwardState::default(),
    );
    assert_eq!(opencode_db_events.len(), 1);

    // Emit harnesses 1, 2, 3, 4a directly into the real WsSink -> gateway_agent_hook.
    for (label, kind, data) in [
        ("antigravity", agy_event.kind, agy_event.data),
        ("claude", claude_event.kind, claude_event.data),
        ("codex", codex_event.kind, codex_event.data),
        (
            "opencode_native_db",
            opencode_db_events[0].kind,
            opencode_db_events[0].data.clone(),
        ),
    ] {
        sink.emit(WsEvent::AgentUpdate {
            session_id: SessionId(SESSION.into()),
            kind,
            data,
        })
        .await;
        let frame = read_frame(&mut reader).await;
        assert_eq!(frame["t"], "agent.hook", "{label}");
        assert_passes_full_js_and_python_wire_boundary(&frame["event"], label);
    }

    // 4b. OpenCode Plugin bridge wired directly to the SAME live WsSink -> gateway_agent_hook!
    let bridge = OpenCodePluginBridge::start(
        SessionId(SESSION.into()),
        sink.clone(),
        OpenCodePluginBridgeOptions {
            turn_timeout: Duration::from_secs(2),
        },
    )
    .await
    .expect("bridge starts");

    let plugin_body = json!({
        "kind": "tool_call",
        "data": {
            "id": "opencode_plugin_call_1",
            "tool": "bash",
            "title": "bash",
            "status": "completed",
            "input": plugin_adversarial.clone(),
            "content": plugin_adversarial,
        }
    })
    .to_string();
    let (status, _) = post_raw_json(
        bridge.endpoint().base_url(),
        "/event",
        bridge.endpoint().token(),
        &plugin_body,
    )
    .await;
    assert_eq!(status, 204, "sanitized plugin tool_call event is accepted");

    let plugin_frame = read_frame(&mut reader).await;
    assert_eq!(plugin_frame["t"], "agent.hook");
    assert_passes_full_js_and_python_wire_boundary(&plugin_frame["event"], "opencode_plugin");

    server_task.abort();
}
