use nexus_contracts::processing::{
    ProcessingBinding, ProcessingDocument, ProcessingEvent, ProcessingProtocol, ProcessingRequest,
};
use nexus_contracts::AgentUpdateKind;
use nexus_harness_antigravity::native::codec::tool_event;
use nexus_harness_antigravity::native::transcript::AntigravityToolUpdate;
use serde_json::{json, Map, Value};

const MAX_FIELD_BYTES: usize = 8 * 1024;
const OMITTED: &str = "[omitted]";
const MAX_PORTABLE_INT: u64 = 9_007_199_254_740_991;
const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

fn validate_gateway_output(kind: AgentUpdateKind, data: &Value) -> Result<(), String> {
    let Value::Object(map) = data else {
        return Err(format!("data must be a JSON object, got {data}"));
    };
    let request = ProcessingRequest {
        protocol: ProcessingProtocol::V1,
        request_id: "00000000-0000-4000-8000-000000000001".into(),
        invocation_id: "00000000-0000-4000-8000-000000000001".into(),
        generation: "nexus-pact-hook-v1".into(),
        event: ProcessingEvent::Output,
        binding: ProcessingBinding {
            agent_id: "a_antigravity".into(),
            runtime_id: "s_antigravity".into(),
            session_id: "s_antigravity".into(),
        },
        document: ProcessingDocument {
            kind,
            data: map.clone(),
            purpose: None,
        },
    };
    request.validate().map_err(|err| format!("{err:?}"))
}

fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(items) => items.iter().map(|v| 1 + json_depth(v)).max().unwrap_or(0),
        Value::Object(map) => map.values().map(|v| 1 + json_depth(v)).max().unwrap_or(0),
        _ => 0,
    }
}

fn assert_portable_numbers(value: &Value) {
    match value {
        Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                assert!(u <= MAX_PORTABLE_INT, "u64 out of safe range: {u}");
            } else if let Some(i) = n.as_i64() {
                assert!(
                    i.unsigned_abs() <= MAX_PORTABLE_INT,
                    "i64 out of safe range: {i}"
                );
            } else if let Some(f) = n.as_f64() {
                assert!(f.is_finite(), "non-finite float: {f}");
                assert!(
                    f.abs() <= MAX_PORTABLE_INT as f64,
                    "float out of safe range: {f}"
                );
                assert!(
                    !(f == 0.0 && f.is_sign_negative()),
                    "negative zero is not portable JSON"
                );
            }
        }
        Value::Array(items) => items.iter().for_each(assert_portable_numbers),
        Value::Object(map) => map.values().for_each(assert_portable_numbers),
        _ => {}
    }
}

fn nested_value(depth: usize) -> Value {
    let mut current = json!("leaf");
    for _ in 0..depth {
        current = json!({ "next": current });
    }
    current
}

fn python_ensure_ascii_json_len(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(n) => n.to_string().len(),
        Value::String(s) => python_ensure_ascii_str_len(s),
        Value::Array(items) => {
            if items.is_empty() {
                2
            } else {
                2 + items.len() - 1
                    + items
                        .iter()
                        .map(python_ensure_ascii_json_len)
                        .sum::<usize>()
            }
        }
        Value::Object(map) => {
            if map.is_empty() {
                2
            } else {
                2 + map.len() - 1
                    + map
                        .iter()
                        .map(|(k, v)| {
                            python_ensure_ascii_str_len(k) + 1 + python_ensure_ascii_json_len(v)
                        })
                        .sum::<usize>()
            }
        }
    }
}

fn python_ensure_ascii_str_len(s: &str) -> usize {
    let mut len = 2; // quotes
    for ch in s.chars() {
        let code = ch as u32;
        len += match ch {
            '"' | '\\' | '\u{0008}' | '\u{000C}' | '\n' | '\r' | '\t' => 2,
            _ if code < 0x20 => 6,
            _ if code <= 0x7E => 1,
            _ if code <= 0xFFFF => 6,
            _ => 12,
        };
    }
    len
}

#[test]
fn antigravity_tool_start_omits_oversized_string_and_base64_blob() {
    let big = "a".repeat(MAX_FIELD_BYTES + 1);
    let blob = format!("data:image/png;base64,{}", "A".repeat(128));
    let event = tool_event(&AntigravityToolUpdate::Start {
        id: "call_1".into(),
        name: "write_file".into(),
        input: Some(json!({
            "path": "/tmp/demo.txt",
            "content": big,
            "nested": [{ "preview": blob, "small": "keep" }],
        })),
    });

    assert_eq!(event.kind, AgentUpdateKind::ToolCall);
    assert_eq!(event.data["input"]["path"], "/tmp/demo.txt");
    assert_eq!(event.data["input"]["content"], OMITTED);
    assert_eq!(event.data["input"]["nested"][0]["preview"], OMITTED);
    assert_eq!(event.data["input"]["nested"][0]["small"], "keep");
    validate_gateway_output(event.kind, &event.data).expect("valid processing document");
}

#[test]
fn antigravity_tool_result_omits_oversized_error_and_base64_blob() {
    let big_err = "e".repeat(MAX_FIELD_BYTES + 1);
    let event = tool_event(&AntigravityToolUpdate::Result {
        id: "call_err".into(),
        name: "run_command".into(),
        error: Some(big_err),
    });
    assert_eq!(event.data["status"], "failed");
    assert_eq!(event.data["content"], OMITTED);
    validate_gateway_output(event.kind, &event.data).expect("valid processing document");

    let blob_err = "data:application/octet-stream;base64,AAAA".to_string();
    let event_blob = tool_event(&AntigravityToolUpdate::Result {
        id: "call_blob".into(),
        name: "run_command".into(),
        error: Some(blob_err),
    });
    assert_eq!(event_blob.data["content"], OMITTED);
    validate_gateway_output(event_blob.kind, &event_blob.data).expect("valid processing document");
}

#[test]
fn antigravity_tool_start_normalizes_non_portable_json_and_bounds_depth() {
    let neg_zero: Value = serde_json::from_str("-0.0").unwrap();
    let event = tool_event(&AntigravityToolUpdate::Start {
        id: "call_portable".into(),
        name: "mcp_call".into(),
        input: Some(json!({
            "u64_max": u64::MAX,
            "i64_max": i64::MAX,
            "i64_min": i64::MIN,
            "safe_max": MAX_PORTABLE_INT,
            "neg_zero": neg_zero,
            "deep": nested_value(80),
        })),
    });

    assert_eq!(event.data["input"]["u64_max"], u64::MAX.to_string());
    assert_eq!(event.data["input"]["i64_max"], i64::MAX.to_string());
    assert_eq!(event.data["input"]["i64_min"], i64::MIN.to_string());
    assert_eq!(event.data["input"]["safe_max"], MAX_PORTABLE_INT);
    assert_portable_numbers(&event.data);
    assert!(
        json_depth(&event.data) <= 32,
        "depth must be strictly bounded well below 64, got {}",
        json_depth(&event.data)
    );
    validate_gateway_output(event.kind, &event.data)
        .expect("sanitized payload must pass portable-JSON validation");
}

#[test]
fn antigravity_adversarial_wide_unicode_payload_stays_within_python_wire_budget() {
    // 500 keys × ~7.6 KiB of 4-byte emoji + quotes + backslashes + control chars (~3.8 MiB UTF-8,
    // which passes JS 8 MiB UTF-8 admission but expands > 12 MiB under Python ensure_ascii=True).
    let chunk = "😀\"\\\u{0001}".repeat(950);
    assert!(chunk.len() <= MAX_FIELD_BYTES);
    let mut wide = Map::new();
    for idx in 0..500 {
        wide.insert(format!("k_{idx:04}"), Value::String(chunk.clone()));
    }

    let event = tool_event(&AntigravityToolUpdate::Start {
        id: "call_wide".into(),
        name: "mcp_dump".into(),
        input: Some(Value::Object(wide)),
    });

    let ascii_len = python_ensure_ascii_json_len(&event.data);
    assert!(
        ascii_len < 512 * 1024,
        "sanitized Antigravity tool payload must stay far below 8 MiB Python ceiling (got {ascii_len} ASCII bytes)"
    );
    assert!(ascii_len < MAX_FRAME_BYTES);
    validate_gateway_output(event.kind, &event.data).expect("valid processing document");
}
