use nexus_contracts::processing::{
    ProcessingBinding, ProcessingDocument, ProcessingEvent, ProcessingProtocol, ProcessingRequest,
};
use nexus_contracts::AgentUpdateKind;
use nexus_harness_claude::native::codec::tool_event;
use nexus_harness_claude::native::transcript::ClaudeToolUpdate;
use serde_json::{json, Map, Value};

const MAX_FIELD_BYTES: usize = 8 * 1024;
const OMITTED: &str = "[omitted]";
const MAX_PORTABLE_INT: u64 = 9_007_199_254_740_991;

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
            agent_id: "a_claude".into(),
            runtime_id: "s_claude".into(),
            session_id: "s_claude".into(),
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
        current = json!([current]);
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
    let mut len = 2;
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
fn claude_tool_start_omits_oversized_string_and_base64_blob() {
    let big = "x".repeat(MAX_FIELD_BYTES + 1);
    let blob = format!("data:image/png;base64,{}", "B".repeat(128));
    let event = tool_event(&ClaudeToolUpdate::Start {
        id: "toolu_1".into(),
        name: "Write".into(),
        input: Some(json!({
            "file_path": "/tmp/out.txt",
            "content": big,
            "attachment": blob,
        })),
    });

    assert_eq!(event.kind, AgentUpdateKind::ToolCall);
    assert_eq!(event.data["input"]["file_path"], "/tmp/out.txt");
    assert_eq!(event.data["input"]["content"], OMITTED);
    assert_eq!(event.data["input"]["attachment"], OMITTED);
    validate_gateway_output(event.kind, &event.data).expect("valid processing document");
}

#[test]
fn claude_tool_result_omits_oversized_content_and_base64_blob() {
    let big = "r".repeat(MAX_FIELD_BYTES + 1);
    let event = tool_event(&ClaudeToolUpdate::Result {
        id: "toolu_1".into(),
        content: Some(big),
        is_error: Some(false),
    });
    assert_eq!(event.data["status"], "completed");
    assert_eq!(event.data["content"], OMITTED);
    validate_gateway_output(event.kind, &event.data).expect("valid processing document");

    let blob = "data:image/jpeg;base64,/9j/4AAQ".to_string();
    let event_blob = tool_event(&ClaudeToolUpdate::Result {
        id: "toolu_2".into(),
        content: Some(blob),
        is_error: Some(true),
    });
    assert_eq!(event_blob.data["status"], "failed");
    assert_eq!(event_blob.data["content"], OMITTED);
    validate_gateway_output(event_blob.kind, &event_blob.data).expect("valid processing document");
}

#[test]
fn claude_tool_start_normalizes_non_portable_json_and_bounds_depth() {
    let neg_zero: Value = serde_json::from_str("-0.0").unwrap();
    let event = tool_event(&ClaudeToolUpdate::Start {
        id: "toolu_portable".into(),
        name: "Bash".into(),
        input: Some(json!({
            "u64_max": u64::MAX,
            "i64_max": i64::MAX,
            "i64_min": i64::MIN,
            "neg_zero": neg_zero,
            "deep": nested_value(80),
        })),
    });

    assert_eq!(event.data["input"]["u64_max"], u64::MAX.to_string());
    assert_eq!(event.data["input"]["i64_max"], i64::MAX.to_string());
    assert_eq!(event.data["input"]["i64_min"], i64::MIN.to_string());
    assert_portable_numbers(&event.data);
    assert!(
        json_depth(&event.data) <= 32,
        "depth must be bounded well below 64, got {}",
        json_depth(&event.data)
    );
    validate_gateway_output(event.kind, &event.data)
        .expect("sanitized Claude tool payload must pass portable-JSON validation");
}

#[test]
fn claude_adversarial_wide_unicode_payload_stays_within_python_wire_budget() {
    let chunk = "😀\"\\\u{0001}".repeat(950);
    assert!(chunk.len() <= MAX_FIELD_BYTES);
    let mut wide = Map::new();
    for idx in 0..500 {
        wide.insert(format!("k_{idx:04}"), Value::String(chunk.clone()));
    }

    let event = tool_event(&ClaudeToolUpdate::Start {
        id: "toolu_wide".into(),
        name: "mcp__dump".into(),
        input: Some(Value::Object(wide)),
    });

    let ascii_len = python_ensure_ascii_json_len(&event.data);
    assert!(
        ascii_len < 512 * 1024,
        "sanitized Claude tool payload must stay far below 8 MiB Python ceiling (got {ascii_len} ASCII bytes)"
    );
    validate_gateway_output(event.kind, &event.data).expect("valid processing document");
}
