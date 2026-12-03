use nexus_transcript::{
    sanitize_tool_call_object, sanitize_tool_str, sanitize_tool_value, MAX_PORTABLE_JSON_INTEGER,
    MAX_TOOL_COLLECTION_ITEMS, MAX_TOOL_FIELD_BYTES, MAX_TOOL_VALUE_DEPTH, TOOL_DEPTH_TRUNCATED,
    TOOL_FIELD_OMITTED,
};
use serde_json::{json, Map, Value};

fn depth_of(value: &Value) -> usize {
    match value {
        Value::Array(items) => items.iter().map(|v| 1 + depth_of(v)).max().unwrap_or(0),
        Value::Object(map) => map.values().map(|v| 1 + depth_of(v)).max().unwrap_or(0),
        _ => 0,
    }
}

#[test]
fn preserves_exact_8kib_boundary_and_omits_8kib_plus_one() {
    let exact_ascii = "a".repeat(MAX_TOOL_FIELD_BYTES);
    let exact_utf8 = "é".repeat(MAX_TOOL_FIELD_BYTES / 2);
    assert_eq!(exact_utf8.len(), MAX_TOOL_FIELD_BYTES);
    assert_eq!(sanitize_tool_str(&exact_ascii), exact_ascii);
    assert_eq!(sanitize_tool_str(&exact_utf8), exact_utf8);

    let over_ascii = "a".repeat(MAX_TOOL_FIELD_BYTES + 1);
    let over_utf8 = format!("{exact_utf8}a");
    assert_eq!(over_utf8.len(), MAX_TOOL_FIELD_BYTES + 1);
    assert_eq!(sanitize_tool_str(&over_ascii), TOOL_FIELD_OMITTED);
    assert_eq!(sanitize_tool_str(&over_utf8), TOOL_FIELD_OMITTED);
}

#[test]
fn omits_inline_base64_data_uris_and_oversized_object_keys() {
    assert_eq!(
        sanitize_tool_str("data:image/png;base64,AAAA"),
        TOOL_FIELD_OMITTED
    );
    assert_eq!(
        sanitize_tool_str("literal data:image/png;base64,AAAA"),
        "literal data:image/png;base64,AAAA"
    );

    let mut map = Map::new();
    map.insert("k".repeat(MAX_TOOL_FIELD_BYTES + 1), json!("v1"));
    map.insert("data:image/png;base64,AAAA".into(), json!("v2"));
    let sanitized = sanitize_tool_value(Value::Object(map));
    let obj = sanitized.as_object().unwrap();
    assert_eq!(obj.len(), 2);
    assert!(obj.keys().all(|k| k.starts_with("[omitted-key-")));
}

#[test]
fn normalizes_non_portable_numbers_and_negative_zero() {
    let input = json!({
        "safe_pos": MAX_PORTABLE_JSON_INTEGER,
        "safe_neg": -(MAX_PORTABLE_JSON_INTEGER as i64),
        "unsafe_u64": MAX_PORTABLE_JSON_INTEGER + 1,
        "u64_max": u64::MAX,
        "i64_max": i64::MAX,
        "i64_min": i64::MIN,
        "unsafe_neg": -(MAX_PORTABLE_JSON_INTEGER as i64) - 1,
        "unsafe_float": 1.0e20_f64,
        "safe_float": 0.125_f64,
        "pos_zero": 0.0_f64,
        "neg_zero_f": serde_json::from_str::<Value>("-0.0").unwrap(),
        "neg_zero_i": serde_json::from_str::<Value>("-0").unwrap(),
    });

    let out = sanitize_tool_value(input);
    assert_eq!(out["safe_pos"], MAX_PORTABLE_JSON_INTEGER);
    assert_eq!(out["safe_neg"], -(MAX_PORTABLE_JSON_INTEGER as i64));
    assert_eq!(
        out["unsafe_u64"],
        (MAX_PORTABLE_JSON_INTEGER + 1).to_string()
    );
    assert_eq!(out["u64_max"], u64::MAX.to_string());
    assert_eq!(out["i64_max"], i64::MAX.to_string());
    assert_eq!(out["i64_min"], i64::MIN.to_string());
    assert_eq!(
        out["unsafe_neg"],
        (-(MAX_PORTABLE_JSON_INTEGER as i64) - 1).to_string()
    );
    assert!(out["unsafe_float"].is_string());
    assert_eq!(out["safe_float"], 0.125_f64);
    assert_eq!(out["pos_zero"], 0.0_f64);

    for key in ["neg_zero_f", "neg_zero_i"] {
        let num = out[key].as_f64().expect("numeric zero");
        assert_eq!(num, 0.0);
        assert!(!num.is_sign_negative(), "{key} must not be -0.0");
    }
}

#[test]
fn bounds_nesting_depth_with_explicit_truncation_marker() {
    let mut deep = json!("leaf");
    for _ in 0..80 {
        deep = json!({ "next": deep });
    }
    let out = sanitize_tool_value(deep);
    assert_eq!(depth_of(&out), MAX_TOOL_VALUE_DEPTH);
    let mut cursor = &out;
    for _ in 0..MAX_TOOL_VALUE_DEPTH {
        cursor = &cursor["next"];
    }
    assert_eq!(cursor, TOOL_DEPTH_TRUNCATED);
}

#[test]
fn truncates_wide_arrays_and_objects_with_explicit_markers() {
    let arr = Value::Array((0..1000).map(|i| json!(i)).collect());
    let out_arr = sanitize_tool_value(arr);
    let items = out_arr.as_array().unwrap();
    assert_eq!(items.len(), MAX_TOOL_COLLECTION_ITEMS + 1);
    assert!(items
        .last()
        .unwrap()
        .as_str()
        .unwrap()
        .starts_with("[truncated:"));

    let mut obj = Map::new();
    for i in 0..1000 {
        obj.insert(format!("k_{i:04}"), json!(i));
    }
    let out_obj = sanitize_tool_value(Value::Object(obj));
    let map = out_obj.as_object().unwrap();
    assert_eq!(map.len(), MAX_TOOL_COLLECTION_ITEMS + 1);
    assert!(map["__truncated__"]
        .as_str()
        .unwrap()
        .starts_with("[truncated:"));
}

#[test]
fn tool_call_object_preserves_identity_keys_even_under_hostile_prefix_keys() {
    let mut obj = Map::new();
    for i in 0..400 {
        obj.insert(format!("aaa_{i:04}"), json!("x"));
    }
    obj.insert("id".into(), json!("call_priority"));
    obj.insert("tool".into(), json!("bash"));
    obj.insert(
        "input".into(),
        json!({ "cmd": "ls", "big": "z".repeat(MAX_TOOL_FIELD_BYTES + 1) }),
    );

    let out = sanitize_tool_call_object(obj);
    assert_eq!(out["id"], "call_priority");
    assert_eq!(out["tool"], "bash");
    assert_eq!(out["input"]["cmd"], "ls");
    assert_eq!(out["input"]["big"], TOOL_FIELD_OMITTED);
    assert!(out.contains_key("__truncated__"));
}
