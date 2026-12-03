use super::*;
use serde_json::json;

/// Regression guard for the native response shape: real codex returns the thread id
/// nested at `result.thread.id` (struct `ThreadStartResponse { thread:
/// Thread, .. }`), NOT a flat `result.threadId`.  All three cases must be
/// handled: nested shape, flat fallback, and missing field → None.
#[test]
fn thread_id_nested_shape() {
    let result = json!({"thread": {"id": "t-1"}});
    assert_eq!(
        thread_id_from_result(&result),
        Some("t-1".to_string()),
        "nested thread.id must be extracted"
    );
}

/// Flat `threadId` is a forward-compat fallback; must still resolve.
#[test]
fn thread_id_flat_fallback() {
    let result = json!({"threadId": "t-2"});
    assert_eq!(
        thread_id_from_result(&result),
        Some("t-2".to_string()),
        "flat threadId must be extracted as fallback"
    );
}

/// When neither field is present the function must return None (not panic).
#[test]
fn thread_id_missing_returns_none() {
    let result = json!({});
    assert_eq!(
        thread_id_from_result(&result),
        None,
        "empty result must yield None"
    );
}
