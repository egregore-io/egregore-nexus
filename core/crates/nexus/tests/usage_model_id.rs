//! T-1630: bounded `model` ID on `proxy.usage.observed` structured records.

use std::sync::{Arc, Mutex};

use nexus::daemon::proxy_control::events::{
    ingest_proxy_event, sanitize_model_id, ProxyDeliveryEvent,
};
use nexus::daemon::AppState;
use nexus_common::event_catalog::StructuredLogRecord;
use nexus_common::log::{
    build_non_blocking_subscriber, clear_structured_log_sink, register_structured_log_sink,
};
use nexus_common::Config;
use nexus_contracts::{Caller, Locality, SessionId, Tier};
use nexus_store::Store;

fn operator_caller() -> Caller {
    Caller {
        agent_id: None,
        session: SessionId("local-operator".into()),
        name: "nexus-proxy".into(),
        project: "default".into(),
        tier: Tier::Admin,
        locality: Locality::Local,
        access: Some("local-operator".into()),
        principal_id: None,
    }
}

#[test]
fn sanitize_model_id_accepts_model_ids_and_rejects_prompt_text() {
    assert_eq!(
        sanitize_model_id(Some("claude-opus-4-6")),
        Some("claude-opus-4-6")
    );
    assert_eq!(
        sanitize_model_id(Some("  gpt-5.4-2026-03-01  ")),
        Some("gpt-5.4-2026-03-01")
    );
    assert_eq!(
        sanitize_model_id(Some("anthropic/claude-sonnet-4-5@20250929")),
        Some("anthropic/claude-sonnet-4-5@20250929")
    );
    assert_eq!(
        sanitize_model_id(Some("models/gemini-2.5-pro:generate")),
        Some("models/gemini-2.5-pro:generate")
    );
    assert_eq!(sanitize_model_id(None), None);
    assert_eq!(sanitize_model_id(Some("")), None);
    assert_eq!(sanitize_model_id(Some("prompt body with spaces")), None);
    assert_eq!(sanitize_model_id(Some("line1\nline2")), None);
    assert_eq!(sanitize_model_id(Some("-bad-leading")), None);
    let too_long = "a".repeat(129);
    assert_eq!(sanitize_model_id(Some(&too_long)), None);
}

static SINK_TEST_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

#[tokio::test]
async fn usage_observed_records_numeric_tokens_and_sanitized_model_in_structured_logs() {
    let _sink_lock = SINK_TEST_LOCK.lock().await;
    let captured: Arc<Mutex<Vec<StructuredLogRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_buf = Arc::clone(&captured);
    register_structured_log_sink(
        "daemon",
        "test-node",
        Arc::new(move |rec: StructuredLogRecord| {
            if let Ok(mut guard) = sink_buf.lock() {
                guard.push(rec);
            }
        }),
    );

    let subscriber = build_non_blocking_subscriber(Some("info"), std::io::sink());
    let _guard = tracing::subscriber::set_default(subscriber);

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let state = AppState::wire(Arc::new(store), &Config::default());
    let op = operator_caller();

    let ack = ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            lane: Some("analytics".into()),
            agent_id: Some("agt_t1630".into()),
            session_id: Some("s_t1630_1".into()),
            provider: Some("anthropic".into()),
            harness: Some("claude".into()),
            account_ref: Some("acc_t1630".into()),
            model: Some("claude-sonnet-4-5-20250929".into()),
            status: Some(200),
            latency_ms: Some(321),
            input_tokens: Some(1200),
            output_tokens: Some(340),
            cache_read_tokens: Some(800),
            cache_creation_tokens: Some(100),
            ts: Some(1700000000000),
            ..Default::default()
        },
    )
    .await
    .expect("valid usage_observed should be accepted");
    assert!(ack.accepted);

    // Invalid model text (spaces / secret body) must be dropped instead of logged.
    let ack2 = ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            lane: Some("analytics".into()),
            agent_id: Some("agt_t1630".into()),
            session_id: Some("s_t1630_2".into()),
            provider: Some("openai".into()),
            harness: Some("codex".into()),
            model: Some("secret prompt text that must not log".into()),
            status: Some(200),
            latency_ms: Some(150),
            input_tokens: Some(50),
            output_tokens: Some(10),
            ..Default::default()
        },
    )
    .await
    .expect("usage_observed with invalid model should still succeed with model omitted");
    assert!(ack2.accepted);

    clear_structured_log_sink();

    let records = captured.lock().unwrap().clone();
    let usage_records: Vec<&StructuredLogRecord> = records
        .iter()
        .filter(|r| r.event == "proxy.usage.observed")
        .collect();
    assert_eq!(
        usage_records.len(),
        2,
        "expected 2 proxy.usage.observed records"
    );

    let first = usage_records[0];
    assert_eq!(first.session_id.as_deref(), Some("s_t1630_1"));
    assert_eq!(first.agent.as_deref(), Some("agt_t1630"));
    assert_eq!(first.duration_ms, Some(321));
    let data = first.data.as_ref().expect("data map expected");
    assert_eq!(
        data.get("model").and_then(|v| v.as_str()),
        Some("claude-sonnet-4-5-20250929")
    );
    assert_eq!(
        data.get("input_tokens").and_then(|v| v.as_u64()),
        Some(1200)
    );
    assert_eq!(
        data.get("output_tokens").and_then(|v| v.as_u64()),
        Some(340)
    );
    assert_eq!(
        data.get("cache_read_tokens").and_then(|v| v.as_u64()),
        Some(800)
    );
    assert_eq!(
        data.get("cache_creation_tokens").and_then(|v| v.as_u64()),
        Some(100)
    );
    assert_eq!(data.get("status").and_then(|v| v.as_u64()), Some(200));

    let second = usage_records[1];
    assert_eq!(second.session_id.as_deref(), Some("s_t1630_2"));
    let data2 = second.data.as_ref().expect("data2 map expected");
    assert!(
        data2.get("model").is_none(),
        "invalid model text must not be stored"
    );
    let serialized = serde_json::to_string(second).unwrap();
    assert!(!serialized.contains("secret prompt text"));
}

#[tokio::test]
async fn usage_observed_survives_restrictive_daemon_rust_log_filter() {
    let _sink_lock = SINK_TEST_LOCK.lock().await;
    let captured: Arc<Mutex<Vec<StructuredLogRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_buf = Arc::clone(&captured);
    register_structured_log_sink(
        "daemon",
        "test-node",
        Arc::new(move |rec: StructuredLogRecord| {
            if let Ok(mut guard) = sink_buf.lock() {
                guard.push(rec);
            }
        }),
    );

    // Mirrors production nexus-daemon.service RUST_LOG where global level is `error`.
    let subscriber = build_non_blocking_subscriber(
        Some("error,nexus_dispatch::loop=warn,nexus::codex_bridge=warn,nexus::revive=warn"),
        std::io::sink(),
    );
    let _guard = tracing::subscriber::set_default(subscriber);

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("nexus.db").to_str().unwrap())
        .await
        .unwrap();
    let state = AppState::wire(Arc::new(store), &Config::default());
    let op = operator_caller();

    let ack = ingest_proxy_event(
        &state,
        &op,
        ProxyDeliveryEvent {
            kind: "usage_observed".into(),
            lane: Some("analytics".into()),
            agent_id: Some("agt_t1677".into()),
            session_id: Some("s_t1677_1".into()),
            provider: Some("google.cloudcode".into()),
            harness: Some("agy".into()),
            account_ref: Some("acc_t1677".into()),
            model: Some("gemini-2.5-pro".into()),
            status: Some(200),
            latency_ms: Some(412),
            input_tokens: Some(900),
            output_tokens: Some(210),
            cache_read_tokens: Some(300),
            cache_creation_tokens: Some(0),
            ts: Some(1700000001000),
            ..Default::default()
        },
    )
    .await
    .expect("usage_observed should be accepted under restrictive RUST_LOG");
    assert!(ack.accepted);

    clear_structured_log_sink();

    let records = captured.lock().unwrap().clone();
    let usage_records: Vec<&StructuredLogRecord> = records
        .iter()
        .filter(|r| r.event == "proxy.usage.observed")
        .collect();
    assert_eq!(
        usage_records.len(),
        1,
        "proxy.usage.observed must reach structured logs even when RUST_LOG defaults to error"
    );
    let rec = usage_records[0];
    assert_eq!(rec.session_id.as_deref(), Some("s_t1677_1"));
    assert_eq!(rec.agent.as_deref(), Some("agt_t1677"));
    assert_eq!(rec.duration_ms, Some(412));
    let data = rec.data.as_ref().expect("data map expected");
    assert_eq!(
        data.get("model").and_then(|v| v.as_str()),
        Some("gemini-2.5-pro")
    );
    assert_eq!(data.get("input_tokens").and_then(|v| v.as_u64()), Some(900));
    assert_eq!(
        data.get("output_tokens").and_then(|v| v.as_u64()),
        Some(210)
    );
}
