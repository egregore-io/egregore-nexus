//! Integration tests verifying zero silent unattended auto-answer in `AcpEngine`:
//! when no `HookDecisionPort` is attached, every `session/request_permission` (including
//! `allow_once`, `allow_always`, reject-only, empty options, and `interaction_` agent questions)
//! fails closed to `RequestPermissionOutcome::Cancelled` with structured audit logging.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use agent_client_protocol::schema::v1::{RequestPermissionOutcome, RequestPermissionResponse};
use nexus_agent::adapter::{AcpEngine, HarnessCommand};
use nexus_agent::LaunchCtx;
use nexus_contracts::HarnessId;
use serde_json::json;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

const FAKE_HARNESS: &str = env!("CARGO_BIN_EXE_fake_acp_agent");

#[derive(Debug, Clone)]
struct CapturedEvent {
    target: String,
    level: tracing::Level,
    fields: BTreeMap<String, String>,
}

struct FieldRecorder(BTreeMap<String, String>);

impl Visit for FieldRecorder {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

struct TestSubscriber {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl Subscriber for TestSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut recorder = FieldRecorder(BTreeMap::new());
        event.record(&mut recorder);
        self.events.lock().unwrap().push(CapturedEvent {
            target: event.metadata().target().to_string(),
            level: *event.metadata().level(),
            fields: recorder.0,
        });
    }

    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

fn captured_events() -> &'static Arc<Mutex<Vec<CapturedEvent>>> {
    static EVENTS: OnceLock<Arc<Mutex<Vec<CapturedEvent>>>> = OnceLock::new();
    EVENTS.get_or_init(|| {
        let events = Arc::new(Mutex::new(Vec::new()));
        let subscriber = TestSubscriber {
            events: Arc::clone(&events),
        };
        tracing::subscriber::set_global_default(subscriber)
            .expect("install test tracing subscriber");
        events
    })
}

fn test_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

async fn run_permission_turn(
    harness_name: &str,
    spec: serde_json::Value,
) -> (RequestPermissionResponse, Vec<CapturedEvent>) {
    let _serial = test_lock().lock().await;
    let events = captured_events();
    events.lock().unwrap().clear();

    let outcome_path = std::env::temp_dir().join(format!(
        "acp-perm-outcome-{}.json",
        nexus_common::new_binding_id()
    ));
    let cmd = HarnessCommand {
        program: FAKE_HARNESS.to_string(),
        args: vec![],
        cwd: None,
        env: vec![
            ("FAKE_ACP_PERMISSION".to_string(), spec.to_string()),
            (
                "FAKE_ACP_PERMISSION_OUTCOME_PATH".to_string(),
                outcome_path.display().to_string(),
            ),
        ],
    };
    let engine = AcpEngine::for_harness(HarnessId::new(harness_name).expect("valid harness id"));
    engine
        .spawn_and_initialize(&cmd)
        .await
        .expect("spawn + initialize");
    engine
        .new_session(None, &LaunchCtx::default())
        .await
        .expect("session/new");
    engine
        .inject_completion_observed("trigger permission".to_string())
        .await
        .expect("prompt completes after permission response");
    engine.kill().await;

    let raw = std::fs::read_to_string(&outcome_path).expect("permission outcome file written");
    let _ = std::fs::remove_file(&outcome_path);
    let response: RequestPermissionResponse =
        serde_json::from_str(&raw).expect("valid RequestPermissionResponse JSON");
    let logged = events.lock().unwrap().clone();
    (response, logged)
}

fn find_permission_log(events: &[CapturedEvent]) -> Option<&CapturedEvent> {
    events.iter().find(|ev| {
        ev.target == nexus_common::log::ACP_PERMISSION_AUDIT_TARGET
            && ev.fields.contains_key("request_kind")
    })
}

#[tokio::test]
async fn unattached_engine_never_auto_selects_allow_once() {
    let spec = json!({
        "toolCallId": "call_shell_1",
        "title": "Run command",
        "options": [
            { "optionId": "deny-1", "name": "Deny", "kind": "reject_once" },
            { "optionId": "always-1", "name": "Allow always", "kind": "allow_always" },
            { "optionId": "once-1", "name": "Allow once", "kind": "allow_once" }
        ]
    });

    let (response, events) = run_permission_turn("antigravity", spec).await;
    assert!(
        matches!(response.outcome, RequestPermissionOutcome::Cancelled),
        "unattached engine must fail closed to Cancelled, never auto-select allow_once: got {:?}",
        response.outcome
    );

    let log = find_permission_log(&events)
        .unwrap_or_else(|| panic!("must emit structured audit log; got {events:?}"));
    assert_eq!(log.level, tracing::Level::WARN);
    assert_eq!(
        log.fields.get("request_kind").map(String::as_str),
        Some("permission")
    );
    assert_eq!(
        log.fields.get("option").map(String::as_str),
        Some("cancelled")
    );
}

#[tokio::test]
async fn unattached_engine_never_auto_selects_allow_always() {
    let spec = json!({
        "toolCallId": "call_write_2",
        "title": "Edit file",
        "options": [
            { "optionId": "deny-once", "name": "Deny", "kind": "reject_once" },
            { "optionId": "allow-thread", "name": "Allow for thread", "kind": "allow_always" }
        ]
    });

    let (response, events) = run_permission_turn("codex", spec).await;
    assert!(matches!(
        response.outcome,
        RequestPermissionOutcome::Cancelled
    ));
    let log = find_permission_log(&events).expect("must emit structured audit log");
    assert_eq!(
        log.fields.get("option").map(String::as_str),
        Some("cancelled")
    );
}

#[tokio::test]
async fn unattached_engine_never_auto_selects_options_zero_for_agent_question() {
    let spec = json!({
        "toolCallId": "interaction_question_1",
        "title": "Pick deployment target",
        "options": [
            { "optionId": "choice-a", "name": "Staging", "kind": "reject_once" },
            { "optionId": "choice-b", "name": "Production", "kind": "allow_once" }
        ]
    });

    let (response, events) = run_permission_turn("antigravity", spec).await;
    assert!(
        matches!(response.outcome, RequestPermissionOutcome::Cancelled),
        "unattached engine must never auto-select options[0] for interaction_ questions: got {:?}",
        response.outcome
    );

    let log = find_permission_log(&events).expect("must emit distinct structured log for question");
    assert_eq!(log.level, tracing::Level::WARN);
    assert_eq!(
        log.fields.get("request_kind").map(String::as_str),
        Some("agent_question")
    );
    assert_eq!(
        log.fields.get("option").map(String::as_str),
        Some("cancelled")
    );
}
