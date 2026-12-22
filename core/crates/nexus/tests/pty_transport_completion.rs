use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use nexus::daemon::pty_transport::PtyTransport;
use nexus_contracts::batch::{BatchCounts, BatchMessage, NexusBatch};
use nexus_contracts::ids::MessageId;
use nexus_contracts::ports::{AgentTurnExecutionPort, EventSink, InjectError};
use nexus_contracts::{
    AgentUpdateKind, HarnessId, Kind, ProviderLimitReason, Scope, SessionId, WsEvent,
};
use nexus_pty::{bracketed_paste, HarnessInput, TurnCompletionEvidence};

#[derive(Default)]
struct AcceptedOnlyHarness {
    calls: AtomicUsize,
}

#[async_trait]
impl HarnessInput for AcceptedOnlyHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct NoopSink;

#[tokio::test]
async fn ordinary_backend_operator_prompt_keeps_readiness_retries() {
    #[derive(Default)]
    struct FlakyPromptHarness(AtomicUsize);
    #[async_trait]
    impl HarnessInput for FlakyPromptHarness {
        async fn send_turn(&self, _text: &str) -> Result<(), String> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                Err("harness terminal did not become ready within 30s (input prompt never rendered)".into())
            } else {
                Ok(())
            }
        }
    }
    let session = SessionId("s_legacy_prompt_retry".into());
    let harness = Arc::new(FlakyPromptHarness::default());
    let transport = PtyTransport::default();
    transport.bind(session.clone(), harness.clone());
    assert!(!transport.accepts_prompt_while_busy(&session));
    transport
        .prompt_observed(
            &session,
            "hello".into(),
            Arc::new(NoopSink),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({"text":"hello"}),
            },
        )
        .await
        .unwrap();
    assert_eq!(harness.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn legacy_observation_is_unknown_and_never_holds_completion_or_dispatch() {
    let session = SessionId("unknown-terminal".into());
    let transport = PtyTransport::default();
    let harness = Arc::new(AcceptedOnlyHarness::default());
    assert_eq!(
        transport.observe_turn(&session).state,
        nexus_contracts::TurnState::Unavailable
    );
    transport.bind(session.clone(), harness.clone());
    let observation = transport.observe_turn(&session);
    assert_eq!(observation.state, nexus_contracts::TurnState::Unknown);
    assert_eq!(observation.stamp, None);
    assert_eq!(
        observation.steer_capability,
        nexus_contracts::SteerCapability::InterruptAndSend
    );
    assert_eq!(
        transport.steer_capability(&session),
        nexus_contracts::SteerCapability::None
    );
    assert!(transport.active_turn_sessions().is_empty());
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        transport.wait_for_turn_completion(&session),
    )
    .await
    .unwrap()
    .unwrap();
    transport.prompt(&session, "legacy".into()).await.unwrap();
    assert_eq!(harness.calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.observe_turn(&session), observation);
}

#[async_trait]
impl EventSink for NoopSink {
    async fn emit(&self, _event: WsEvent) {}
}

#[derive(Default)]
struct ContextAcceptedHarness {
    calls: AtomicUsize,
}

struct BlockingContextAcceptedHarness {
    started: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl Default for BlockingContextAcceptedHarness {
    fn default() -> Self {
        Self {
            started: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

#[async_trait]
impl HarnessInput for BlockingContextAcceptedHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        self.started.add_permits(1);
        self.release
            .acquire()
            .await
            .map_err(|error| error.to_string())?
            .forget();
        Ok(())
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::ContextAccepted
    }
}

#[async_trait]
impl HarnessInput for ContextAcceptedHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::ContextAccepted
    }
}

#[tokio::test]
async fn observed_inject_accepts_harness_context_evidence() {
    let session = SessionId("s_context_accepted".into());
    let transport = PtyTransport::default();
    let harness = Arc::new(ContextAcceptedHarness::default());
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 0,
            thread: 0,
            total: 0,
        },
        dms: vec![],
        threads: vec![],
        dm_message_ids: vec![],
        thread_message_ids: vec![],
        message_ids: vec![],
    };

    transport
        .inject_turn_observed(
            &session,
            &batch,
            Arc::new(NoopSink),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({ "text": "accepted" }),
            },
        )
        .await
        .expect("context acceptance is sufficient durable transport evidence");

    assert_eq!(harness.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn observed_inject_rejects_input_acceptance_without_context_evidence() {
    let session = SessionId("s_acceptance_only".into());
    let transport = PtyTransport::default();
    let harness = Arc::new(AcceptedOnlyHarness::default());
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 0,
            thread: 0,
            total: 0,
        },
        dms: vec![],
        threads: vec![],
        dm_message_ids: vec![],
        thread_message_ids: vec![],
        message_ids: vec![],
    };

    let error = transport
        .inject_turn_observed(
            &session,
            &batch,
            Arc::new(NoopSink),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({ "text": "accepted" }),
            },
        )
        .await
        .expect_err("input acceptance alone cannot settle delivered");

    let InjectError::Contract(error) = error else {
        panic!("expected explicit unsupported Contract error, got {error:?}");
    };
    assert!(
        error.message.contains("cannot observe context acceptance"),
        "unsupported completion boundary must be explicit: {}",
        error.message
    );
    assert_eq!(
        harness.calls.load(Ordering::SeqCst),
        0,
        "unsupported acceptance-only paths must fail before bytes reach the harness"
    );
}

#[tokio::test]
async fn pty_turn_activity_is_observable_until_authoritative_completion() {
    let session = SessionId("s_active_pty".into());
    let transport = PtyTransport::default();
    let harness = Arc::new(BlockingContextAcceptedHarness::default());
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);

    let turn_transport = transport.clone();
    let turn_session = session.clone();
    let turn = tokio::spawn(async move {
        turn_transport
            .prompt(&turn_session, "hold this PTY turn".into())
            .await
    });
    harness
        .started
        .acquire()
        .await
        .expect("blocking harness start semaphore remains open")
        .forget();

    assert_eq!(transport.active_turn_sessions(), vec![session.clone()]);
    let wait_transport = transport.clone();
    let wait_session = session.clone();
    let completion =
        tokio::spawn(async move { wait_transport.wait_for_turn_completion(&wait_session).await });
    tokio::task::yield_now().await;
    assert!(!completion.is_finished());

    harness.release.add_permits(1);
    turn.await.unwrap().unwrap();
    completion.await.unwrap().unwrap();
    assert!(transport.active_turn_sessions().is_empty());
}

#[derive(Default)]
struct CapturingHarness {
    turns: Mutex<Vec<String>>,
}

#[async_trait]
impl HarnessInput for CapturingHarness {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.turns.lock().unwrap().push(text.to_string());
        Ok(())
    }
}

#[test]
fn is_bound_reflects_binding() {
    let transport = PtyTransport::default();
    let session = SessionId("s_bound".into());
    assert!(
        !transport.is_bound(&session),
        "unbound session is not bound"
    );
    let harness = Arc::new(CapturingHarness::default());
    transport.bind(session.clone(), harness as Arc<dyn nexus_pty::HarnessInput>);
    assert!(transport.is_bound(&session), "bound session reports bound");
    assert!(
        !transport.is_bound(&SessionId("s_other".into())),
        "other session still unbound"
    );
}

#[test]
fn bracketed_paste_wraps_multiline_in_paste_markers() {
    let out = bracketed_paste("a\nb");
    let s = String::from_utf8_lossy(&out);
    assert!(s.starts_with("\u{1b}[200~"), "starts with paste-begin");
    assert!(s.ends_with("\u{1b}[201~"), "ends with paste-end");
    assert!(s.contains("a\nb"), "carries the body verbatim");
}

#[tokio::test]
async fn inject_turn_sends_the_rendered_batch_to_the_bound_harness() {
    let session = SessionId("s_pty".into());
    let harness = Arc::new(CapturingHarness::default());

    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        harness.clone() as Arc<dyn nexus_pty::HarnessInput>,
    );

    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId("m_pty".into()),
            from: "roman".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "verify this".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![MessageId("m_pty".into())],
        thread_message_ids: vec![],
        message_ids: vec![MessageId("m_pty".into())],
    };
    transport.inject_turn(&session, &batch).await.unwrap();

    let injected = harness.turns.lock().unwrap()[0].clone();
    assert!(
        injected.contains("<nexus-batch"),
        "the rendered <nexus-batch> must reach the PTY: {injected}"
    );
    assert!(
        injected.contains("receiver=\"s_pty\""),
        "the PTY prompt must name the receiver: {injected}"
    );
    assert!(
        injected.contains("target=\"dm:s_pty\""),
        "the PTY prompt must name the per-recipient DM target: {injected}"
    );
}

#[tokio::test]
async fn prompt_sends_raw_operator_text_without_a_batch_envelope() {
    let session = SessionId("s_pty".into());
    let harness = Arc::new(CapturingHarness::default());

    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        harness.clone() as Arc<dyn nexus_pty::HarnessInput>,
    );

    // The operator's verbatim text (the web `/agent` send). It must reach the harness AS-IS —
    // no `<nexus-batch>` envelope (that wrapper is for drained agent-to-agent mail).
    transport
        .prompt(&session, "WEB2TUI-RAW-9931".to_string())
        .await
        .unwrap();

    let sent = harness.turns.lock().unwrap();
    assert_eq!(sent.as_slice(), ["WEB2TUI-RAW-9931"]);
    assert!(
        !sent[0].contains("nexus-batch"),
        "an operator prompt must NOT be wrapped in a <nexus-batch> envelope"
    );
}

#[derive(Default)]
struct CustomCompactHarness {
    sent: std::sync::Mutex<Vec<String>>,
}

#[async_trait]
impl HarnessInput for CustomCompactHarness {
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.sent.lock().unwrap().push(format!("turn:{text}"));
        Ok(())
    }

    async fn compact(&self) -> Result<(), String> {
        self.sent
            .lock()
            .unwrap()
            .push("compact:/compress".to_string());
        Ok(())
    }
}

#[tokio::test]
async fn compact_uses_the_bound_harness_compaction_command() {
    let session = SessionId("s_custom_compact".into());
    let harness = Arc::new(CustomCompactHarness::default());
    let transport = PtyTransport::default();
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);

    transport.compact(&session).await.unwrap();

    assert_eq!(
        harness.sent.lock().unwrap().as_slice(),
        ["compact:/compress"]
    );
}

#[tokio::test]
async fn prompt_errors_when_no_harness_is_bound() {
    let transport = PtyTransport::default();
    let err = transport
        .prompt(&SessionId("s_missing".into()), "hi".to_string())
        .await
        .unwrap_err();
    assert!(
        err.message.contains("no harness bound"),
        "got: {}",
        err.message
    );
}

#[derive(Default)]
struct FlakyPromptHarness {
    calls: AtomicUsize,
}

#[async_trait]
impl HarnessInput for FlakyPromptHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            Err(
                "harness terminal did not become ready within 30s (input prompt never rendered)"
                    .to_string(),
            )
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn inject_turn_retries_transient_prompt_readiness_failures() {
    let session = SessionId("s_retry_prompt".into());
    let harness = Arc::new(FlakyPromptHarness::default());
    let transport = PtyTransport::default();
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 0,
            thread: 0,
            total: 0,
        },
        dms: vec![],
        threads: vec![],
        dm_message_ids: vec![],
        thread_message_ids: vec![],
        message_ids: vec![],
    };

    transport.inject_turn(&session, &batch).await.unwrap();

    assert_eq!(harness.calls.load(Ordering::SeqCst), 2);
}

struct StructuredProviderLimitHarness;

#[async_trait]
impl HarnessInput for StructuredProviderLimitHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        Err(
            "__nexus_opencode_provider_error__:{\"providerError\":{\"reason\":\"rate_limit\",\"retryAfterMs\":1200,\"provider\":\"openrouter\",\"model\":\"free-model\"}}"
                .to_string(),
        )
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::Terminal
    }
}

#[tokio::test]
async fn inject_turn_observed_maps_opencode_bridge_provider_error_to_typed_hold() {
    let session = SessionId("s_opencode_limit".into());
    let transport = PtyTransport::default();
    transport.bind(
        session.clone(),
        Arc::new(StructuredProviderLimitHarness) as Arc<dyn HarnessInput>,
    );
    let batch = NexusBatch {
        counts: BatchCounts {
            dms: 0,
            thread: 0,
            total: 0,
        },
        dms: vec![],
        threads: vec![],
        dm_message_ids: vec![],
        thread_message_ids: vec![],
        message_ids: vec![],
    };

    let err = transport
        .inject_turn_observed(
            &session,
            &batch,
            Arc::new(NoopSink),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::Text,
                data: serde_json::json!({ "text": "accepted" }),
            },
        )
        .await
        .expect_err("structured bridge provider errors must not collapse to ContractError");

    let InjectError::ProviderLimit(limit) = err else {
        panic!("expected ProviderLimit, got {err:?}");
    };
    assert_eq!(limit.harness, HarnessId::new("opencode").unwrap());
    assert_eq!(limit.session, session);
    assert_eq!(limit.reason, ProviderLimitReason::RateLimit);
    assert_eq!(limit.provider.as_deref(), Some("openrouter"));
    assert_eq!(limit.model.as_deref(), Some("free-model"));
    assert_eq!(limit.source, "opencode_plugin_bridge");
    assert!(limit.reset_hint.is_some());
}

#[test]
fn unclassified_input_does_not_inherit_native_queue_or_interrupt_dispatch() {
    let harness = Arc::new(AcceptedOnlyHarness::default());
    assert_eq!(
        HarnessInput::busy_input_behavior(harness.as_ref()),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    );
    assert!(!HarnessInput::accepts_prompt_while_busy(harness.as_ref()));
    let transport = PtyTransport::default();
    let session = SessionId("s_t543_unclassified".into());
    for recipient in [&session, &SessionId("s_t543_missing".into())] {
        assert_eq!(
            transport.busy_input_behavior(recipient),
            nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
        );
        assert_eq!(
            transport.steer_capability(recipient),
            nexus_contracts::SteerCapability::None
        );
    }
    transport.bind(session.clone(), harness);
    assert_eq!(
        transport.busy_input_behavior(&session),
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    );
    assert!(!transport.accepts_prompt_while_busy(&session));
    assert_eq!(
        transport.steer_capability(&session),
        nexus_contracts::SteerCapability::None
    );
}
