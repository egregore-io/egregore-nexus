use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use nexus::daemon::pty_transport::PtyTransport;
use nexus_contracts::batch::{BatchCounts, BatchMessage, NexusBatch};
use nexus_contracts::ids::{MessageId, SessionId};
use nexus_contracts::ports::{AgentTurnExecutionPort, EventSink, InjectError};
use nexus_contracts::{AgentUpdateKind, Kind, Scope, WsEvent};
use nexus_pty::{
    headed_operator_action_deferred_error, headed_pre_entry_deferred_error, HarnessInput,
    TurnAcceptanceObserver, TurnCompletionEvidence,
};

struct NoopSink;

#[async_trait]
impl EventSink for NoopSink {
    async fn emit(&self, _: WsEvent) {}
}

struct ScriptedDeferredHarness {
    calls: AtomicUsize,
    error: String,
}

#[async_trait]
impl HarnessInput for ScriptedDeferredHarness {
    async fn send_turn(&self, _text: &str) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(self.error.clone())
    }

    async fn send_turn_observed(
        &self,
        _text: &str,
        _observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(self.error.clone())
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::Terminal
    }
}

fn sample_batch(id: &str) -> NexusBatch {
    NexusBatch {
        counts: BatchCounts {
            dms: 1,
            thread: 0,
            total: 1,
        },
        dms: vec![BatchMessage {
            id: MessageId(id.into()),
            from: "kane".into(),
            kind: Kind::Agent,
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: "ping".into(),
            truncated: false,
            auto_reply: false,
            via: None,
            node: None,
            relay: None,
        }],
        threads: vec![],
        dm_message_ids: vec![MessageId(id.into())],
        thread_message_ids: vec![],
        message_ids: vec![MessageId(id.into())],
    }
}

#[tokio::test]
async fn fault1_prompt_timeout_deferred_maps_immediately_with_5s_backoff() {
    let session = SessionId("s_fault1_prompt_defer".into());
    let harness = Arc::new(ScriptedDeferredHarness {
        calls: AtomicUsize::new(0),
        error: headed_pre_entry_deferred_error(
            "headed raw PTY input prompt never rendered within 30s",
        ),
    });
    let transport = PtyTransport::default();
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);

    let err = transport
        .inject_turn_observed(
            &session,
            &sample_batch("m_prompt_defer"),
            Arc::new(NoopSink),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({}),
            },
        )
        .await
        .expect_err("must return Deferred");

    assert_eq!(
        harness.calls.load(Ordering::SeqCst),
        1,
        "deferred prompt-readiness error must not trigger transport inner prompt-retry loop"
    );
    match err {
        InjectError::Deferred {
            session: got,
            reason,
            retry_after_ms,
        } => {
            assert_eq!(got, session);
            assert!(
                reason.contains("input prompt never rendered"),
                "got: {reason}"
            );
            assert_eq!(
                retry_after_ms,
                Some(5_000),
                "prompt-not-ready deferral must use 5s backoff to avoid hot-spinning"
            );
        }
        other => panic!("expected InjectError::Deferred, got: {other:?}"),
    }
}

#[tokio::test]
async fn fault1_operator_action_deferred_maps_immediately_to_hold_with_10s_backoff() {
    let session = SessionId("s_fault1_signin_hold".into());
    let harness = Arc::new(ScriptedDeferredHarness {
        calls: AtomicUsize::new(0),
        error: headed_operator_action_deferred_error("sign in to harness"),
    });
    let transport = PtyTransport::default();
    transport.bind(session.clone(), harness.clone() as Arc<dyn HarnessInput>);

    let err = transport
        .inject_turn_observed(
            &session,
            &sample_batch("m_signin_hold"),
            Arc::new(NoopSink),
            WsEvent::AgentUpdate {
                session_id: session.clone(),
                kind: AgentUpdateKind::UserInput,
                data: serde_json::json!({}),
            },
        )
        .await
        .expect_err("must return OperatorActionHold");

    assert_eq!(harness.calls.load(Ordering::SeqCst), 1);
    match err {
        InjectError::OperatorActionHold {
            session: got,
            reason,
            retry_after_ms,
        } => {
            assert_eq!(got, session);
            assert!(reason.contains("operator action required"), "got: {reason}");
            assert_eq!(retry_after_ms, Some(10_000));
        }
        other => panic!("expected InjectError::OperatorActionHold, got: {other:?}"),
    }
}
