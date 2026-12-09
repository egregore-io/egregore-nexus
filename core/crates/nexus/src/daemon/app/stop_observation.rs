//! Bounded observation after an explicit Stop. Acknowledgment is never native-idle proof.
use std::sync::Arc;
use std::time::Duration;

use nexus_contracts::{AgentTurnExecutionPort, SessionId, TurnObservation, TurnState};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::AppState;
use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;

pub(crate) const STOP_OBSERVATION_WINDOW: Duration = Duration::from_secs(2);
const STOP_OBSERVATION_POLL: Duration = Duration::from_millis(10);

/// Correlation metadata only. Untrusted client identifiers are hashed before logging.
#[derive(Clone)]
pub(crate) struct StopDiagnostic {
    pub(crate) stop_id: String,
    session_id: String,
}
impl StopDiagnostic {
    pub(crate) fn new(session: &SessionId, key: &str) -> Self {
        use sha2::{Digest, Sha256};
        let digest = format!("{:x}", Sha256::digest(key.as_bytes()));
        Self {
            stop_id: digest[..16].into(),
            session_id: session.0.clone(),
        }
    }
    pub(crate) fn record(&self, phase: &'static str) {
        tracing::info!(target: "nexus::stop_timing", phase, at_ms=nexus_common::now(),
            stop_id=%self.stop_id, session_id=%self.session_id, "explicit Stop timing");
    }
}
tokio::task_local! {
    static STOP_DIAGNOSTIC: StopDiagnostic;
}
pub(crate) async fn with_stop_diagnostic<F: std::future::Future>(
    diagnostic: StopDiagnostic,
    future: F,
) -> F::Output {
    STOP_DIAGNOSTIC.scope(diagnostic, future).await
}
pub(crate) fn record_interrupt_write() {
    let _ = STOP_DIAGNOSTIC.try_with(|diagnostic| diagnostic.record("stop.interrupt_written"));
}

/// Dropping before interrupt admission cancels this watch; successful Stop retains a bounded task.
pub(crate) struct FastStopObservation(Option<JoinHandle<()>>);
impl FastStopObservation {
    pub(crate) fn retain(mut self) {
        self.0.take();
    }
}
impl Drop for FastStopObservation {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

impl AppState {
    /// Override the per-attempt prompt execution timeout for test harnesses.
    pub fn with_prompt_execution_timeout(mut self, timeout: Duration) -> Self {
        self.prompt_execution_timeout = Some(timeout);
        self
    }

    pub(crate) fn begin_fast_stop_observation(
        &self,
        session: &SessionId,
        before: &TurnObservation,
        diagnostic: &StopDiagnostic,
    ) -> FastStopObservation {
        self.agent.request_fast_turn_observation(session);
        let publisher = self.ws.gateway_stream_publisher();
        if before.stamp.is_none() {
            return FastStopObservation(None);
        }
        let agent = self.agent.clone();
        let session = session.clone();
        let before = before.clone();
        let shutdown = self.acp_channel_shutdown.clone();
        let store = self.store.clone();
        let wiring = self.loop_wiring.clone();
        let queue_wake: StopQueueWake = Arc::new(move |session| {
            // Wake the existing authoritative queues; never copy or re-enqueue input.
            store.notify_command_intent_inserted();
            if let Some(wiring) = &wiring {
                wiring.ring(session);
            }
        });
        FastStopObservation(Some(tokio::spawn(watch_stop_observation(
            agent,
            session,
            before,
            publisher,
            shutdown,
            Some(diagnostic.clone()),
            Some(queue_wake),
        ))))
    }
}

pub(crate) type StopQueueWake = Arc<dyn Fn(&SessionId) + Send + Sync>;

pub(crate) async fn watch_stop_observation(
    agent: Arc<dyn AgentTurnExecutionPort>,
    session: SessionId,
    before: TurnObservation,
    publisher: Option<GatewayStreamPublisher>,
    shutdown: CancellationToken,
    diagnostic: Option<StopDiagnostic>,
    queue_wake: Option<StopQueueWake>,
) {
    let Some(expected) = before.stamp else {
        return;
    };
    if expected.owner.is_empty() || expected.revision > 9_007_199_254_740_991 {
        return;
    }
    let deadline = tokio::time::Instant::now() + STOP_OBSERVATION_WINDOW;
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let current = agent.observe_turn(&session);
        let Some(stamp) = current.stamp.as_ref() else {
            return;
        };
        // A replaced/regressed observation cannot finish the stopped owner's work.
        if stamp.revision > 9_007_199_254_740_991
            || stamp.owner != expected.owner
            || stamp.revision < expected.revision
            || current.state == TurnState::Unavailable
        {
            return;
        }
        if stamp.revision > expected.revision && current.state == TurnState::VerifiedIdle {
            if let Some(diagnostic) = &diagnostic {
                diagnostic.record("stop.native_idle_observed");
            }
            if let Some(publisher) = &publisher {
                publisher.publish_turn_observation_with_stop_id(
                    &session.0,
                    current,
                    diagnostic.as_ref().map(|d| d.stop_id.clone()),
                );
                if let Some(diagnostic) = &diagnostic {
                    diagnostic.record("stop.idle_published");
                }
            }
            if let Some(wake) = &queue_wake {
                wake(&session);
                if let Some(diagnostic) = &diagnostic {
                    diagnostic.record("stop.queued_work_woken");
                }
            }
            return;
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep_until(deadline) => {
                if let Some(diagnostic) = &diagnostic { diagnostic.record("stop.native_idle_timeout"); }
                return;
            },
            _ = tokio::time::sleep(STOP_OBSERVATION_POLL) => {},
        }
    }
}
