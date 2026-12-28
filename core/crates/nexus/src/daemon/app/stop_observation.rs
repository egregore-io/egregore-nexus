//! Bounded observation after an explicit Stop. Acknowledgment is never native-idle proof.
use std::sync::Arc;
use std::time::Duration;

use nexus_contracts::{AgentTurnExecutionPort, SessionId, TurnObservation, TurnState};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::AppState;
use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use crate::WsSink;

pub(crate) const STOP_OBSERVATION_WINDOW: Duration = Duration::from_secs(10);
pub(crate) const STOP_ERROR_SETTLE_WINDOW: Duration = Duration::from_secs(2);
pub(crate) const STOP_ERROR_SETTLE_POLL: Duration = Duration::from_millis(20);
const STOP_OBSERVATION_FAST_PHASE: Duration = Duration::from_secs(2);
const STOP_OBSERVATION_POLL: Duration = Duration::from_millis(10);
const STOP_OBSERVATION_SLOW_POLL: Duration = Duration::from_millis(50);

/// Correlation metadata only. Untrusted client identifiers are hashed before logging.
#[derive(Clone)]
pub(crate) struct StopDiagnostic {
    pub(crate) stop_id: String,
    session_id: String,
}
impl StopDiagnostic {
    pub(crate) fn new(session: &SessionId, key: &str) -> Self {
        Self::with_action_id(session, None, key)
    }

    /// Preserve a valid caller-supplied action/trace ID directly so Gateway, daemon, logs, and
    /// stop observation events share one ID. Only fall back to a hashed digest when absent.
    pub(crate) fn with_action_id(
        session: &SessionId,
        action_id: Option<&str>,
        fallback_key: &str,
    ) -> Self {
        let stop_id = nexus_contracts::normalize_action_id(action_id).unwrap_or_else(|| {
            use sha2::{Digest, Sha256};
            let digest = format!("{:x}", Sha256::digest(fallback_key.as_bytes()));
            digest[..16].into()
        });
        Self {
            stop_id,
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

struct PendingStopObservationGuard {
    pending: Arc<std::sync::Mutex<std::collections::HashMap<String, u64>>>,
    session_id: String,
    token: u64,
}

impl Drop for PendingStopObservationGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.pending.lock() {
            if map.get(&self.session_id).copied() == Some(self.token) {
                map.remove(&self.session_id);
            }
        }
    }
}

/// Dropping before interrupt admission cancels this watch; successful Stop retains a bounded task.
pub(crate) struct FastStopObservation {
    task: Option<JoinHandle<()>>,
    early_guard: Option<PendingStopObservationGuard>,
}
impl FastStopObservation {
    pub(crate) fn retain(mut self) {
        self.task.take();
        // Ownership of cleanup stays with the spawned task's own guard; disarm the early guard
        // by detaching its token before drop so we don't clear the active entry.
        if let Some(mut guard) = self.early_guard.take() {
            guard.token = 0;
        }
    }
}
impl Drop for FastStopObservation {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        // `early_guard` drops here and removes the session token synchronously if not retained.
    }
}

impl AppState {
    /// Override the per-attempt prompt execution timeout for test harnesses.
    pub fn with_prompt_execution_timeout(mut self, timeout: Duration) -> Self {
        self.prompt_execution_timeout = Some(timeout);
        self
    }

    /// Override the bounded settle wait after an explicit Stop adapter error (used by tests).
    pub fn with_stop_error_settle_window(mut self, window: Duration) -> Self {
        self.stop_error_settle_window = Some(window);
        self
    }

    pub(crate) fn stop_error_settle_window(&self) -> Duration {
        self.stop_error_settle_window
            .unwrap_or(STOP_ERROR_SETTLE_WINDOW)
    }

    pub(crate) fn has_pending_stop_observation(&self, session: &SessionId) -> bool {
        self.pending_stop_observations
            .lock()
            .is_ok_and(|map| map.contains_key(&session.0))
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
            return FastStopObservation {
                task: None,
                early_guard: None,
            };
        }
        let token = self
            .pending_stop_observation_seq
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if let Ok(mut map) = self.pending_stop_observations.lock() {
            map.insert(session.0.clone(), token);
        }
        let task_guard = PendingStopObservationGuard {
            pending: self.pending_stop_observations.clone(),
            session_id: session.0.clone(),
            token,
        };
        let early_guard = PendingStopObservationGuard {
            pending: self.pending_stop_observations.clone(),
            session_id: session.0.clone(),
            token,
        };
        let agent = self.agent.clone();
        let session = session.clone();
        let before = before.clone();
        let shutdown = self.acp_channel_shutdown.clone();
        let store = self.store.clone();
        let wiring = self.loop_wiring.clone();
        let ws = self.ws.clone();
        let expected_turn_id = ws.active_foreground_turn_id(&session);
        ws.mark_foreground_stop_requested(&session, expected_turn_id.as_deref());
        let diagnostic = diagnostic.clone();
        let queue_wake: StopQueueWake = Arc::new(move |session| {
            // Wake the existing authoritative queues; never copy or re-enqueue input.
            store.notify_command_intent_inserted();
            if let Some(wiring) = &wiring {
                wiring.ring(session);
            }
        });
        FastStopObservation {
            task: Some(tokio::spawn(async move {
                let _pending_guard = task_guard;
                watch_stop_observation_with_sink(
                    agent,
                    session,
                    before,
                    publisher,
                    shutdown,
                    Some(diagnostic),
                    Some(queue_wake),
                    Some(ws),
                    expected_turn_id,
                )
                .await;
            })),
            early_guard: Some(early_guard),
        }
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
    watch_stop_observation_with_sink(
        agent,
        session,
        before,
        publisher,
        shutdown,
        diagnostic,
        queue_wake,
        None,
        None,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn watch_stop_observation_with_sink(
    agent: Arc<dyn AgentTurnExecutionPort>,
    session: SessionId,
    before: TurnObservation,
    publisher: Option<GatewayStreamPublisher>,
    shutdown: CancellationToken,
    diagnostic: Option<StopDiagnostic>,
    queue_wake: Option<StopQueueWake>,
    ws: Option<WsSink>,
    expected_turn_id: Option<String>,
) {
    let Some(expected) = before.stamp else {
        return;
    };
    if expected.owner.is_empty() || expected.revision > 9_007_199_254_740_991 {
        return;
    }
    let started = tokio::time::Instant::now();
    let deadline = started + STOP_OBSERVATION_WINDOW;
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
        if (stamp.revision > expected.revision || before.state != TurnState::VerifiedIdle)
            && current.state == TurnState::VerifiedIdle
        {
            if let Some(diagnostic) = &diagnostic {
                diagnostic.record("stop.native_idle_observed");
            }
            if let Some(ws) = &ws {
                // Guarantee a definite TurnEnd scoped strictly to the stopped turn (never touching
                // a newer turn B) and immediate Presence::Busy -> Presence::Online sync.
                ws.confirm_foreground_turn_idle_for_turn(
                    &session,
                    expected_turn_id.as_deref(),
                    Some("interrupted"),
                )
                .await;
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
        let poll_interval = if started.elapsed() < STOP_OBSERVATION_FAST_PHASE {
            STOP_OBSERVATION_POLL
        } else {
            STOP_OBSERVATION_SLOW_POLL
        };
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep_until(deadline) => {
                if let Some(diagnostic) = &diagnostic { diagnostic.record("stop.native_idle_timeout"); }
                return;
            },
            _ = tokio::time::sleep(poll_interval) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_diagnostic_preserves_caller_action_id_without_rehashing() {
        let session = SessionId("s_test".into());
        let diag = StopDiagnostic::with_action_id(&session, Some("tr_caller_action_1"), "fallback");
        assert_eq!(diag.stop_id, "tr_caller_action_1");

        let fallback = StopDiagnostic::with_action_id(&session, None, "fallback_key");
        assert_eq!(fallback.stop_id.len(), 16);
        assert!(fallback.stop_id.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_ne!(fallback.stop_id, "fallback_key");

        let invalid = StopDiagnostic::with_action_id(&session, Some("bad id!"), "fallback_key");
        assert_eq!(invalid.stop_id, fallback.stop_id);
    }
}
