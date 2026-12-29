//! Operator-first input lanes for harnesses whose native input is a single lane.
//!
//! Operator Lens (operator) prompts take a harness's input lane ahead of bus input that has not
//! been written yet. A lane is held only while one input is written and its in-context receipt
//! arrives, never while a harness turn runs.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::sync::{Mutex, Notify, OwnedMutexGuard};

tokio::task_local! {
    static OPERATOR_PROMPT: ();
}

/// Run `future` as an operator (Lens) prompt: inputs it reaches take their lane first.
pub async fn as_operator_prompt<F: Future>(future: F) -> F::Output {
    OPERATOR_PROMPT.scope((), future).await
}

/// Whether the current task is delivering an operator (Lens) prompt.
pub fn is_operator_prompt() -> bool {
    OPERATOR_PROMPT.try_with(|_| ()).is_ok()
}

/// What the command worker tells a harness about the durable Lens prompt attempt it is running.
#[derive(Clone)]
pub struct OperatorAttempt {
    /// The attempt's report deadline: past it the command worker settles the prompt as delivery
    /// outcome unknown. A harness reports a prompt it is still delivering before this instant.
    pub deadline: std::time::Instant,
    /// Puts the command back to pending (retried) when a prompt reported as natively queued
    /// later ends with nothing submitted: its paste was taken back. Returns the backoff after
    /// which the command is pending again (repeated retries of one command wait longer), so
    /// the harness can keep the Lens prompt's place in its input lane until then.
    pub requeue: Arc<dyn Fn() -> std::time::Duration + Send + Sync>,
}

tokio::task_local! {
    static OPERATOR_ATTEMPT: OperatorAttempt;
    static OPERATOR_STOP_FENCE: OperatorStopFence;
}

/// Per-attempt Stop fence bound to the target session and the epoch claimed before transport entry.
#[derive(Clone)]
pub(crate) struct OperatorStopFence {
    fence: Arc<crate::daemon::app::SessionStopFence>,
    session_id: String,
    claimed_epoch: u64,
}

impl OperatorStopFence {
    pub(crate) fn new(
        fence: Arc<crate::daemon::app::SessionStopFence>,
        session_id: String,
        claimed_epoch: u64,
    ) -> Self {
        Self {
            fence,
            session_id,
            claimed_epoch,
        }
    }

    pub(crate) fn is_tripped(&self) -> bool {
        self.fence
            .was_interrupted_since(&self.session_id, self.claimed_epoch)
    }

    pub(crate) fn should_defer_for_restart(&self) -> bool {
        self.fence
            .should_defer_for_restart(&self.session_id, self.claimed_epoch)
    }

    pub(crate) fn with_idle<T>(&self, f: impl FnOnce() -> T) -> Result<T, String> {
        match self
            .fence
            .with_idle_since_outcome(&self.session_id, self.claimed_epoch, f)
        {
            Ok(value) => Ok(value),
            Err(crate::daemon::app::StopFenceTrip::Restarting) => Err(
                nexus_pty::headed_pre_entry_deferred_error("runtime restart in progress"),
            ),
            Err(crate::daemon::app::StopFenceTrip::Stopped) => {
                Err(PRE_WRITE_INTERRUPTED_ERROR.to_string())
            }
        }
    }
}

/// Typed pre-write Stop fence error so callers know zero bytes reached the native terminal.
pub(crate) const PRE_WRITE_INTERRUPTED_ERROR: &str =
    "headed_pre_write_interrupted: prompt interrupted before reply";

pub(crate) fn post_paste_interrupted_error(composer_cleared: bool) -> String {
    format!("headed_post_paste_interrupted:composer_cleared={composer_cleared}")
}

pub(crate) fn parse_post_paste_interrupted_error(error: &str) -> Option<bool> {
    match error {
        "headed_post_paste_interrupted:composer_cleared=true" => Some(true),
        "headed_post_paste_interrupted:composer_cleared=false" => Some(false),
        _ => None,
    }
}

/// Run `future` (one durable Lens prompt attempt) with its [`OperatorAttempt`].
pub async fn with_operator_attempt<F: Future>(attempt: OperatorAttempt, future: F) -> F::Output {
    OPERATOR_ATTEMPT.scope(attempt, future).await
}

/// Run `future` with a per-session Stop fence checked and locked around native PTY writes.
pub(crate) async fn with_operator_stop_fence<F: Future>(
    stop_fence: OperatorStopFence,
    future: F,
) -> F::Output {
    OPERATOR_STOP_FENCE.scope(stop_fence, future).await
}

/// The durable Lens prompt attempt the current task runs, if any.
pub fn operator_attempt() -> Option<OperatorAttempt> {
    OPERATOR_ATTEMPT.try_with(Clone::clone).ok()
}

/// The active Stop fence for the current durable operator prompt attempt, if any.
pub(crate) fn operator_stop_fence() -> Option<OperatorStopFence> {
    OPERATOR_STOP_FENCE.try_with(Clone::clone).ok()
}

/// A FIFO input lane in which operator prompts go ahead of bus input still waiting for it.
#[derive(Default)]
pub struct OperatorFirstLane {
    lane: Arc<Mutex<()>>,
    operator_waiting: AtomicUsize,
    released: Notify,
}

impl OperatorFirstLane {
    /// Take the lane for the current task: operators first, bus input yields to every waiting
    /// operator before and after it acquires the lane.
    pub async fn lock(&self) -> OwnedMutexGuard<()> {
        if is_operator_prompt() {
            self.lock_operator().await
        } else {
            self.lock_bus().await
        }
    }

    pub(crate) async fn lock_operator(&self) -> OwnedMutexGuard<()> {
        struct Ticket<'a>(&'a OperatorFirstLane);
        impl Drop for Ticket<'_> {
            fn drop(&mut self) {
                self.0.operator_waiting.fetch_sub(1, Ordering::SeqCst);
                self.0.released.notify_waiters();
            }
        }
        self.operator_waiting.fetch_add(1, Ordering::SeqCst);
        let ticket = Ticket(self);
        let guard = self.lane.clone().lock_owned().await;
        drop(ticket);
        guard
    }

    pub async fn lock_bus(&self) -> OwnedMutexGuard<()> {
        loop {
            loop {
                let released = self.released.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                if self.operator_waiting.load(Ordering::SeqCst) == 0 {
                    break;
                }
                released.await;
            }
            let guard = self.lane.clone().lock_owned().await;
            if self.operator_waiting.load(Ordering::SeqCst) == 0 {
                return guard;
            }
        }
    }
}
