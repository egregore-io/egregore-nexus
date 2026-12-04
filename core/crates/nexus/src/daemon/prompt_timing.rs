//! Step-by-step latency instrumentation for operator prompts (`harness.prompt`).
//!
//! Zero heap allocation on the hot path beyond a single `Arc<PromptTiming>` per claimed
//! prompt attempt, lock-free microsecond milestone recording (`compare_exchange`), and emission
//! of at most one structured `tracing` event when total latency meets
//! [`SLOW_PROMPT_THRESHOLD_MS`] or `NEXUS_PROMPT_TIMING=1`/`true`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

/// Total latency (ms) at or above which a prompt delivery emits an `info` timing log.
pub const SLOW_PROMPT_THRESHOLD_MS: u64 = 500;
/// Total latency (ms) at or above which a prompt delivery escalates to a `warn` timing log.
pub const WARN_PROMPT_THRESHOLD_MS: u64 = 2_000;

/// Returns whether verbose per-prompt timing logs are enabled via `NEXUS_PROMPT_TIMING`.
pub fn verbose_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("NEXUS_PROMPT_TIMING")
            .ok()
            .is_some_and(|raw| {
                let v = raw.trim();
                v == "1" || v.eq_ignore_ascii_case("true")
            })
    })
}

tokio::task_local! {
    /// Active prompt timing context scoped around a single prompt execution attempt.
    pub static ACTIVE_PROMPT_TIMING: Arc<PromptTiming>;
}

/// Computed step-by-step millisecond deltas for one prompt attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptTimingSnapshot {
    pub queue_wait_ms: u64,
    pub claim_to_start_ms: u64,
    pub start_to_paste_ms: Option<u64>,
    pub paste_to_composer_ms: Option<u64>,
    pub composer_to_enter_ms: Option<u64>,
    pub enter_to_confirm_ms: Option<u64>,
    pub total_ms: u64,
}

/// Lock-free latency tracker for one durable operator prompt attempt.
pub struct PromptTiming {
    command_id: String,
    session_id: OnceLock<String>,
    harness: OnceLock<String>,
    queued_at_ms: i64,
    claimed_at_ms: i64,
    started_at_ms: i64,
    started_mono: Instant,
    // Encoded as `microseconds.saturating_add(1)` so `0` unambiguously means unset.
    paste_written_us: AtomicU64,
    composer_verified_us: AtomicU64,
    enter_sent_us: AtomicU64,
    confirmed_us: AtomicU64,
    logged: AtomicBool,
}

impl PromptTiming {
    /// Create a new timing tracker for a claimed prompt attempt starting now.
    pub fn new(
        command_id: impl Into<String>,
        queued_at_ms: i64,
        claimed_at_ms: Option<i64>,
        started_at_ms: i64,
    ) -> Self {
        Self::new_with_started_mono(
            command_id,
            queued_at_ms,
            claimed_at_ms,
            started_at_ms,
            Instant::now(),
        )
    }

    /// Create a new timing tracker with an explicit monotonic start instant.
    pub fn new_with_started_mono(
        command_id: impl Into<String>,
        queued_at_ms: i64,
        claimed_at_ms: Option<i64>,
        started_at_ms: i64,
        started_mono: Instant,
    ) -> Self {
        Self {
            command_id: command_id.into(),
            session_id: OnceLock::new(),
            harness: OnceLock::new(),
            queued_at_ms,
            claimed_at_ms: claimed_at_ms.unwrap_or(started_at_ms),
            started_at_ms,
            started_mono,
            paste_written_us: AtomicU64::new(0),
            composer_verified_us: AtomicU64::new(0),
            enter_sent_us: AtomicU64::new(0),
            confirmed_us: AtomicU64::new(0),
            logged: AtomicBool::new(false),
        }
    }

    /// Record the resolved target session and harness once known (first-write-wins).
    pub fn set_target(&self, session_id: &str, harness: &str) {
        let _ = self.session_id.set(session_id.to_owned());
        let _ = self.harness.set(harness.to_owned());
    }

    /// Mark the paste write milestone at `Instant::now()` (first-write-wins).
    pub fn mark_paste_written(&self) {
        record_slot(&self.paste_written_us, self.started_mono);
    }

    /// Mark the composer-ink-verified milestone at `Instant::now()` (first-write-wins).
    pub fn mark_composer_verified(&self) {
        record_slot(&self.composer_verified_us, self.started_mono);
    }

    /// Mark the first Enter key write milestone at `Instant::now()` (first-write-wins).
    pub fn mark_enter_sent(&self) {
        record_slot(&self.enter_sent_us, self.started_mono);
    }

    /// Mark the confirmation/completion milestone at `Instant::now()` (first-write-wins).
    pub fn mark_confirmed(&self) {
        record_slot(&self.confirmed_us, self.started_mono);
    }

    /// Mark the paste write milestone at an explicit monotonic instant (first-write-wins).
    pub fn mark_paste_written_at(&self, at: Instant) {
        record_slot_at(&self.paste_written_us, self.started_mono, at);
    }

    /// Mark the composer-ink-verified milestone at an explicit monotonic instant (first-write-wins).
    pub fn mark_composer_verified_at(&self, at: Instant) {
        record_slot_at(&self.composer_verified_us, self.started_mono, at);
    }

    /// Mark the first Enter key write milestone at an explicit monotonic instant (first-write-wins).
    pub fn mark_enter_sent_at(&self, at: Instant) {
        record_slot_at(&self.enter_sent_us, self.started_mono, at);
    }

    /// Mark the confirmation milestone at an explicit monotonic instant (first-write-wins).
    pub fn mark_confirmed_at(&self, at: Instant) {
        record_slot_at(&self.confirmed_us, self.started_mono, at);
    }

    /// Compute the step-by-step latency snapshot as of `Instant::now()`.
    pub fn snapshot(&self) -> PromptTimingSnapshot {
        self.snapshot_at(Instant::now())
    }

    /// Compute the step-by-step latency snapshot using `fallback_now` if confirmation was not set.
    pub fn snapshot_at(&self, fallback_now: Instant) -> PromptTimingSnapshot {
        let queue_wait_ms = u64::try_from(
            self.claimed_at_ms
                .saturating_sub(self.queued_at_ms)
                .max(0),
        )
        .unwrap_or(0);
        let claim_to_start_ms = u64::try_from(
            self.started_at_ms
                .saturating_sub(self.claimed_at_ms)
                .max(0),
        )
        .unwrap_or(0);

        let paste_us = read_slot_us(&self.paste_written_us);
        let composer_us = read_slot_us(&self.composer_verified_us);
        let enter_us = read_slot_us(&self.enter_sent_us);
        let confirmed_us = read_slot_us(&self.confirmed_us).unwrap_or_else(|| {
            u64::try_from(
                fallback_now
                    .saturating_duration_since(self.started_mono)
                    .as_micros(),
            )
            .unwrap_or(u64::MAX)
        });

        let start_to_paste_ms = paste_us.map(|p| p / 1_000);
        let paste_to_composer_ms = match (paste_us, composer_us) {
            (Some(p), Some(c)) => Some(c.saturating_sub(p) / 1_000),
            _ => None,
        };
        let composer_to_enter_ms = match (composer_us, enter_us) {
            (Some(c), Some(e)) => Some(e.saturating_sub(c) / 1_000),
            _ => None,
        };
        let enter_to_confirm_ms = enter_us.map(|e| confirmed_us.saturating_sub(e) / 1_000);
        let total_ms = queue_wait_ms
            .saturating_add(claim_to_start_ms)
            .saturating_add(confirmed_us / 1_000);

        PromptTimingSnapshot {
            queue_wait_ms,
            claim_to_start_ms,
            start_to_paste_ms,
            paste_to_composer_ms,
            composer_to_enter_ms,
            enter_to_confirm_ms,
            total_ms,
        }
    }

    /// Return whether `total_ms` qualifies for logging under `verbose`.
    pub fn should_log(total_ms: u64, verbose: bool) -> bool {
        total_ms >= SLOW_PROMPT_THRESHOLD_MS || verbose
    }

    /// Return whether a log event was already emitted for this attempt.
    pub fn was_logged(&self) -> bool {
        self.logged.load(Ordering::Acquire)
    }

    /// Finalize the timing tracker and emit at most one structured timing log if gated on.
    ///
    /// Returns `true` if this call emitted the log event.
    pub fn finish_and_log(&self, outcome: &str) -> bool {
        self.finish_and_log_with_verbose(outcome, verbose_enabled())
    }

    /// Finalize the timing tracker with an explicit `verbose` override (useful in unit tests).
    ///
    /// Returns `true` if this call emitted the log event.
    pub fn finish_and_log_with_verbose(&self, outcome: &str, verbose: bool) -> bool {
        self.mark_confirmed();
        if self.logged.swap(true, Ordering::AcqRel) {
            return false;
        }
        let snapshot = self.snapshot();
        if !Self::should_log(snapshot.total_ms, verbose) {
            return false;
        }
        let session_id = self.session_id.get().map_or("unknown", String::as_str);
        let harness = self.harness.get().map_or("unknown", String::as_str);
        if snapshot.total_ms >= WARN_PROMPT_THRESHOLD_MS {
            tracing::warn!(
                target: "nexus::prompt_timing",
                command_id = %self.command_id,
                session_id = %session_id,
                harness = %harness,
                outcome = %outcome,
                total_ms = snapshot.total_ms,
                queue_wait_ms = snapshot.queue_wait_ms,
                claim_to_start_ms = snapshot.claim_to_start_ms,
                start_to_paste_ms = ?snapshot.start_to_paste_ms,
                paste_to_composer_ms = ?snapshot.paste_to_composer_ms,
                composer_to_enter_ms = ?snapshot.composer_to_enter_ms,
                enter_to_confirm_ms = ?snapshot.enter_to_confirm_ms,
                "slow prompt delivery"
            );
        } else {
            tracing::info!(
                target: "nexus::prompt_timing",
                command_id = %self.command_id,
                session_id = %session_id,
                harness = %harness,
                outcome = %outcome,
                total_ms = snapshot.total_ms,
                queue_wait_ms = snapshot.queue_wait_ms,
                claim_to_start_ms = snapshot.claim_to_start_ms,
                start_to_paste_ms = ?snapshot.start_to_paste_ms,
                paste_to_composer_ms = ?snapshot.paste_to_composer_ms,
                composer_to_enter_ms = ?snapshot.composer_to_enter_ms,
                enter_to_confirm_ms = ?snapshot.enter_to_confirm_ms,
                "prompt delivery timing"
            );
        }
        true
    }
}

fn record_slot(slot: &AtomicU64, started: Instant) {
    if slot.load(Ordering::Relaxed) != 0 {
        return;
    }
    record_slot_at(slot, started, Instant::now());
}

fn record_slot_at(slot: &AtomicU64, started: Instant, at: Instant) {
    if slot.load(Ordering::Relaxed) != 0 {
        return;
    }
    let us = u64::try_from(at.saturating_duration_since(started).as_micros())
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    let _ = slot.compare_exchange(0, us, Ordering::AcqRel, Ordering::Acquire);
}

fn read_slot_us(slot: &AtomicU64) -> Option<u64> {
    match slot.load(Ordering::Acquire) {
        0 => None,
        encoded => Some(encoded - 1),
    }
}

/// Return the task-local [`PromptTiming`] if currently inside a prompt attempt.
pub fn current() -> Option<Arc<PromptTiming>> {
    ACTIVE_PROMPT_TIMING.try_with(Arc::clone).ok()
}

/// Record the paste write milestone on the active prompt timing, if any.
pub fn record_paste_written() {
    let _ = ACTIVE_PROMPT_TIMING.try_with(|t| t.mark_paste_written());
}

/// Record the composer-ink-verified milestone on the active prompt timing, if any.
pub fn record_composer_verified() {
    let _ = ACTIVE_PROMPT_TIMING.try_with(|t| t.mark_composer_verified());
}

/// Record the first Enter key write milestone on the active prompt timing, if any.
pub fn record_enter_sent() {
    let _ = ACTIVE_PROMPT_TIMING.try_with(|t| t.mark_enter_sent());
}

/// Record the confirmation milestone on the active prompt timing, if any.
pub fn record_confirmed() {
    let _ = ACTIVE_PROMPT_TIMING.try_with(|t| t.mark_confirmed());
}
