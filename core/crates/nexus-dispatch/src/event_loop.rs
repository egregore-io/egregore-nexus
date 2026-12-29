//! The per-agent event loop (spec §2.3 / §2.4). One long-lived task per `kind=agent` session:
//! park on the [`Bell`], on wake consult the [`WakePolicy`], and while not held drain the whole
//! pending queue as one batch → build the session-visible bus input event → inject it as a single
//! turn (via the [`AgentTurnExecutionPort`]) with that event emitted at the transport accepted
//! boundary → while awaiting completion, admit newly rung batches through the native input queue
//! or non-destructive native steer when supported → on **observed** normal-turn completion mark its rows
//! delivered → emit `message.delivered` → drain again to absorb arrivals that could not be steered
//! (the turn-end window, §2.4) → re-park. If the bounded completion await elapses (the completion
//! signal was lost) the original batch is **dead-lettered** to the non-delivered `error` state,
//! never falsely marked delivered.
//!
//! Invariants:
//! - **Single consumer per session.** Exactly one loop task per session; it runs one turn at a
//!   time, so per-agent serialization is structural.
//! - **Native scheduling.** Queued inputs settle at their native acceptance boundary; this does not
//!   complete the original turn. Native steer appends to that turn. Other transports keep their
//!   main-turn boundary policy; ordinary mail never cancels work or starts concurrent native turns.
//! - **Crash-safety.** A missed bell is re-driven because the row is still `pending`; the loop
//!   re-rings its own bell on [`spawn`](EventLoop::spawn) to drive anything already queued at
//!   attach time.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use nexus_common::{render_identified_input_for, render_injected_turn_for};
use nexus_contracts::enums::{Kind, Locality, Scope};
use nexus_contracts::ids::{MessageId, ProjectId, SessionId};
use nexus_contracts::message::{Message, Provenance};
use nexus_contracts::{
    AgentTurnExecutionPort, AgentUpdateKind, EventSink, InjectError, NexusBatch, WsEvent,
};
use nexus_store::repos::inbox::{
    Inbox, COMPLETION_TIMEOUT_ERROR_CODE, CONTRACT_ERROR_CODE, DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
    OPERATOR_ACTION_ERROR_CODE, PROVIDER_ERROR_CODE, PROVIDER_LIMIT_ERROR_CODE,
    TARGET_UNREACHABLE_ERROR_CODE,
};
use nexus_store::repos::{DeveloperEvents, Messages, Sessions};
use nexus_store::Store;
use tokio::task::JoinHandle;

use crate::bell::Bell;
use crate::delivery_timing::{delivery_action_with_native_queue, DeliveryAction};
use crate::drain::InboxDrainer;
use crate::wake_policy::{AgentState, WakeDecision, WakePolicy};
use crate::AgentRegistry;

/// Daemon-to-agent delivery is model context, not a human preview. The CLI `listen` path still
/// applies `msg_preview_chars`; the per-agent loop must preserve full bodies so agents do not make
/// decisions from truncated thread/DM input.
const AGENT_DELIVERY_PREVIEW_CHARS: u32 = u32::MAX;

/// Recheck an unavailable original-turn boundary without claiming or replaying
/// queued input. Immediate observer errors must not spin, even under new bells.
const BOUNDARY_RECHECK_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
/// A background settlement's failed batch restore is retried after this long, doubling up to
/// [`HELD_RESTORE_RETRY_MAX`].
const HELD_RESTORE_RETRY_MIN: std::time::Duration = std::time::Duration::from_secs(1);
const HELD_RESTORE_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(30);
/// A failed restore of a held batch keeps the harness's input lane parked at most this long.
const HELD_RESTORE_PARK_MAX: std::time::Duration = std::time::Duration::from_secs(120);

/// Default recheck backoff when a headed TUI prompt is not rendered yet (startup / modal).
const PROMPT_NOT_READY_RECHECK_DELAY: std::time::Duration = std::time::Duration::from_secs(5);
/// Fallback recheck backoff when a headed harness is on a quota/usage-limit screen without a
/// parseable reset time; when a reset timer is armed (`quota_exhausted_timed`), delivery parks
/// completely (zero polling) until the one-shot reset timer rings the lane.
const QUOTA_EXHAUSTED_FALLBACK_RECHECK_DELAY: std::time::Duration =
    std::time::Duration::from_secs(300);
/// Upper bound on repeated `input prompt never rendered` retry backoff so a wedged screen
/// never hammers every 35s for hours.
const PROMPT_NOT_READY_BACKOFF_MAX: std::time::Duration = std::time::Duration::from_secs(300);

/// Default recheck backoff when a headed harness is blocked on an interactive operator-action
/// screen (e.g. sign-in required) so held mail auto-delivers once sign-in completes.
const OPERATOR_ACTION_RECHECK_DELAY: std::time::Duration = std::time::Duration::from_secs(10);

/// Minimum interval between repeated `WARN` logs for the same stalled hold or pre-entry deferral
/// loop so `journalctl` always surfaces a stalled session without flooding on tight retries.
const STALL_WARN_RATE_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Consecutive pre-entry deferrals on the same head-of-line message before promoting from `INFO`
/// to rate-limited `WARN`.
const REPEATED_DEFERRED_WARN_THRESHOLD: u32 = 3;
/// Escalate once per stalled head without changing delivery state or forcing input.
const DEFERRED_ESCALATION_THRESHOLD: u32 = 5;

/// Bounded backoff schedule for supervising failed pre-entry `injecting -> notified` restorations.
/// Only proven pre-entry claims (zero bytes submitted to the harness) may enter this retry loop.
const RESTORE_RETRY_BACKOFFS: &[std::time::Duration] = &[
    std::time::Duration::from_millis(100),
    std::time::Duration::from_millis(250),
    std::time::Duration::from_millis(500),
    std::time::Duration::from_millis(1_000),
    std::time::Duration::from_millis(2_000),
];

/// Bounded backoff schedule for retrying pre-entry storage/claim failures (`mark_notified`,
/// `drain_notified_timed_once`, `claim_batch`) during an active operator-action hold.
const OPERATOR_ACTION_STORAGE_RETRY_BACKOFFS: &[std::time::Duration] = &[
    std::time::Duration::from_millis(100),
    std::time::Duration::from_millis(250),
    std::time::Duration::from_millis(500),
    std::time::Duration::from_millis(1_000),
    std::time::Duration::from_millis(2_000),
];

/// Bounded exponential backoff schedule for failed `claim_batch` retries outside an active
/// operator-action hold (T-1898). Prevents a failing claim from re-ringing the bell in an
/// unbounded hot loop while still retrying transient store contention automatically.
const CLAIM_FAILURE_RETRY_BACKOFFS: &[std::time::Duration] = &[
    std::time::Duration::from_millis(100),
    std::time::Duration::from_millis(250),
    std::time::Duration::from_millis(500),
    std::time::Duration::from_secs(1),
    std::time::Duration::from_secs(2),
    std::time::Duration::from_secs(5),
    std::time::Duration::from_secs(10),
    std::time::Duration::from_secs(30),
];

/// Last-resort backstop await for harness turn-completion. On elapse the batch is dead-lettered
/// (moved to the `error` state), NOT marked delivered. This MUST stay above every adapter's own
/// internal completion bound (e.g., 600s for structured app-server RPC adapters): elapsing CANCELS
/// the inject future, and a mid-statement drop can interrupt the daemon's shared store connection,
/// affecting unrelated command-worker/forwarder statements and dead-lettering already accepted
/// mail. Adapters own the real turn-completion bound and return an ERROR (not cancellation)
/// when it elapses; this outer arm exists only for adapters that hang without one.
pub const DEFAULT_INJECT_COMPLETION_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(660);

/// Retained as a configuration compatibility constant. Provider failures are terminal and this
/// value no longer schedules an automatic retry.
pub const DEFAULT_PROVIDER_LIMIT_COOLDOWN: std::time::Duration =
    std::time::Duration::from_secs(300);

/// Everything one [`EventLoop`] task needs. Cloneable handles only, so the loop owns its own set.
#[derive(Clone)]
pub struct LoopDeps {
    /// The durable store (sole writer); repos are bound per drain.
    pub store: Arc<Store>,
    /// The per-session wake bell (parked on; re-rung on attach).
    pub bell: Bell,
    /// The agent-state registry (Idle/Busy/Paused/Offline) consulted via the [`WakePolicy`].
    pub registry: crate::state::AgentRegistry,
    /// Drives ACP `session/prompt` — injects one drained batch as one turn.
    pub turn_exec: Arc<dyn AgentTurnExecutionPort>,
    /// Broadcast sink for `message.delivered`.
    pub events: Arc<dyn EventSink>,
    /// Project scope.
    pub project: String,
    /// Per-drop cap.
    pub drain_limit: u32,
    /// Per-message preview budget.
    pub preview_chars: u32,
    /// Bounded await for harness turn-completion; on elapse the batch is dead-lettered, not delivered.
    pub completion_timeout: std::time::Duration,
    /// Deprecated compatibility field; retry is explicit and this duration is not scheduled.
    pub provider_limit_default_cooldown: std::time::Duration,
}

/// A spawned per-agent loop. Holds the task handle so the daemon can join/abort it on teardown.
pub struct EventLoop;

impl EventLoop {
    /// Spawn the long-lived loop for one `kind=agent` session. Immediately re-rings the session's
    /// bell so anything already `pending` at attach time (crash-safety) is drained on first park.
    pub fn spawn(session: SessionId, deps: LoopDeps) -> JoinHandle<()> {
        // Re-ring on attach: drive any pre-existing pending rows (a bell missed while detached).
        deps.bell.ring(&session);
        tokio::spawn(async move { run(session, deps).await })
    }
}

/// The loop body. Parks on a bell or a scheduled pre-submission boundary recheck,
/// then drains-injects until the queue is empty. Runs until the task is aborted.
async fn run(session: SessionId, deps: LoopDeps) {
    tracing::info!(
        target: "nexus_dispatch::loop",
        session = %session,
        project = %deps.project,
        "event loop parked (per-agent consumer attached)"
    );
    let mut boundary_recheck_at: Option<tokio::time::Instant> = None;
    let mut operator_action_hold = OperatorActionHoldState::default();
    let mut claim_failure_backoff = ClaimFailureBackoff::default();
    let mut pending_pre_entry_restores = PendingPreEntryRestores::default();
    let mut hold_warn = HoldWarnTracker::default();
    let mut deferred_loop = DeferredLoopTracker::default();
    let mut waiting_on_question = false;
    let agent_label = nexus_store::repos::Sessions::new(&deps.store)
        .find_by_session_id(&session)
        .await
        .ok()
        .flatten()
        .and_then(|row| row.name)
        .unwrap_or_else(|| session.0.clone());
    loop {
        let mut scheduled_recheck = if !pending_pre_entry_restores.is_empty() {
            // Keep pre-entry restoration supervision inside this loop task so teardown cleanly
            // cancels it, and wake on either the bounded backoff timer OR an explicit bell ring.
            let restore_deadline = pending_pre_entry_restores.next_deadline();
            tokio::select! {
                _ = tokio::time::sleep_until(restore_deadline) => false,
                _ = deps.bell.wait(&session) => false,
            }
        } else if operator_action_hold.storage_retry.is_active() {
            // Keep bounded pre-entry storage/claim retry supervision inside this loop task so
            // teardown cleanly cancels it, permanent failures back off without spinning, and an
            // explicit bell after storage recovery can retry immediately while still honoring
            // Paused/Offline and terminal holds.
            let retry_deadline = operator_action_hold.storage_retry.next_deadline();
            tokio::select! {
                _ = tokio::time::sleep_until(retry_deadline) => true,
                _ = deps.bell.wait(&session) => true,
            }
        } else if let Some(deadline) = boundary_recheck_at.take() {
            if operator_action_hold.active {
                // During an operator-action / setup hold, wake immediately if the daemon clears
                // `ProviderLimited -> Idle` and rings the bell instead of sleeping up to 10s.
                // If a stray bell (e.g. new mail) arrives while still `ProviderLimited`, restore
                // the remaining deadline so we neither spin nor drop the recheck timer.
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => true,
                    _ = deps.bell.wait(&session) => {
                        if deps.registry.get(&session) == AgentState::ProviderLimited {
                            boundary_recheck_at = Some(deadline);
                        }
                        false
                    }
                }
            } else {
                // Keep the recheck in this task: teardown cancels it, and new mail
                // cannot bypass the delay. A recovered observer or now-idle backend
                // needs no additional inbound message to release retained mail.
                tokio::time::sleep_until(deadline).await;
                true
            }
        } else if waiting_on_question {
            tokio::select! {
                _ = deps.bell.wait(&session) => true,
                _ = tokio::time::sleep(BOUNDARY_RECHECK_DELAY) => true,
            }
        } else {
            deps.bell.wait(&session).await;
            false
        };
        // Hop 1: a bell or boundary recheck woke us. With no later "drained" line, the loop
        // is waking but the drain comes back empty — almost always a project-scope mismatch
        // (`project` here != the in-flight row's project; see `drain_once`).
        tracing::debug!(
            target: "nexus_dispatch::loop",
            session = %session,
            "dispatch wake received"
        );

        // On EVERY wake, first satisfy any pending proven pre-entry restoration obligations
        // (`injecting -> notified`) before resuming harness entry. Never enter the harness while
        // older pre-entry claims remain unrestored (prevents stranding and out-of-order delivery).
        if !pending_pre_entry_restores.is_empty() {
            let inbox = Inbox::new(&deps.store);
            if !retry_pending_pre_entry_restores(&session, &inbox, &mut pending_pre_entry_restores)
                .await
            {
                tracing::warn!(
                    target: "nexus_dispatch::loop",
                    session = %session,
                    remaining = pending_pre_entry_restores.len(),
                    "pending pre-entry restore still incomplete; deferring harness entry until restored"
                );
                continue;
            }
            tracing::info!(
                target: "nexus_dispatch::loop",
                session = %session,
                "pending pre-entry restore obligation cleared; resuming dispatch evaluation"
            );
            if let Some(deadline) = boundary_recheck_at {
                if tokio::time::Instant::now() >= deadline {
                    boundary_recheck_at = None;
                    scheduled_recheck = true;
                } else {
                    let state = deps.registry.get(&session);
                    if matches!(state, AgentState::Paused | AgentState::Offline) {
                        boundary_recheck_at = None;
                        operator_action_hold.clear_all();
                    }
                    continue;
                }
            } else if operator_action_hold.active
                && deps.registry.get(&session) == AgentState::ProviderLimited
            {
                scheduled_recheck = true;
            }
        }

        if waiting_on_question {
            waiting_on_question = deps.turn_exec.bus_delivery_held(&session);
            if waiting_on_question {
                continue;
            }
        }

        // Consult the wake policy. `Hold` (paused/offline) → do not force a turn; re-park.
        // Exception: a scheduled pre-entry operator-action retry probe (e.g. waiting for sign-in)
        // is allowed while the session remains `ProviderLimited` (still honoring `Paused`/`Offline`).
        let state = deps.registry.get(&session);
        let allow_operator_action_retry = scheduled_recheck
            && operator_action_hold.active
            && state == AgentState::ProviderLimited;
        let decision = WakePolicy::should_wake(state, nexus_contracts::Kind::Agent);
        if decision == WakeDecision::Hold && !allow_operator_action_retry {
            if matches!(state, AgentState::Paused | AgentState::Offline) {
                operator_action_hold.clear_all();
                claim_failure_backoff.clear();
                boundary_recheck_at = None;
            }
            hold_warn.emit_or_debug(&session, state, "wake_policy_hold");
            continue;
        }

        // Atomically mark Busy for the whole turn window so mid-turn enqueues coalesce, unless we
        // are running a scheduled operator-action retry probe (keep ProviderLimited visible until
        // delivery succeeds so observers do not see status flicker). Never overwrite a concurrent
        // `Paused`/`Offline`/`ProviderLimited` hold.
        if !allow_operator_action_retry {
            if !deps.registry.enter_busy_unless_held(&session) {
                let current_state = deps.registry.get(&session);
                if matches!(current_state, AgentState::Paused | AgentState::Offline) {
                    operator_action_hold.clear_all();
                    claim_failure_backoff.clear();
                    boundary_recheck_at = None;
                }
                hold_warn.emit_or_debug(&session, current_state, "concurrent_hold_before_busy");
                continue;
            }
            // Entering Busy means any prior operator-action hold was externally cleared.
            operator_action_hold.clear_all();
            hold_warn.clear();
        }

        // Drain → inject until the queue is empty. Each non-empty drain is one injected turn; a
        // drain that comes back empty closes the coalescing window.
        loop {
            if !pending_pre_entry_restores.is_empty() {
                break;
            }
            // A pause/offline hold can arrive while the original turn boundary
            // is awaited. Re-read it before draining/claiming the next batch.
            let current_state = deps.registry.get(&session);
            let retry_probe_allowed =
                operator_action_hold.active && current_state == AgentState::ProviderLimited;
            if WakePolicy::should_wake(current_state, nexus_contracts::Kind::Agent)
                == WakeDecision::Hold
                && !retry_probe_allowed
            {
                if matches!(current_state, AgentState::Paused | AgentState::Offline) {
                    operator_action_hold.clear_all();
                    claim_failure_backoff.clear();
                    boundary_recheck_at = None;
                }
                hold_warn.emit_or_debug(&session, current_state, "hold_during_drain");
                break;
            }
            let inbox = Inbox::new(&deps.store);
            // Each drain (including the coalesced turn-end drain) is a durable notification
            // boundary. Mid-turn enqueues are still `pending`, so advance them before reading.
            if let Err(error) = inbox.mark_notified(&session).await {
                tracing::error!(%error, %session, "mark_notified failed; refusing to inject");
                operator_action_hold.on_pre_entry_storage_failure(
                    &session,
                    &deps.registry,
                    &mut boundary_recheck_at,
                );
                break;
            }
            let timed_batch = match InboxDrainer::drain_notified_timed_once(
                &inbox,
                &session,
                &deps.project,
                deps.drain_limit,
                AGENT_DELIVERY_PREVIEW_CHARS,
            )
            .await
            {
                Ok(Some(mut batch)) => {
                    let _ =
                        InboxDrainer::attach_away_summary(&deps.store, &session, &mut batch.batch)
                            .await;
                    batch
                }
                Ok(None) => {
                    let mut summary_batch = NexusBatch {
                        counts: nexus_contracts::BatchCounts {
                            dms: 0,
                            thread: 0,
                            total: 0,
                        },
                        dms: Vec::new(),
                        threads: Vec::new(),
                        dm_message_ids: Vec::new(),
                        thread_message_ids: Vec::new(),
                        message_ids: Vec::new(),
                    };
                    if InboxDrainer::attach_away_summary(&deps.store, &session, &mut summary_batch)
                        .await
                    {
                        crate::drain::TimedNexusBatch {
                            timing: nexus_contracts::DeliveryTiming::YieldTurn,
                            batch: summary_batch,
                        }
                    } else {
                        operator_action_hold.storage_retry.clear();
                        claim_failure_backoff.clear();
                        deferred_loop.clear();
                        break;
                    }
                }
                Err(e) => {
                    tracing::error!(error = %e, session = %session, "drain failed");
                    operator_action_hold.on_pre_entry_storage_failure(
                        &session,
                        &deps.registry,
                        &mut boundary_recheck_at,
                    );
                    break;
                }
            };

            // Hop 2: drain result. `count == 0` after a wake is THE signature of the project-scope
            // bug — the bell rang but the drain query (scoped to `project`) matched no in-flight row.
            tracing::debug!(
                target: "nexus_dispatch::loop",
                session = %session,
                project = %deps.project,
                count = timed_batch.batch.counts.total,
                "drain_once result"
            );
            let timing = timed_batch.timing;
            let batch = timed_batch.batch;
            if batch.counts.total == 0 && batch.dms.is_empty() {
                operator_action_hold.storage_retry.clear();
                claim_failure_backoff.clear();
                break;
            }

            // A native question can outlive the completion timeout. Park with the batch still
            // notified; its settlement rings this session's bell even if we haven't parked yet.
            if deps.turn_exec.bus_delivery_held(&session) {
                operator_action_hold.storage_retry.clear();
                waiting_on_question = true;
                break;
            }

            // Hop 3: about to inject the drained batch as one turn.
            tracing::info!(
                target: "nexus_dispatch::loop",
                session = %session,
                count = batch.counts.total,
                "injecting turn"
            );

            let turn_active = has_active_turn(&session, &deps);
            // A queue opt-in takes precedence. If the binding changes between these probes,
            // InterruptAndSend still resolves to a boundary wait, never ordinary-mail cancellation.
            let accepts_queue = deps.turn_exec.accepts_prompt_while_busy(&session);
            let steer_capability = if accepts_queue {
                nexus_contracts::SteerCapability::None
            } else {
                deps.turn_exec.steer_capability(&session)
            };
            let action = match delivery_action_with_native_queue(
                timing,
                turn_active,
                steer_capability,
                accepts_queue,
            ) {
                // An idle headed harness that declares `settles_bus_turn_at_receipt` settles bus
                // input at its receipt, the same way as a busy one: written through the queue
                // path, never awaited to turn completion.
                DeliveryAction::StartTurn
                    if deps.turn_exec.settles_bus_turn_at_receipt(&session) =>
                {
                    DeliveryAction::NativeQueue
                }
                action => action,
            };
            match action {
                DeliveryAction::NativeQueue | DeliveryAction::NativeSteer => {
                    if let Err(reason) = claim_batch(&session, &inbox, &batch).await {
                        let held = operator_action_hold.on_pre_entry_storage_failure(
                            &session,
                            &deps.registry,
                            &mut boundary_recheck_at,
                        );
                        let delay =
                            claim_failure_backoff.record_failure(&session, &batch, &reason, held);
                        if !held {
                            boundary_recheck_at = Some(tokio::time::Instant::now() + delay);
                        }
                        break;
                    }
                    claim_failure_backoff.clear();
                    operator_action_hold.storage_retry.clear();
                    match queue_claimed_batch(&session, &deps, &inbox, &batch).await {
                        QueueBatchOutcome::Delivered => {
                            deferred_loop.clear();
                            if operator_action_hold.active {
                                operator_action_hold.clear_all();
                                deps.registry.compare_and_set(
                                    &session,
                                    AgentState::ProviderLimited,
                                    AgentState::Busy,
                                );
                            }
                            continue;
                        }
                        QueueBatchOutcome::Deferred {
                            delay,
                            reason,
                            failed_restore_ids,
                        } => {
                            deferred_loop
                                .record_and_warn(
                                    &session,
                                    &deps,
                                    &reason,
                                    batch.message_ids.first(),
                                )
                                .await;
                            pending_pre_entry_restores.record(failed_restore_ids);
                            if operator_action_hold.active {
                                operator_action_hold.clear_all();
                                deps.registry.compare_and_set(
                                    &session,
                                    AgentState::ProviderLimited,
                                    AgentState::Busy,
                                );
                            }
                            boundary_recheck_at = deferred_loop
                                .recheck_delay(delay, &reason)
                                .map(|d| tokio::time::Instant::now() + d);
                            break;
                        }
                        QueueBatchOutcome::OperatorActionHold {
                            delay,
                            reason,
                            failed_restore_ids,
                        } => {
                            let restore_complete = failed_restore_ids.is_empty();
                            pending_pre_entry_restores.record(failed_restore_ids);
                            if deps.registry.enter_provider_limited_unless_held(&session) {
                                operator_action_hold.active = true;
                                operator_action_hold.storage_retry.clear();
                                if restore_complete {
                                    let record_lifecycle = !operator_action_hold.lifecycle_recorded;
                                    operator_action_hold.lifecycle_recorded = true;
                                    notify_operator_action_hold(
                                        &session,
                                        &deps,
                                        &batch,
                                        &reason,
                                        record_lifecycle,
                                        &mut operator_action_hold.notified_senders,
                                    )
                                    .await;
                                }
                                boundary_recheck_at = Some(tokio::time::Instant::now() + delay);
                            } else {
                                operator_action_hold.clear_all();
                                boundary_recheck_at = None;
                            }
                            break;
                        }
                        QueueBatchOutcome::Failed { failed_restore_ids } => {
                            pending_pre_entry_restores.record(failed_restore_ids);
                            operator_action_hold.clear_all();
                            break;
                        }
                    }
                }
                DeliveryAction::WaitForTurnBoundary
                | DeliveryAction::WaitForFinalTurnCompletion => {
                    if let Err(error) = deps.turn_exec.wait_for_turn_completion(&session).await {
                        // This wait observes an earlier turn, not acceptance of
                        // this batch. Preserve notified rows and zero attempts;
                        // claiming here would terminalize mail never submitted.
                        tracing::warn!(
                            %error,
                            %session,
                            "active turn boundary unavailable; retaining unsent mail for bounded recheck"
                        );
                        operator_action_hold.storage_retry.clear();
                        if matches!(
                            deps.registry.get(&session),
                            AgentState::Paused | AgentState::Offline
                        ) {
                            operator_action_hold.clear_all();
                            boundary_recheck_at = None;
                        } else {
                            boundary_recheck_at =
                                Some(tokio::time::Instant::now() + BOUNDARY_RECHECK_DELAY);
                        }
                        break;
                    }
                    continue;
                }
                DeliveryAction::StartTurn => {}
            }

            // Persist the one permitted attempt before crossing the harness boundary. If the
            // daemon exits after this point, boot recovery turns `injecting` into the terminal
            // `delivery_outcome_unknown`; it never guesses that retrying is safe.
            let claim_started = std::time::Instant::now();
            if let Err(reason) = claim_batch(&session, &inbox, &batch).await {
                let held = operator_action_hold.on_pre_entry_storage_failure(
                    &session,
                    &deps.registry,
                    &mut boundary_recheck_at,
                );
                let delay = claim_failure_backoff.record_failure(&session, &batch, &reason, held);
                if !held {
                    boundary_recheck_at = Some(tokio::time::Instant::now() + delay);
                }
                break;
            }
            let claim_duration_ms = claim_started.elapsed().as_millis() as u64;
            claim_failure_backoff.clear();
            operator_action_hold.storage_retry.clear();
            let timeline_ids = batch
                .message_ids
                .iter()
                .map(|id| id.0.as_str())
                .collect::<Vec<_>>()
                .join(",");
            let head_message_id = batch
                .message_ids
                .first()
                .map(|id| id.0.as_str())
                .unwrap_or("");
            let batch_trace_id = nexus_common::new_trace_id();
            let wake_started = std::time::Instant::now();
            tracing::info!(
                target: "nexus_dispatch::loop",
                event = "delivery.wake.received",
                outcome = "ok",
                trace_id = %batch_trace_id,
                agent = %agent_label,
                session_id = %session,
                client_message_id = head_message_id,
                message_ids = %timeline_ids,
                count = batch.counts.total,
                duration_ms = claim_duration_ms,
                "recipient event loop woke and claimed delivery batch"
            );
            tracing::info!(
                target: nexus_common::log::DELIVERY_TIMELINE_TARGET,
                stage = "queued",
                outcome = "ok",
                trace_id = %batch_trace_id,
                agent = %agent_label,
                session = %session,
                session_id = %session,
                client_message_id = head_message_id,
                message_ids = %timeline_ids,
                count = batch.counts.total,
                duration_ms = claim_duration_ms,
                "delivery timeline: queued for consumer"
            );

            // Inject the whole batch as a single turn. The await is BOUNDED: adapters that wait
            // for harness turn-completion (structured app-server RPC or ACP transports) can hang
            // forever when the completion notification is lost (e.g. adopted transports after a
            // daemon restart). An unbounded await wedges this loop and
            // the session goes deaf while its heartbeat stays green. On timeout the completion
            // never arrived, so we CANNOT claim delivery: the batch is dead-lettered to the
            // non-delivered `error` state — neither falsely marked delivered (silent data loss)
            // nor left `pending` to re-inject the same rows on every future bell (the "repeating
            // batch" storm). Only the `Ok(Ok(()))` arm (observed completion) marks delivered.
            let accepted_event = bus_user_input_event(&session, &batch);
            let mut turn = Some(Box::pin(deps.turn_exec.inject_turn_observed(
                &session,
                &batch,
                deps.events.clone(),
                accepted_event,
            )));
            let completion_timeout = tokio::time::sleep(deps.completion_timeout);
            tokio::pin!(completion_timeout);
            let mut redrive_at_boundary = false;
            let mut pending_handoff = None;
            let mut stop_after_turn = None;
            let mut deferred_recheck_delay = None;
            loop {
                // An admitted handoff owns its claim through settlement even if the original
                // completes first. Both futures stay in this task and are dropped on teardown.
                if stop_after_turn.is_some() && pending_handoff.is_none() {
                    break;
                }
                tokio::select! {
                    // Prefer a terminal completion when it races the bell. The post-completion
                    // drain can then start the newly queued batch normally instead of attempting a
                    // steer against a turn that is already gone.
                    biased;
                    result = async { turn.as_mut().expect("active turn").await }, if turn.is_some() => {
                        turn = None;
                        match result {
                            Ok(()) => {
                                deferred_loop.clear();
                                let inject_duration_ms = wake_started.elapsed().as_millis() as u64;
                                tracing::info!(
                                    target: "nexus_dispatch::loop",
                                    event = "delivery.inject.done",
                                    outcome = "ok",
                                    trace_id = %batch_trace_id,
                                    agent = %agent_label,
                                    session_id = %session,
                                    session = %session,
                                    client_message_id = head_message_id,
                                    message_ids = %timeline_ids,
                                    count = batch.counts.total,
                                    duration_ms = inject_duration_ms,
                                    "turn injected; marking delivered"
                                );
                                tracing::info!(
                                    target: nexus_common::log::DELIVERY_TIMELINE_TARGET,
                                    stage = "receipt",
                                    trace_id = %batch_trace_id,
                                    agent = %agent_label,
                                    session = %session,
                                    session_id = %session,
                                    client_message_id = head_message_id,
                                    message_ids = %timeline_ids,
                                    duration_ms = inject_duration_ms,
                                    outcome = "delivered",
                                    detail = "turn_injected",
                                    "delivery timeline: receipt"
                                );
                                if operator_action_hold.active {
                                    operator_action_hold.clear_all();
                                    deps.registry.compare_and_set(
                                        &session,
                                        AgentState::ProviderLimited,
                                        AgentState::Busy,
                                    );
                                }
                                mark_batch_delivered(&session, &deps, &inbox, &batch).await;
                                stop_after_turn = Some(false);
                            }
                            Err(InjectError::Deferred {
                                reason,
                                retry_after_ms,
                                ..
                            }) => {
                                tracing::info!(
                                    target: "nexus_dispatch::loop",
                                    session = %session,
                                    reason = %reason,
                                    count = batch.counts.total,
                                    "pre-entry delivery deferred; restoring notified batch for retry"
                                );
                                tracing::info!(
                                    target: nexus_common::log::DELIVERY_TIMELINE_TARGET,
                                    stage = "gate_decision",
                                    session = %session,
                                    label = "dispatch",
                                    message_ids = %timeline_ids,
                                    decision = "deferred",
                                    reason = %reason,
                                    matched_words = "-",
                                    "delivery timeline: gate decision"
                                );
                                if operator_action_hold.active {
                                    operator_action_hold.clear_all();
                                    deps.registry.compare_and_set(
                                        &session,
                                        AgentState::ProviderLimited,
                                        AgentState::Busy,
                                    );
                                }
                                let failed_restore_ids =
                                    restore_deferred_batch(&session, &inbox, &batch, Some(&reason))
                                        .await;
                                pending_pre_entry_restores.record(failed_restore_ids);
                                deferred_loop.record_and_warn(
                                    &session,
                                    &deps,
                                    &reason,
                                    batch.message_ids.first(),
                                ).await;
                                deferred_recheck_delay = Some(
                                    retry_after_ms
                                        .map(std::time::Duration::from_millis)
                                        .unwrap_or(BOUNDARY_RECHECK_DELAY),
                                );
                                stop_after_turn = Some(true);
                            }
                            Err(InjectError::OperatorActionHold {
                                reason,
                                retry_after_ms,
                                ..
                            }) => {
                                tracing::warn!(
                                    target: "nexus_dispatch::loop",
                                    session = %session,
                                    reason = %reason,
                                    count = batch.counts.total,
                                    "operator action required; holding pre-entry delivery for retry"
                                );
                                tracing::info!(
                                    target: nexus_common::log::DELIVERY_TIMELINE_TARGET,
                                    stage = "gate_decision",
                                    session = %session,
                                    label = "dispatch",
                                    message_ids = %timeline_ids,
                                    decision = "held",
                                    reason = "operator_action",
                                    matched_words = %reason,
                                    "delivery timeline: gate decision"
                                );
                                let failed_restore_ids =
                                    restore_deferred_batch(&session, &inbox, &batch, Some(&reason))
                                        .await;
                                let restore_complete = failed_restore_ids.is_empty();
                                pending_pre_entry_restores.record(failed_restore_ids);
                                if deps.registry.enter_provider_limited_unless_held(&session) {
                                    operator_action_hold.active = true;
                                    operator_action_hold.storage_retry.clear();
                                    if restore_complete {
                                        let record_lifecycle =
                                            !operator_action_hold.lifecycle_recorded;
                                        operator_action_hold.lifecycle_recorded = true;
                                        notify_operator_action_hold(
                                            &session,
                                            &deps,
                                            &batch,
                                            &reason,
                                            record_lifecycle,
                                            &mut operator_action_hold.notified_senders,
                                        )
                                        .await;
                                    }
                                    deferred_recheck_delay = Some(
                                        retry_after_ms
                                            .map(std::time::Duration::from_millis)
                                            .unwrap_or(OPERATOR_ACTION_RECHECK_DELAY),
                                    );
                                } else {
                                    operator_action_hold.clear_all();
                                    deferred_recheck_delay = None;
                                }
                                stop_after_turn = Some(true);
                            }
                            Err(InjectError::Contract(error))
                                if contract_should_hold_for_revival(&error) =>
                            {
                                tracing::warn!(
                                    target: "nexus_dispatch::loop",
                                    session = %session,
                                    error = %error,
                                    count = batch.counts.total,
                                    "runtime unavailable or native binding replaced; holding delivery for revival"
                                );
                                tracing::info!(
                                    target: nexus_common::log::DELIVERY_TIMELINE_TARGET,
                                    stage = "gate_decision",
                                    session = %session,
                                    label = "dispatch",
                                    message_ids = %timeline_ids,
                                    decision = "held",
                                    reason = "runtime_unavailable_or_binding_replaced",
                                    matched_words = %error.message,
                                    "delivery timeline: gate decision"
                                );
                                if operator_action_hold.active {
                                    operator_action_hold.clear_all();
                                    deps.registry.compare_and_set(
                                        &session,
                                        AgentState::ProviderLimited,
                                        AgentState::Busy,
                                    );
                                }
                                let failed_restore_ids = restore_deferred_batch(
                                    &session,
                                    &inbox,
                                    &batch,
                                    Some(&error.message),
                                )
                                .await;
                                pending_pre_entry_restores.record(failed_restore_ids);
                                deferred_loop
                                    .record_and_warn(
                                        &session,
                                        &deps,
                                        &error.message,
                                        batch.message_ids.first(),
                                    )
                                    .await;
                                deferred_recheck_delay = Some(BOUNDARY_RECHECK_DELAY);
                                stop_after_turn = Some(true);
                            }
                            Err(error) => {
                                operator_action_hold.clear_all();
                                let failed_restore_ids =
                                    handle_inject_error(&session, &deps, &inbox, &batch, error)
                                        .await;
                                pending_pre_entry_restores.record(failed_restore_ids);
                                stop_after_turn = Some(true);
                            }
                        }
                    }
                    _ = &mut completion_timeout, if turn.is_some() => {
                        // Drop only the timed-out transport future, releasing any input lock.
                        // The handoff and its durable claim/settlement are not cancelled here.
                        turn = None;
                        tracing::warn!(
                            target: "nexus_dispatch::loop",
                            session = %session,
                            count = batch.counts.total,
                            timeout_s = deps.completion_timeout.as_secs(),
                            "inject_turn completion await timed out; dead-lettering: marking delivery \
                             FAILED, not delivered (completion signal lost?)"
                        );
                        if operator_action_hold.active {
                            operator_action_hold.clear_all();
                            deps.registry.compare_and_set(
                                &session,
                                AgentState::ProviderLimited,
                                AgentState::Busy,
                            );
                        }
                        mark_batch_timeout(&session, &deps, &inbox, &batch).await;
                        stop_after_turn = Some(true);
                    }
                    outcome = async {
                        let outcome: MidTurnHandoffOutcome =
                            pending_handoff.as_mut().expect("active handoff").await;
                        outcome
                    }, if pending_handoff.is_some() => {
                        pending_handoff = None;
                        redrive_at_boundary = outcome.redrive_at_boundary;
                        let handoff_restore_complete = outcome.failed_restore_ids.is_empty();
                        pending_pre_entry_restores.record(outcome.failed_restore_ids);
                        if let Some((delay, reason, held_batch)) = outcome.operator_action_hold {
                            if deps.registry.enter_provider_limited_unless_held(&session) {
                                operator_action_hold.active = true;
                                operator_action_hold.storage_retry.clear();
                                if handoff_restore_complete {
                                    let record_lifecycle =
                                        !operator_action_hold.lifecycle_recorded;
                                    operator_action_hold.lifecycle_recorded = true;
                                    notify_operator_action_hold(
                                        &session,
                                        &deps,
                                        &held_batch,
                                        &reason,
                                        record_lifecycle,
                                        &mut operator_action_hold.notified_senders,
                                    )
                                    .await;
                                }
                                deferred_recheck_delay = Some(delay);
                            } else {
                                operator_action_hold.clear_all();
                            }
                        } else if let Some((reason, failed_batch)) = outcome.claim_failure {
                            let delay = claim_failure_backoff.record_failure(
                                &session,
                                &failed_batch,
                                &reason,
                                false,
                            );
                            deferred_recheck_delay = deferred_recheck_delay.or(Some(delay));
                        } else if let Some(delay) = outcome.deferred_recheck_delay {
                            if let Some((reason, head_id)) = outcome.deferred_info {
                                deferred_loop.record_and_warn(
                                    &session,
                                    &deps,
                                    &reason,
                                    head_id.as_ref(),
                                ).await;
                            }
                            deferred_recheck_delay = deferred_recheck_delay.or(Some(delay));
                        }
                    }
                    _ = deps.bell.wait(&session), if turn.is_some() && pending_handoff.is_none() => {
                        if redrive_at_boundary {
                            // Keep later arrivals at the same notified boundary; the main turn
                            // continues untouched and its terminal branch re-drains the batch.
                            if let Err(error) = inbox.mark_notified(&session).await {
                                tracing::error!(%error, session = %session, "mid-turn boundary coalesce failed");
                            }
                        } else {
                            // Awaiting this inline can deadlock on a mutex owned by `turn`.
                            // Poll one handoff beside it; later bells remain coalesced.
                            pending_handoff = Some(Box::pin(
                                handle_pending_during_active_turn(&session, &deps, &inbox)
                            ));
                        }
                    }
                }
            }
            if !pending_pre_entry_restores.is_empty() {
                if let Some(delay) = deferred_recheck_delay {
                    boundary_recheck_at = Some(tokio::time::Instant::now() + delay);
                }
                break;
            }
            if stop_after_turn == Some(true) || deferred_recheck_delay.is_some() {
                if let Some(delay) = deferred_recheck_delay {
                    boundary_recheck_at = Some(tokio::time::Instant::now() + delay);
                } else if redrive_at_boundary {
                    deps.bell.ring(&session);
                }
                break;
            }
            // Loop: re-drain to pick up anything that arrived during the turn (coalescing).
        }

        // Turn window closed; atomically return Busy -> Idle unless a hold replaced Busy.
        deps.registry
            .compare_and_set(&session, AgentState::Busy, AgentState::Idle);
    }
}

#[derive(Default)]
struct MidTurnHandoffOutcome {
    redrive_at_boundary: bool,
    failed_restore_ids: Vec<MessageId>,
    deferred_recheck_delay: Option<std::time::Duration>,
    deferred_info: Option<(String, Option<MessageId>)>,
    operator_action_hold: Option<(std::time::Duration, String, NexusBatch)>,
    claim_failure: Option<(String, NexusBatch)>,
}

/// Rate-limited `WARN` tracker for non-`Busy` `Hold` wakes (`Paused`, `Offline`, `ProviderLimited`)
/// so a stalled `EventLoop` is never silent in `journalctl` while avoiding log floods on repeated
/// bell rings.
#[derive(Default)]
struct HoldWarnTracker {
    last_state: Option<AgentState>,
    last_warned_at: Option<tokio::time::Instant>,
    suppressed_wakes: u32,
}

impl HoldWarnTracker {
    fn clear(&mut self) {
        self.last_state = None;
        self.last_warned_at = None;
        self.suppressed_wakes = 0;
    }

    fn emit_or_debug(&mut self, session: &SessionId, state: AgentState, reason: &'static str) {
        let now = tokio::time::Instant::now();
        let should_warn = self.last_state != Some(state)
            || self
                .last_warned_at
                .is_none_or(|t| now.duration_since(t) >= STALL_WARN_RATE_LIMIT);
        if should_warn {
            let suppressed_wakes = std::mem::take(&mut self.suppressed_wakes);
            self.last_state = Some(state);
            self.last_warned_at = Some(now);
            tracing::warn!(
                target: "nexus_dispatch::loop",
                event = "delivery.queue.held",
                outcome = "held",
                session_id = %session,
                session = %session,
                agent_state = ?state,
                reason,
                message_id = "none",
                suppressed_wakes,
                "wake held; re-parking event loop"
            );
        } else {
            self.suppressed_wakes = self.suppressed_wakes.saturating_add(1);
            tracing::debug!(
                target: "nexus_dispatch::loop",
                event = "delivery.queue.held",
                outcome = "held",
                session_id = %session,
                session = %session,
                agent_state = ?state,
                reason,
                "wake held; re-parking (rate-limited)"
            );
        }
    }
}

/// Promotes repeated pre-entry `Deferred` loops (>= 3 consecutive deferrals on the same
/// head-of-line obligation) from `INFO` to rate-limited `WARN`.
#[derive(Default)]
struct DeferredLoopTracker {
    head_message_id: Option<String>,
    consecutive_deferrals: u32,
    last_warned_at: Option<tokio::time::Instant>,
}

impl DeferredLoopTracker {
    fn clear(&mut self) {
        self.head_message_id = None;
        self.consecutive_deferrals = 0;
        self.last_warned_at = None;
    }

    fn recheck_delay(
        &self,
        base: std::time::Duration,
        reason: &str,
    ) -> Option<std::time::Duration> {
        let lower = reason.to_ascii_lowercase();
        if lower.contains("quota_exhausted_timed") {
            return None;
        }
        if lower.contains("quota_exhausted") {
            return Some(base.max(QUOTA_EXHAUSTED_FALLBACK_RECHECK_DELAY));
        }
        if lower.contains("input prompt never rendered")
            || lower.contains("terminal did not become ready")
        {
            return Some(match self.consecutive_deferrals {
                0..=3 => base,
                4 => base.max(std::time::Duration::from_secs(15)),
                5 => base.max(std::time::Duration::from_secs(60)),
                _ => base.max(PROMPT_NOT_READY_BACKOFF_MAX),
            });
        }
        Some(base)
    }

    async fn record_and_warn(
        &mut self,
        session: &SessionId,
        deps: &LoopDeps,
        reason: &str,
        head_message_id: Option<&MessageId>,
    ) {
        let agent_state = deps.registry.get(session);
        let message_id = head_message_id.map(|id| id.0.as_str()).unwrap_or("none");
        if self.head_message_id.as_deref() == Some(message_id) {
            self.consecutive_deferrals = self.consecutive_deferrals.saturating_add(1);
        } else {
            self.head_message_id = Some(message_id.to_string());
            self.consecutive_deferrals = 1;
            self.last_warned_at = None;
        }
        let now = tokio::time::Instant::now();
        if self.consecutive_deferrals == DEFERRED_ESCALATION_THRESHOLD {
            // Keep the obligation retryable. Neither a successful paste nor a terminal
            // failure occurred, so neither a delivery receipt nor a dead letter is valid.
            let action =
                "Inspect the harness input gate and queued messages before retrying manually";
            tracing::error!(
                target: "nexus_dispatch::loop",
                event = "delivery.queue.deferred",
                outcome = "escalated",
                session_id = %session,
                session = %session,
                client_message_id = message_id,
                ?agent_state,
                %reason,
                message_id,
                consecutive_deferrals = self.consecutive_deferrals,
                action,
                "delivery stalled before entry; automatic retries continue"
            );
            let data = serde_json::json!({
                "message_id": message_id,
                "reason": reason,
                "consecutive_deferrals": self.consecutive_deferrals,
                "action": action,
                "status": "retrying",
            })
            .to_string();
            let name = Sessions::new(&deps.store)
                .find_by_session_id(session)
                .await
                .ok()
                .flatten()
                .map(|row| row.display_name().to_string())
                .unwrap_or_else(|| session.0.clone());
            if let Err(error) = DeveloperEvents::new(&deps.store)
                .append_agent_lifecycle_with_data(
                    &name,
                    session,
                    "delivery_stalled",
                    Some(action),
                    Some(&data),
                    nexus_common::now(),
                )
                .await
            {
                tracing::warn!(%session, message_id, %error, "failed to append delivery_stalled lifecycle event");
            }
        } else if self.consecutive_deferrals >= REPEATED_DEFERRED_WARN_THRESHOLD
            && self
                .last_warned_at
                .is_none_or(|t| now.duration_since(t) >= STALL_WARN_RATE_LIMIT)
        {
            self.last_warned_at = Some(now);
            tracing::warn!(
                target: "nexus_dispatch::loop",
                event = "delivery.queue.deferred",
                outcome = "held",
                session_id = %session,
                session = %session,
                client_message_id = message_id,
                ?agent_state,
                %reason,
                message_id,
                consecutive_deferrals = self.consecutive_deferrals,
                "repeated pre-entry delivery deferral loop; head-of-line obligation stalled"
            );
        } else {
            tracing::info!(
                target: "nexus_dispatch::loop",
                event = "delivery.queue.deferred",
                outcome = "held",
                session_id = %session,
                session = %session,
                client_message_id = message_id,
                ?agent_state,
                %reason,
                message_id,
                consecutive_deferrals = self.consecutive_deferrals,
                "pre-entry delivery deferred with explicit reason"
            );
        }
    }
}

#[derive(Default)]
struct OperatorActionHoldState {
    active: bool,
    lifecycle_recorded: bool,
    notified_senders: HashSet<String>,
    storage_retry: PendingOperatorActionStorageRetry,
}

impl OperatorActionHoldState {
    fn clear_all(&mut self) {
        self.active = false;
        self.lifecycle_recorded = false;
        self.notified_senders.clear();
        self.storage_retry.clear();
    }

    /// Handle a transient pre-entry storage/claim failure (`mark_notified`, `drain`, `claim_batch`)
    /// during a scheduled operator-action retry.
    ///
    /// Returns `true` when the failure was absorbed by operator-action hold supervision (or
    /// superseded by a stronger `Paused`/`Offline` hold) and the caller must NOT ring the bell;
    /// returns `false` when the session is no longer held so normal bell retry applies.
    fn on_pre_entry_storage_failure(
        &mut self,
        session: &SessionId,
        registry: &crate::state::AgentRegistry,
        boundary_recheck_at: &mut Option<tokio::time::Instant>,
    ) -> bool {
        if !self.active {
            return false;
        }
        match registry.get(session) {
            AgentState::ProviderLimited => {
                *boundary_recheck_at = None;
                self.storage_retry.schedule_next_backoff();
                true
            }
            AgentState::Paused | AgentState::Offline => {
                self.clear_all();
                *boundary_recheck_at = None;
                true
            }
            AgentState::Idle | AgentState::Busy => {
                self.clear_all();
                *boundary_recheck_at = None;
                false
            }
        }
    }
}

#[derive(Default)]
struct PendingOperatorActionStorageRetry {
    active: bool,
    backoff_step: usize,
    next_retry_at: Option<tokio::time::Instant>,
}

impl PendingOperatorActionStorageRetry {
    fn is_active(&self) -> bool {
        self.active
    }

    fn schedule_next_backoff(&mut self) {
        let delay = OPERATOR_ACTION_STORAGE_RETRY_BACKOFFS[self
            .backoff_step
            .min(OPERATOR_ACTION_STORAGE_RETRY_BACKOFFS.len() - 1)];
        self.backoff_step =
            (self.backoff_step + 1).min(OPERATOR_ACTION_STORAGE_RETRY_BACKOFFS.len() - 1);
        self.next_retry_at = Some(tokio::time::Instant::now() + delay);
        self.active = true;
    }

    fn clear(&mut self) {
        self.active = false;
        self.backoff_step = 0;
        self.next_retry_at = None;
    }

    fn next_deadline(&self) -> tokio::time::Instant {
        self.next_retry_at.unwrap_or_else(|| {
            tokio::time::Instant::now() + OPERATOR_ACTION_STORAGE_RETRY_BACKOFFS[0]
        })
    }
}

#[derive(Default)]
struct ClaimFailureBackoff {
    step: usize,
    attempts: u32,
    last_logged_step: Option<usize>,
}

impl ClaimFailureBackoff {
    fn clear(&mut self) {
        self.step = 0;
        self.attempts = 0;
        self.last_logged_step = None;
    }

    fn record_failure(
        &mut self,
        session: &SessionId,
        batch: &NexusBatch,
        reason: &str,
        held: bool,
    ) -> std::time::Duration {
        let schedule = if held {
            OPERATOR_ACTION_STORAGE_RETRY_BACKOFFS
        } else {
            CLAIM_FAILURE_RETRY_BACKOFFS
        };
        let current_step = self.step.min(schedule.len() - 1);
        let delay = schedule[current_step];
        self.attempts = self.attempts.saturating_add(1);
        let head_message_id = batch
            .message_ids
            .first()
            .map(|id| id.0.as_str())
            .unwrap_or("none");
        if self.last_logged_step != Some(current_step) {
            self.last_logged_step = Some(current_step);
            tracing::warn!(
                target: "nexus_dispatch::loop",
                event = "delivery.claim.backoff",
                outcome = "backoff",
                session_id = %session,
                session = %session,
                message_id = head_message_id,
                batch_size = batch.message_ids.len(),
                backoff_step = current_step + 1,
                attempts = self.attempts,
                retry_in_ms = delay.as_millis() as u64,
                reason,
                "delivery batch claim failed; backing off before retry"
            );
        }
        self.step = (current_step + 1).min(schedule.len() - 1);
        delay
    }
}

#[derive(Default)]
struct PendingPreEntryRestores {
    message_ids: BTreeSet<String>,
    backoff_step: usize,
    next_retry_at: Option<tokio::time::Instant>,
}

impl PendingPreEntryRestores {
    fn is_empty(&self) -> bool {
        self.message_ids.is_empty()
    }

    fn len(&self) -> usize {
        self.message_ids.len()
    }

    fn record(&mut self, failed_ids: Vec<MessageId>) {
        if failed_ids.is_empty() {
            return;
        }
        let was_empty = self.message_ids.is_empty();
        for id in failed_ids {
            self.message_ids.insert(id.0);
        }
        if was_empty || self.next_retry_at.is_none() {
            self.next_retry_at = Some(tokio::time::Instant::now() + RESTORE_RETRY_BACKOFFS[0]);
            self.backoff_step = 1.min(RESTORE_RETRY_BACKOFFS.len() - 1);
        }
    }

    fn schedule_next_backoff(&mut self) {
        if self.message_ids.is_empty() {
            self.clear_schedule();
            return;
        }
        let delay = RESTORE_RETRY_BACKOFFS[self.backoff_step.min(RESTORE_RETRY_BACKOFFS.len() - 1)];
        self.backoff_step = (self.backoff_step + 1).min(RESTORE_RETRY_BACKOFFS.len() - 1);
        self.next_retry_at = Some(tokio::time::Instant::now() + delay);
    }

    fn clear_schedule(&mut self) {
        self.backoff_step = 0;
        self.next_retry_at = None;
    }

    fn next_deadline(&self) -> tokio::time::Instant {
        self.next_retry_at
            .unwrap_or_else(|| tokio::time::Instant::now() + RESTORE_RETRY_BACKOFFS[0])
    }
}

fn has_active_turn(session: &SessionId, deps: &LoopDeps) -> bool {
    deps.turn_exec
        .active_turn_sessions()
        .iter()
        .any(|active| active == session)
}

async fn claim_batch(
    session: &SessionId,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
) -> Result<(), String> {
    let expected = batch.message_ids.len() as u64;
    match inbox
        .mark_batch_injecting(&batch.message_ids, session)
        .await
    {
        Ok(affected) if affected == expected => Ok(()),
        Ok(affected) => Err(format!(
            "delivery batch claim was incomplete (expected {expected}, affected {affected})"
        )),
        Err(error) => Err(error.to_string()),
    }
}

async fn mark_batch_delivered(
    session: &SessionId,
    deps: &LoopDeps,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
) {
    for id in &batch.message_ids {
        match inbox.mark_delivered(id, session).await {
            Ok(1) => {
                project_delivery_settlement(session, deps, inbox, id).await;
                deps.events
                    .emit(WsEvent::MessageDelivered {
                        message_id: id.clone(),
                        recipient: session.clone(),
                    })
                    .await;
            }
            Ok(affected) => tracing::error!(
                message = %id,
                affected,
                "mark_delivered did not settle exactly one injecting row"
            ),
            Err(error) => {
                tracing::error!(%error, message = %id, "mark_delivered failed");
            }
        }
    }
}

async fn mark_batch_timeout(
    session: &SessionId,
    deps: &LoopDeps,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
) {
    for id in &batch.message_ids {
        match inbox
            .mark_delivery_error(
                id,
                session,
                COMPLETION_TIMEOUT_ERROR_CODE,
                "harness completion await timed out",
                Some("{\"source\":\"realtime_outer_timeout\"}"),
            )
            .await
        {
            Ok(1) => project_delivery_settlement(session, deps, inbox, id).await,
            Ok(affected) => tracing::error!(
                message = %id,
                affected,
                "mark delivery timeout did not affect exactly one row"
            ),
            Err(error) => {
                tracing::error!(%error, message = %id, "mark delivery timeout failed");
            }
        }
    }
    notify_terminal_delivery_failure(
        session,
        deps,
        batch,
        COMPLETION_TIMEOUT_ERROR_CODE,
        "harness completion await timed out",
    )
    .await;
}

async fn handle_pending_during_active_turn(
    session: &SessionId,
    deps: &LoopDeps,
    inbox: &Inbox<'_>,
) -> MidTurnHandoffOutcome {
    // A stale or lifecycle bell is not permission to bypass an operator/provider hold.
    if WakePolicy::should_wake(deps.registry.get(session), nexus_contracts::Kind::Agent)
        == WakeDecision::Hold
    {
        return MidTurnHandoffOutcome::default();
    }
    if let Err(error) = inbox.mark_notified(session).await {
        tracing::error!(%error, %session, "mid-turn mark_notified failed");
        return MidTurnHandoffOutcome::default();
    }
    let timed_batch = match InboxDrainer::drain_notified_timed_once(
        inbox,
        session,
        &deps.project,
        deps.drain_limit,
        AGENT_DELIVERY_PREVIEW_CHARS,
    )
    .await
    {
        Ok(Some(batch)) if batch.batch.counts.total > 0 => batch,
        Ok(_) => return MidTurnHandoffOutcome::default(),
        Err(error) => {
            tracing::error!(%error, %session, "mid-turn drain failed");
            return MidTurnHandoffOutcome::default();
        }
    };
    let timing = timed_batch.timing;
    let batch = timed_batch.batch;
    if deps.turn_exec.bus_delivery_held(session) {
        return MidTurnHandoffOutcome::default();
    }
    let accepts_queue = deps.turn_exec.accepts_prompt_while_busy(session);
    let steer_capability = if accepts_queue {
        nexus_contracts::SteerCapability::None
    } else {
        deps.turn_exec.steer_capability(session)
    };
    match delivery_action_with_native_queue(timing, true, steer_capability, accepts_queue) {
        DeliveryAction::NativeQueue | DeliveryAction::NativeSteer => {
            if let Err(reason) = claim_batch(session, inbox, &batch).await {
                return MidTurnHandoffOutcome {
                    redrive_at_boundary: true,
                    claim_failure: Some((reason, batch)),
                    ..Default::default()
                };
            }
            match queue_claimed_batch(session, deps, inbox, &batch).await {
                QueueBatchOutcome::Delivered => MidTurnHandoffOutcome::default(),
                QueueBatchOutcome::Deferred {
                    delay,
                    reason,
                    failed_restore_ids,
                } => MidTurnHandoffOutcome {
                    failed_restore_ids,
                    deferred_recheck_delay: Some(delay),
                    deferred_info: Some((reason, batch.message_ids.first().cloned())),
                    ..Default::default()
                },
                QueueBatchOutcome::OperatorActionHold {
                    delay,
                    reason,
                    failed_restore_ids,
                } => MidTurnHandoffOutcome {
                    failed_restore_ids,
                    operator_action_hold: Some((delay, reason, batch)),
                    ..Default::default()
                },
                QueueBatchOutcome::Failed { failed_restore_ids } => MidTurnHandoffOutcome {
                    failed_restore_ids,
                    ..Default::default()
                },
            }
        }
        DeliveryAction::WaitForTurnBoundary | DeliveryAction::WaitForFinalTurnCompletion => {
            // The current turn stays untouched and keeps being polled. Preserve the wake even
            // if that earlier turn errors or times out before reaching its normal boundary.
            MidTurnHandoffOutcome {
                redrive_at_boundary: true,
                ..Default::default()
            }
        }
        DeliveryAction::StartTurn => unreachable!("the caller owns an active turn"),
    }
}

enum QueueBatchOutcome {
    Delivered,
    Deferred {
        delay: std::time::Duration,
        reason: String,
        failed_restore_ids: Vec<MessageId>,
    },
    OperatorActionHold {
        delay: std::time::Duration,
        reason: String,
        failed_restore_ids: Vec<MessageId>,
    },
    Failed {
        failed_restore_ids: Vec<MessageId>,
    },
}

async fn restore_rejected_steer_batch(
    session: &SessionId,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
) -> Vec<MessageId> {
    let mut failed_ids = Vec::new();
    for id in &batch.message_ids {
        match inbox.restore_rejected_steer(id, session).await {
            Ok(1) => {}
            Ok(affected) => tracing::error!(
                %session,
                message = %id,
                affected,
                "rejected steer claim was not restored exactly once (stale or already settled); releasing restore obligation"
            ),
            Err(restore_error) => {
                tracing::error!(
                    error = %restore_error,
                    %session,
                    message = %id,
                    "rejected steer claim restore failed; retaining supervised restore obligation"
                );
                failed_ids.push(id.clone());
            }
        }
    }
    failed_ids
}

async fn restore_deferred_batch(
    session: &SessionId,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
    waiting_reason: Option<&str>,
) -> Vec<MessageId> {
    restore_deferred_ids(session, inbox, &batch.message_ids, waiting_reason).await
}

async fn restore_deferred_ids(
    session: &SessionId,
    inbox: &Inbox<'_>,
    message_ids: &[MessageId],
    waiting_reason: Option<&str>,
) -> Vec<MessageId> {
    let mut failed_ids = Vec::new();
    for id in message_ids {
        match inbox
            .restore_deferred_pre_entry_with_reason(id, session, waiting_reason)
            .await
        {
            Ok(1) => {}
            Ok(affected) => tracing::error!(
                %session,
                message = %id,
                affected,
                "deferred pre-entry claim was not restored exactly once (stale or already settled); releasing restore obligation"
            ),
            Err(restore_error) => {
                tracing::error!(
                    error = %restore_error,
                    %session,
                    message = %id,
                    "deferred pre-entry claim restore failed; retaining supervised restore obligation"
                );
                failed_ids.push(id.clone());
            }
        }
    }
    failed_ids
}

async fn retry_pending_pre_entry_restores(
    session: &SessionId,
    inbox: &Inbox<'_>,
    pending: &mut PendingPreEntryRestores,
) -> bool {
    if pending.is_empty() {
        return true;
    }
    let ids: Vec<MessageId> = pending.message_ids.iter().cloned().map(MessageId).collect();
    let failed = restore_deferred_ids(
        session,
        inbox,
        &ids,
        Some("deferred pre-entry delivery waiting for retry"),
    )
    .await;
    pending.message_ids.clear();
    for id in failed {
        pending.message_ids.insert(id.0);
    }
    if pending.is_empty() {
        pending.clear_schedule();
        true
    } else {
        pending.schedule_next_backoff();
        false
    }
}

fn parse_operator_action_deferred_contract(error: &nexus_contracts::ContractError) -> Option<&str> {
    error
        .message
        .strip_prefix("headed_operator_action_deferred:")
        .map(str::trim)
}

fn delivery_uncertain_contract(error: &nexus_contracts::ContractError) -> bool {
    error.code == nexus_contracts::codes::DELIVERY_UNCERTAIN
        || error.message.starts_with("headed_delivery_uncertain:")
}

fn parse_pre_entry_deferred_contract(error: &nexus_contracts::ContractError) -> Option<&str> {
    error
        .message
        .strip_prefix("headed_pre_entry_deferred:")
        .map(str::trim)
}

fn pre_entry_deferred_contract_delay(reason: &str) -> std::time::Duration {
    let lower = reason.to_ascii_lowercase();
    if lower.contains("quota_exhausted") {
        QUOTA_EXHAUSTED_FALLBACK_RECHECK_DELAY
    } else if lower.contains("input prompt never rendered")
        || lower.contains("terminal did not become ready")
    {
        PROMPT_NOT_READY_RECHECK_DELAY
    } else {
        BOUNDARY_RECHECK_DELAY
    }
}

async fn queue_claimed_batch(
    session: &SessionId,
    deps: &LoopDeps,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
) -> QueueBatchOutcome {
    if deps.turn_exec.bus_delivery_held(session) {
        return QueueBatchOutcome::Deferred {
            delay: std::time::Duration::ZERO,
            reason: "waiting on a question".into(),
            failed_restore_ids: restore_deferred_batch(
                session,
                inbox,
                batch,
                Some("waiting on a question"),
            )
            .await,
        };
    }
    let accepted_event = bus_user_input_event(session, batch);
    let text = render_identified_input_for(batch, &session.0);
    // Use only the ordinary input port: a binding may have changed after the queue/steer
    // capability probe. This path must never invoke explicit steer/cancel on its replacement.
    // Bound input-lock acquisition, the write and its receipt together. Durable settlement
    // stays outside the cancelled transport future and an uncertain write is never retried.
    // A natively queued input returns at its queued receipt: it settles on its own submit record
    // later, outside this bound, and the next message can be written at once.
    match tokio::time::timeout(
        deps.completion_timeout,
        deps.turn_exec
            .queue_prompt_observed(session, text, deps.events.clone(), accepted_event),
    )
    .await
    {
        Ok(Ok(nexus_contracts::BusPromptAdmission::Submitted)) => {
            mark_batch_delivered(session, deps, inbox, batch).await;
            QueueBatchOutcome::Delivered
        }
        Ok(Ok(nexus_contracts::BusPromptAdmission::NativeQueued(settlement))) => {
            tracing::info!(
                target: "nexus_dispatch::loop",
                session = %session,
                count = batch.counts.total,
                "bus input queued natively; settling on its submit record"
            );
            settle_natively_queued_batch(session.clone(), deps.clone(), batch.clone(), settlement);
            QueueBatchOutcome::Delivered
        }
        Ok(Err(error)) if parse_operator_action_deferred_contract(&error).is_some() => {
            let reason = parse_operator_action_deferred_contract(&error)
                .unwrap_or("operator action required")
                .to_string();
            tracing::warn!(
                target: "nexus_dispatch::loop",
                session = %session,
                reason = %reason,
                count = batch.counts.total,
                "operator action required; holding queued pre-entry delivery for retry"
            );
            let failed_restore_ids =
                restore_deferred_batch(session, inbox, batch, Some(&reason)).await;
            QueueBatchOutcome::OperatorActionHold {
                delay: OPERATOR_ACTION_RECHECK_DELAY,
                reason,
                failed_restore_ids,
            }
        }
        Ok(Err(error)) if native_steer_was_not_admitted(&error) => {
            // The ordinary queue port may implement a non-cancelling native steer. A rejected
            // precondition proves this input was not admitted; retain it for the main boundary
            // while keeping the RPC-boundary attempt count via `restore_rejected_steer`.
            QueueBatchOutcome::Deferred {
                delay: BOUNDARY_RECHECK_DELAY,
                reason: error.message,
                failed_restore_ids: restore_rejected_steer_batch(session, inbox, batch).await,
            }
        }
        Ok(Err(error)) if parse_pre_entry_deferred_contract(&error).is_some() => {
            let reason = parse_pre_entry_deferred_contract(&error).unwrap_or("");
            let delay = pre_entry_deferred_contract_delay(reason);
            tracing::info!(
                target: "nexus_dispatch::loop",
                session = %session,
                reason = %error.message,
                count = batch.counts.total,
                "pre-entry queued delivery deferred; restoring notified batch for retry"
            );
            let failed_restore_ids = restore_deferred_batch(
                session,
                inbox,
                batch,
                Some(if reason.is_empty() {
                    error.message.as_str()
                } else {
                    reason
                }),
            )
            .await;
            QueueBatchOutcome::Deferred {
                delay,
                reason: error.message,
                failed_restore_ids,
            }
        }
        Ok(Err(error)) if contract_should_hold_for_revival(&error) => {
            tracing::warn!(
                target: "nexus_dispatch::loop",
                session = %session,
                error = %error,
                count = batch.counts.total,
                "runtime unavailable or native binding replaced during queued delivery; holding batch for revival"
            );
            let failed_restore_ids =
                restore_deferred_batch(session, inbox, batch, Some(&error.message)).await;
            QueueBatchOutcome::Deferred {
                delay: BOUNDARY_RECHECK_DELAY,
                reason: error.message,
                failed_restore_ids,
            }
        }
        Ok(Err(error)) => {
            let failed_restore_ids =
                handle_inject_error(session, deps, inbox, batch, InjectError::Contract(error))
                    .await;
            QueueBatchOutcome::Failed { failed_restore_ids }
        }
        Err(_) => {
            let error = nexus_contracts::ContractError {
                code: nexus_contracts::codes::DELIVERY_UNCERTAIN,
                message: "headed_delivery_uncertain: native input receipt deadline elapsed".into(),
            };
            handle_inject_error(session, deps, inbox, batch, InjectError::Contract(error)).await;
            QueueBatchOutcome::Failed {
                failed_restore_ids: Vec::new(),
            }
        }
    }
}

/// Settle a natively queued bus batch when its submit record arrives (delivered), or as
/// delivery outcome unknown when it can no longer arrive. Never bounded by the completion
/// timeout and never replayed: the input is in the harness's own queue.
fn settle_natively_queued_batch(
    session: SessionId,
    deps: LoopDeps,
    batch: NexusBatch,
    settlement: nexus_contracts::NativeQueueSettlement,
) {
    tokio::spawn(async move {
        // Kept until the batch is put back: a harness may keep its input lane closed until the
        // settlement is dropped, so no later batch writes ahead of a put-back one.
        let mut settlement = settlement;
        let result = (&mut settlement).await;
        let inbox = Inbox::new(&deps.store);
        match result {
            Ok(()) => {
                drop(settlement);
                mark_batch_delivered(&session, &deps, &inbox, &batch).await;
            }
            // A delivery that held after its paste ended with the paste taken back and nothing
            // submitted: never dead-letter it; it goes back to the notified boundary for retry.
            Err(message) if message.starts_with("headed_pre_entry_deferred:") => {
                let head = batch
                    .message_ids
                    .first()
                    .map(|id| id.0.as_str())
                    .unwrap_or("none");
                tracing::info!(
                    target: "nexus_dispatch::loop",
                    event = "delivery.queue.deferred",
                    outcome = "held",
                    session_id = %session,
                    session = %session,
                    client_message_id = head,
                    message_id = head,
                    reason = %message,
                    count = batch.counts.total,
                    "held delivery ended unsubmitted; restoring the batch for retry"
                );
                let waiting_reason = message
                    .strip_prefix("headed_pre_entry_deferred:")
                    .map(str::trim)
                    .filter(|r| !r.is_empty())
                    .unwrap_or(&message);
                let mut failed =
                    restore_deferred_batch(&session, &inbox, &batch, Some(waiting_reason)).await;
                // Never left injecting until a restart: retried here with a capped backoff, the
                // way the main loop retries its own failed restores. The settlement (and so the
                // harness's parked input lane) is kept until the batch is back, so no later batch
                // writes ahead of it; past `HELD_RESTORE_PARK_MAX` the lane is let go (the store
                // keeps failing) rather than stall the session for good.
                let parked_since = std::time::Instant::now();
                let mut settlement = Some(settlement);
                let mut delay = HELD_RESTORE_RETRY_MIN;
                while !failed.is_empty() {
                    if parked_since.elapsed() >= HELD_RESTORE_PARK_MAX {
                        settlement.take();
                    }
                    tracing::error!(
                        target: "nexus_dispatch::loop",
                        session = %session,
                        count = failed.len(),
                        retry_in_ms = delay.as_millis() as u64,
                        "held delivery restore failed; retrying"
                    );
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(HELD_RESTORE_RETRY_MAX);
                    failed =
                        restore_deferred_ids(&session, &inbox, &failed, Some(waiting_reason)).await;
                }
                drop(settlement);
                deps.bell.ring(&session);
            }
            Err(message) => {
                drop(settlement);
                let error = nexus_contracts::ContractError {
                    code: -32004,
                    message: if message.starts_with("headed_delivery_uncertain:") {
                        message
                    } else {
                        format!("headed_delivery_uncertain: {message}")
                    },
                };
                let _ = handle_inject_error(
                    &session,
                    &deps,
                    &inbox,
                    &batch,
                    InjectError::Contract(error),
                )
                .await;
            }
        }
    });
}

fn native_steer_was_not_admitted(error: &nexus_contracts::ContractError) -> bool {
    error.code == nexus_contracts::codes::ACTIVE_TURN_REQUIRED
        || error.code == -32002
        || matches!(
            error.message.as_str(),
            "cannot steer a review turn"
                | "cannot steer a compact turn"
                | "native ACP request capacity refused"
                | "native ACP submission capacity refused"
                | "ACP native Stop settlement is pending; prompt was not submitted"
        )
}

async fn handle_inject_error(
    session: &SessionId,
    deps: &LoopDeps,
    inbox: &Inbox<'_>,
    batch: &NexusBatch,
    error: InjectError,
) -> Vec<MessageId> {
    let (code, reason, details) = match error {
        InjectError::ProviderLimit(limit) => {
            tracing::error!(
                target: "nexus_dispatch::loop",
                session = %session,
                harness = ?limit.harness,
                reason = ?limit.reason,
                provider = limit.provider.as_deref().unwrap_or(""),
                model = limit.model.as_deref().unwrap_or(""),
                source = %limit.source,
                "provider limit; settling this delivery as terminal"
            );
            deps.registry.enter_provider_limited_unless_held(session);
            (
                PROVIDER_LIMIT_ERROR_CODE,
                format!("provider limit: {:?}", limit.reason),
                serde_json::to_string(&limit).ok(),
            )
        }
        InjectError::ProviderError(error) => {
            tracing::error!(
                target: "nexus_dispatch::loop",
                session = %session,
                harness = ?error.harness,
                reason = %error.reason,
                provider = error.provider.as_deref().unwrap_or(""),
                model = error.model.as_deref().unwrap_or(""),
                retryable = error.retryable,
                source = %error.source,
                "provider error; settling this attempt as terminal for explicit retry"
            );
            (
                PROVIDER_ERROR_CODE,
                error.reason.clone(),
                serde_json::to_string(&error).ok(),
            )
        }
        InjectError::OperatorAction(action) => {
            tracing::error!(
                target: "nexus_dispatch::loop",
                session = %session,
                harness = ?action.harness,
                reason = %action.reason,
                provider = action.provider.as_deref().unwrap_or(""),
                model = action.model.as_deref().unwrap_or(""),
                source = %action.source,
                "operator action required; settling this delivery as terminal"
            );
            deps.registry.enter_provider_limited_unless_held(session);
            (
                OPERATOR_ACTION_ERROR_CODE,
                action.reason.clone(),
                serde_json::to_string(&action).ok(),
            )
        }
        InjectError::CompletionTimeout { session: _, source } => {
            tracing::error!(%session, %source, "adapter completion timed out; terminal delivery error");
            (
                COMPLETION_TIMEOUT_ERROR_CODE,
                "harness accepted the prompt but model completion was not observed".to_string(),
                Some(serde_json::json!({ "source": source }).to_string()),
            )
        }
        InjectError::Deferred { reason, .. } => {
            tracing::info!(
                target: "nexus_dispatch::loop",
                %session,
                %reason,
                "deferred pre-entry delivery reached error handler; restoring notified claim"
            );
            return restore_deferred_batch(session, inbox, batch, Some(&reason)).await;
        }
        InjectError::OperatorActionHold { reason, .. } => {
            tracing::warn!(
                target: "nexus_dispatch::loop",
                %session,
                %reason,
                "operator action hold reached error handler; restoring notified claim"
            );
            deps.registry.enter_provider_limited_unless_held(session);
            return restore_deferred_batch(session, inbox, batch, Some(&reason)).await;
        }
        InjectError::Contract(error) if delivery_uncertain_contract(&error) => {
            // An Enter was sent (or a write may have been partial): never retried, never a
            // permanent lane failure. The composer holds nothing of ours.
            tracing::warn!(
                error = %error,
                session = %session,
                "headed delivery outcome unknown; settling as delivery_outcome_unknown"
            );
            (
                DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE,
                error.message.clone(),
                Some(serde_json::json!({ "rpcCode": error.code }).to_string()),
            )
        }
        InjectError::Contract(error) if contract_should_hold_for_revival(&error) => {
            tracing::warn!(
                target: "nexus_dispatch::loop",
                error = %error,
                session = %session,
                count = batch.counts.total,
                "runtime unavailable or native binding replaced; holding delivery for revival instead of terminalizing"
            );
            return restore_deferred_batch(session, inbox, batch, Some(&error.message)).await;
        }
        InjectError::Contract(error) => {
            let unreachable = contract_is_target_unreachable(&error);
            tracing::error!(
                error = %error,
                session = %session,
                "inject_turn failed; settling this delivery as terminal"
            );
            (
                if unreachable {
                    TARGET_UNREACHABLE_ERROR_CODE
                } else {
                    CONTRACT_ERROR_CODE
                },
                error.message.clone(),
                Some(serde_json::json!({ "rpcCode": error.code }).to_string()),
            )
        }
    };

    for id in &batch.message_ids {
        match inbox
            .mark_delivery_error(id, session, code, &reason, details.as_deref())
            .await
        {
            Ok(1) => project_delivery_settlement(session, deps, inbox, id).await,
            Ok(affected) => tracing::error!(
                %session,
                message = %id,
                affected,
                error_code = code,
                "terminal delivery error did not settle exactly one row"
            ),
            Err(error) => tracing::error!(
                %error,
                %session,
                message = %id,
                error_code = code,
                "terminal delivery settlement failed"
            ),
        }
    }
    if code != DELIVERY_OUTCOME_UNKNOWN_ERROR_CODE {
        notify_terminal_delivery_failure(session, deps, batch, code, &reason).await;
    }
    Vec::new()
}

async fn notify_operator_action_hold(
    session: &SessionId,
    deps: &LoopDeps,
    batch: &NexusBatch,
    reason: &str,
    record_lifecycle: bool,
    notified_senders: &mut HashSet<String>,
) {
    let sessions = Sessions::new(&deps.store);
    let recipient_label = sessions
        .find_by_session_id(session)
        .await
        .ok()
        .flatten()
        .map(|row| row.display_name().to_string())
        .unwrap_or_else(|| session.0.clone());

    if record_lifecycle {
        let data = serde_json::json!({
            "reason": reason,
            "status": "held",
        })
        .to_string();
        if let Err(error) = DeveloperEvents::new(&deps.store)
            .append_agent_lifecycle_with_data(
                &recipient_label,
                session,
                "operator_action_required",
                Some(reason),
                Some(&data),
                nexus_common::now(),
            )
            .await
        {
            tracing::warn!(
                %error,
                %session,
                "failed to append operator_action_required lifecycle event"
            );
        }
    }

    let mut senders = Vec::new();
    for msg in batch.dms.iter().chain(batch.threads.iter()) {
        if msg.kind == Kind::Notification {
            continue;
        }
        let sender = msg.from.trim();
        if sender.is_empty() || sender == recipient_label || sender == session.0 {
            continue;
        }
        if notified_senders.insert(sender.to_string()) {
            senders.push(sender.to_string());
        }
    }
    if senders.is_empty() {
        return;
    }

    let trimmed_reason = reason.trim();
    let reason_detail = trimmed_reason
        .strip_prefix("operator action required:")
        .map(str::trim)
        .filter(|detail| !detail.is_empty())
        .or_else(|| {
            (!trimmed_reason.is_empty()
                && !trimmed_reason.eq_ignore_ascii_case("operator action required"))
            .then_some(trimmed_reason)
        });
    let paren = match reason_detail {
        Some(detail) => format!("operator action required: {detail}"),
        None => "operator action required".to_string(),
    };
    let body = format!(
        "Delivery to {recipient_label} ({}) is held — waiting for setup ({paren}). \
         Your message is queued and will be delivered automatically once setup completes.",
        session.0
    );
    emit_sender_delivery_notices_with_ports(
        session,
        &deps.store,
        &deps.events,
        Some((&deps.registry, &deps.bell)),
        &deps.project,
        &senders,
        &body,
        true,
    )
    .await;
}

/// Notify local agent senders when a receiver fails delivery terminally (either on harness
/// injection failure/timeout or on daemon pre-injection dead/unreachable settlement).
///
/// Anti-loop: callers filter out `Kind::Notification` messages before building `senders`, and the
/// emitted notice itself uses `Kind::Notification` with `emit_even_without_session = false`.
pub async fn notify_terminal_delivery_failure_to_senders(
    recipient_session: &SessionId,
    store: &Store,
    events: &Arc<dyn EventSink>,
    wake: Option<(&AgentRegistry, &Bell)>,
    default_project: &str,
    senders: &[String],
    code: &str,
    reason: &str,
) {
    let sessions = Sessions::new(store);
    let recipient_label = sessions
        .find_by_session_id(recipient_session)
        .await
        .ok()
        .flatten()
        .map(|row| row.display_name().to_string())
        .unwrap_or_else(|| recipient_session.0.clone());

    let mut seen = HashSet::new();
    let mut unique_senders = Vec::new();
    for raw in senders {
        let sender = raw.trim();
        if sender.is_empty() || sender == recipient_label || sender == recipient_session.0 {
            continue;
        }
        if seen.insert(sender.to_string()) {
            unique_senders.push(sender.to_string());
        }
    }
    if unique_senders.is_empty() {
        return;
    }

    let body = format!(
        "Delivery to {recipient_label} ({}) failed ({code}): {reason}.",
        recipient_session.0
    );
    emit_sender_delivery_notices_with_ports(
        recipient_session,
        store,
        events,
        wake,
        default_project,
        &unique_senders,
        &body,
        false,
    )
    .await;
}

async fn notify_terminal_delivery_failure(
    session: &SessionId,
    deps: &LoopDeps,
    batch: &NexusBatch,
    code: &str,
    reason: &str,
) {
    let senders: Vec<String> = batch
        .dms
        .iter()
        .chain(batch.threads.iter())
        .filter(|msg| msg.kind != Kind::Notification)
        .map(|msg| msg.from.clone())
        .collect();
    if senders.is_empty() {
        return;
    }
    notify_terminal_delivery_failure_to_senders(
        session,
        &deps.store,
        &deps.events,
        Some((&deps.registry, &deps.bell)),
        &deps.project,
        &senders,
        code,
        reason,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn emit_sender_delivery_notices_with_ports(
    recipient_session: &SessionId,
    store: &Store,
    events: &Arc<dyn EventSink>,
    wake: Option<(&AgentRegistry, &Bell)>,
    default_project: &str,
    senders: &[String],
    body: &str,
    emit_even_without_session: bool,
) {
    let sessions = Sessions::new(store);
    let messages = Messages::new(store);
    let inbox = Inbox::new(store);
    for sender in senders {
        let sender_row = match sessions.find_by_name(default_project, sender).await {
            Ok(Some(row)) => Some(row),
            Ok(None) => sessions
                .find_by_name_any_project(sender)
                .await
                .ok()
                .flatten(),
            Err(_) => None,
        };
        if let Some(row) = &sender_row {
            if row.session_id == *recipient_session {
                continue;
            }
        } else if !emit_even_without_session {
            continue;
        }

        let notice = Message {
            id: nexus_common::new_message_id(),
            project: ProjectId(
                sender_row
                    .as_ref()
                    .map(|row| row.project.clone())
                    .unwrap_or_else(|| default_project.to_string()),
            ),
            from: "nexus".to_string(),
            scope: Scope::Dm,
            thread: None,
            topic: None,
            body: body.to_string(),
            summary: None,
            provenance: Provenance {
                from: "nexus".to_string(),
                kind: Kind::Notification,
                locality: Locality::Local,
                access: None,
                via: None,
                node: None,
                thread: None,
                topic: None,
                stamp: None,
            },
            created_at: nexus_common::now(),
            auto_reply: false,
            relay: None,
        };
        let to_agent_id = sender_row.as_ref().and_then(|row| row.agent_id.as_deref());
        if let Err(error) = messages
            .insert_with_agents(&notice, None, to_agent_id)
            .await
        {
            tracing::warn!(
                %error,
                sender = %sender,
                recipient = %recipient_session,
                "failed to insert sender delivery notice"
            );
            continue;
        }
        if let Some(row) = &sender_row {
            if let Err(error) = inbox.enqueue(&notice.id, &row.session_id).await {
                tracing::warn!(
                    %error,
                    sender = %sender,
                    sender_session = %row.session_id,
                    "failed to enqueue sender delivery notice"
                );
            } else if let Some((registry, bell)) = wake {
                if WakePolicy::should_wake(registry.get(&row.session_id), Kind::Notification)
                    != WakeDecision::Hold
                {
                    bell.ring(&row.session_id);
                }
            }
        }
        if let Ok(effects) = messages.gateway_projection_effects(&notice.id).await {
            for effect in effects {
                events.project(effect).await;
            }
        }
        events
            .emit(WsEvent::NotificationReceived {
                notif_id: notice.id,
                routed_to: vec![sender.clone()],
            })
            .await;
    }
}

async fn project_delivery_settlement(
    session: &SessionId,
    deps: &LoopDeps,
    inbox: &Inbox<'_>,
    message: &nexus_contracts::ids::MessageId,
) {
    match inbox.gateway_delivery_effect(message, session).await {
        Ok(Some(effect)) => {
            deps.events.project(effect).await;
            if let Err(error) = inbox.discard_settled_message_if_complete(message).await {
                tracing::error!(
                    %error,
                    %session,
                    message = %message,
                    "failed to discard completed boot-scoped delivery residue"
                );
            }
        }
        Ok(None) => tracing::error!(
            %session,
            message = %message,
            "terminal delivery row committed without a projection snapshot"
        ),
        Err(error) => tracing::error!(
            %error,
            %session,
            message = %message,
            "failed to build committed delivery projection"
        ),
    }
}

fn contract_is_target_unreachable(error: &nexus_contracts::ContractError) -> bool {
    let message = error.message.to_ascii_lowercase();
    message.contains("not receiving turns")
        || message.contains("not live")
        || message.contains("offline")
        || message.contains("unreachable")
        || message.contains("no transport")
        || message.contains("exited before")
        || message.contains("no harness bound")
        || message.contains("runtime unavailable")
        || message.contains("runtime is unavailable")
}

/// Pre-entry binding replacement or unavailable runtime must HOLD deliveries for automatic
/// redelivery on revival instead of dropping them as terminal (T-1864). Uncertain post-write
/// outcomes (`delivery_uncertain_contract` or queued-outcome-unknown) still settle as
/// `delivery_outcome_unknown` so an already-submitted turn is never replayed.
fn contract_should_hold_for_revival(error: &nexus_contracts::ContractError) -> bool {
    if delivery_uncertain_contract(error) {
        return false;
    }
    let message = error.message.to_ascii_lowercase();
    if message.contains("delivery outcome unknown")
        || message.contains("while the input was queued")
    {
        return false;
    }
    message.contains("native binding was replaced")
        || message.contains("external holder")
        || contract_is_target_unreachable(error)
}

fn bus_user_input_event(session: &SessionId, batch: &NexusBatch) -> WsEvent {
    let message_ids: Vec<String> = batch.message_ids.iter().map(|id| id.0.clone()).collect();
    let client_message_id = if message_ids.is_empty() {
        "bus:empty".to_string()
    } else {
        format!("bus:{}", message_ids.join(","))
    };
    WsEvent::AgentUpdate {
        session_id: session.clone(),
        kind: AgentUpdateKind::UserInput,
        data: serde_json::json!({
            "text": render_injected_turn_for(batch, &session.0),
            "source": "bus",
            "sourceLane": "message.created",
            "clientMessageId": client_message_id,
            "messageIds": message_ids,
            "counts": {
                "dms": batch.counts.dms,
                "thread": batch.counts.thread,
                "total": batch.counts.total,
            },
        }),
    }
}

#[cfg(test)]
mod quota_and_backoff_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn deferred_loop_backs_off_prompt_not_rendered_and_parks_timed_quota() {
        let mut tracker = DeferredLoopTracker::default();
        let base = PROMPT_NOT_READY_RECHECK_DELAY;
        let prompt_err = "headed raw PTY input prompt never rendered within 30s (Antigravity, agy_unknown_footer)";

        tracker.consecutive_deferrals = 1;
        assert_eq!(
            tracker.recheck_delay(base, prompt_err),
            Some(Duration::from_secs(5))
        );
        tracker.consecutive_deferrals = 3;
        assert_eq!(
            tracker.recheck_delay(base, prompt_err),
            Some(Duration::from_secs(5))
        );
        tracker.consecutive_deferrals = 4;
        assert_eq!(
            tracker.recheck_delay(base, prompt_err),
            Some(Duration::from_secs(15))
        );
        tracker.consecutive_deferrals = 5;
        assert_eq!(
            tracker.recheck_delay(base, prompt_err),
            Some(Duration::from_secs(60))
        );
        tracker.consecutive_deferrals = 6;
        assert_eq!(
            tracker.recheck_delay(base, prompt_err),
            Some(Duration::from_secs(300))
        );
        tracker.consecutive_deferrals = 54;
        assert_eq!(
            tracker.recheck_delay(base, prompt_err),
            Some(Duration::from_secs(300))
        );

        // Timed quota_exhausted parks completely (None) so zero polling occurs before reset time.
        assert_eq!(
            tracker.recheck_delay(
                QUOTA_EXHAUSTED_FALLBACK_RECHECK_DELAY,
                "quota_exhausted_timed: Limit reached, back at 5:09 AM; messages wait"
            ),
            None
        );
        // Untimed quota_exhausted uses quiet 5-minute fallback.
        assert_eq!(
            tracker.recheck_delay(
                QUOTA_EXHAUSTED_FALLBACK_RECHECK_DELAY,
                "quota_exhausted: Limit reached; messages wait"
            ),
            Some(Duration::from_secs(300))
        );
    }
}
