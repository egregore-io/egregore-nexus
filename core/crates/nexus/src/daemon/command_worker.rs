//! Store-backed command ingress worker.
//!
//! Producers submit rows to `command_intents`; this daemon-local worker claims those rows and
//! executes the real operation through the existing daemon services and dispatch registry. This
//! removes caller dependencies on daemon ingress transports while keeping the daemon as the only
//! writer of canonical delivery, identity, lifecycle, and control state.
//! `source.push` carries its command-envelope idempotency key through an internal service seam
//! because crash-reclaim identity is transaction context, not part of the public producer payload.
//!
//! Authenticated native command rows resolve their caller from the registered session `client_key`
//! only. The one client-key-less human lane is a Gateway-authenticated external transport
//! principal on `message.post.send`; it is bound by its `x_*` principal id and `transport:*`
//! session evidence and never resolves through a mutable name. Verified registered command
//! activity refreshes that caller session's heartbeat and runtime presence.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use serde::Serialize;
use serde_json::Value;
use tokio::task::JoinHandle;

use nexus_common::{now, NexusError};
use nexus_contracts::{
    codes, entity_kind, AgentId, Caller, ContractError, Kind, Locality, MessageId,
    NotifyCommandRequest, NotifyRequest, PromptRequest, Request, RpcError, SessionId, Tier,
    JSONRPC_VERSION,
};
use nexus_store::command_kinds;
use nexus_store::repos::{
    AgentRef, Agents, CommandIntentRow, CommandIntents, DaemonState, Inbox, PromptCommandOutcome,
    Sessions,
};
use nexus_store::types::SessionRow;

use crate::daemon::app::AppState;
use crate::daemon::retention_policy::{maybe_reap_operational_tables, RetentionPolicyState};
use crate::daemon::routing;
use crate::local_operator::LOCAL_OPERATOR_SESSION_ID;

const POLL_INTERVAL: Duration = Duration::from_millis(250);
const LEASE_MS: i64 = 15_000;
/// Prompt execution is guarded by a 45s timeout in production. Keep its normal report deadline
/// inside the claim lease; an expired armed attempt becomes uncertain, never reclaimable.
const HARNESS_PROMPT_LEASE_MS: i64 = 60_000;
/// Non-native redirect adapters keep the command alive until the replacement turn finishes.
/// Match the ACP turn ceiling so an interrupt-and-send row cannot be reclaimed mid-turn.
const HARNESS_REDIRECT_LEASE_MS: i64 = 660_000;
/// One command-worker slice for held inbox consumes.
///
/// Client-facing listen loops can ask for a longer held-receive window, but the daemon command row
/// itself must complete well before its lease can be reclaimed. Keeping one consume to this slice
/// lets CLI/MCP callers re-issue after daemon restarts and prevents a dead long-poll from pinning
/// the inbox lane.
const INBOX_CONSUME_SLICE_MS: u32 = 1_000;
#[cfg(not(test))]
const HARNESS_PROMPT_EXECUTION_TIMEOUT: Duration = Duration::from_secs(45);
#[cfg(test)]
const HARNESS_PROMPT_EXECUTION_TIMEOUT: Duration = Duration::from_millis(250);
// Preserve completion-bound interrupt-and-send adapters (600s), within the redirect lease.
// Receipt-aware adapters settle a closed native turn promptly; this is the final safety ceiling.
#[cfg(not(test))]
const HARNESS_STEER_EXECUTION_TIMEOUT: Duration = Duration::from_secs(630);
#[cfg(test)]
const HARNESS_STEER_EXECUTION_TIMEOUT: Duration = Duration::from_millis(250);

/// Bounded drain window for in-flight daemon turns during graceful shutdown.
const SHUTDOWN_ACTIVE_TURN_DRAIN_BUDGET: Duration = Duration::from_millis(1_500);
/// Bounded flush window for detached projection tasks after native turns finish on shutdown.
const PROJECTION_SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

/// One in-memory attempt, not a session owner or evidence of native acceptance. The durable
/// started fence is armed first; this permit only prevents detached preflight from entering late.
#[derive(Clone)]
pub(crate) struct PromptAttempt(Arc<PromptAttemptState>);

struct PromptAttemptState {
    entry: AtomicU8,
    shutdown_rejected: AtomicBool,
    allows_transport_acceptance: bool,
    accepted_by_transport: AtomicBool,
    busy_deferred: AtomicBool,
    boot_wait: std::sync::OnceLock<(SessionId, u64)>,
    interrupted_settled: AtomicBool,
    deadline: tokio::time::Instant,
    tagged_input: std::sync::Mutex<Option<Arc<routing::PromptDeliveryEvents>>>,
    command_claim: std::sync::OnceLock<(String, i64)>,
    stop_fence: std::sync::OnceLock<(String, u64)>,
}

impl PromptAttempt {
    const PENDING: u8 = 0;
    const ENTERED: u8 = 1;
    const CLOSED_BEFORE_ENTRY: u8 = 2;

    #[allow(dead_code)]
    fn new(deadline: tokio::time::Instant) -> Self {
        Self::with_transport_acceptance(deadline, false)
    }

    fn with_transport_acceptance(
        deadline: tokio::time::Instant,
        allows_transport_acceptance: bool,
    ) -> Self {
        Self(Arc::new(PromptAttemptState {
            entry: AtomicU8::new(Self::PENDING),
            shutdown_rejected: AtomicBool::new(false),
            allows_transport_acceptance,
            accepted_by_transport: AtomicBool::new(false),
            busy_deferred: AtomicBool::new(false),
            boot_wait: std::sync::OnceLock::new(),
            interrupted_settled: AtomicBool::new(false),
            deadline,
            tagged_input: Default::default(),
            command_claim: Default::default(),
            stop_fence: Default::default(),
        }))
    }

    pub(super) fn command_claim(&self) -> Option<&(String, i64)> {
        self.0.command_claim.get()
    }

    pub(super) fn set_stop_fence(&self, session_id: String, epoch: u64) {
        let _ = self.0.stop_fence.set((session_id, epoch));
    }

    pub(crate) fn stop_fence(&self) -> Option<&(String, u64)> {
        self.0.stop_fence.get()
    }

    pub(crate) fn mark_interrupted_settled(&self) {
        self.0.interrupted_settled.store(true, Ordering::Release);
    }

    pub(crate) fn was_interrupted_settled(&self) -> bool {
        self.0.interrupted_settled.load(Ordering::Acquire)
    }

    pub(super) fn entered(&self) -> bool {
        self.0.entry.load(Ordering::Acquire) == Self::ENTERED
    }

    pub(super) fn track_tagged_input(&self, input: Arc<routing::PromptDeliveryEvents>) {
        *self.0.tagged_input.lock().unwrap() = Some(input);
    }

    fn tracked_delivery(&self) -> Option<Arc<routing::PromptDeliveryEvents>> {
        self.0.tagged_input.lock().unwrap().clone()
    }

    async fn unresolved(&self, reason: &str) -> PromptAttemptOutcome {
        let input = self.tracked_delivery();
        if self.entered() {
            if let Some(input) = input.filter(|input| input.is_armed()) {
                nexus_contracts::EventSink::input_delivery_unknown(&*input, reason).await;
                return PromptAttemptOutcome::AcceptedByTransport(input.written_receipt());
            }
        }
        PromptAttemptOutcome::Uncertain
    }

    pub(crate) fn allows_transport_acceptance(&self) -> bool {
        self.0.allows_transport_acceptance
    }

    pub(crate) fn mark_accepted_by_transport(&self) {
        self.0.accepted_by_transport.store(true, Ordering::Release);
    }

    pub(crate) fn mark_busy_deferred(&self) {
        self.0.busy_deferred.store(true, Ordering::Release);
    }

    pub(crate) fn mark_boot_wait_deferred(&self, session_id: SessionId, ready_epoch: u64) {
        let _ = self.0.boot_wait.set((session_id, ready_epoch));
    }

    fn boot_wait(&self) -> Option<&(SessionId, u64)> {
        self.0.boot_wait.get()
    }

    pub(crate) fn try_enter(&self) -> bool {
        if tokio::time::Instant::now() >= self.0.deadline {
            self.close_before_entry();
            return false;
        }
        self.0
            .entry
            .compare_exchange(
                Self::PENDING,
                Self::ENTERED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    fn close_before_entry(&self) -> bool {
        self.0
            .entry
            .compare_exchange(
                Self::PENDING,
                Self::CLOSED_BEFORE_ENTRY,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Typed witness supplied only by AppState's shutdown fence, never inferred from RPC text.
    pub(crate) fn reject_for_shutdown(&self) {
        if tokio::time::Instant::now() >= self.0.deadline {
            self.close_before_entry();
            return;
        }
        if self.close_before_entry() {
            self.0.shutdown_rejected.store(true, Ordering::Release);
        }
    }
}

enum PromptAttemptOutcome {
    Completed(Value),
    AcceptedByTransport(Value),
    Interrupted,
    BusyDeferred { setup_hold: bool },
    BootWaitDeferred {
        session_id: SessionId,
        deadline: std::time::Instant,
        ready_epoch: u64,
    },
    Rejected(ContractError),
    DeferredForShutdown,
    Uncertain,
}

/// Spawn the daemon's command-intent worker loops.
///
/// `inbox.consume` is a held-receive operation: it may intentionally wait for a bell before
/// returning. Keeping it on the same serial lane as write/control commands lets one long poll block
/// unrelated sends. Harness launch/warm/prompt commands can also wait on process startup or a whole
/// model turn. The worker therefore keeps held inbox consumes and held harness operations off the
/// write/control lane while preserving the same command-intent dispatch spine. Prompt intents are
/// additionally spawned per claim and serialized only by target-session claim rules.
pub fn spawn(state: AppState) -> JoinHandle<()> {
    tokio::spawn(supervise_worker_lanes(state))
}

/// Fence new ingress and wake idle lanes so the daemon can drain every command accepted before
/// this boundary, plus the provider turns those commands start, before tearing down transports.
pub async fn begin_shutdown(state: &AppState) {
    state.begin_command_worker_shutdown().await;
}

/// Await transport-reported in-flight daemon turns within a bounded shutdown drain budget.
///
/// Headed PTY transports exclude long-running observed interactive turns via
/// [`shutdown_drain_turn_sessions`](nexus_contracts::AgentTurnExecutionPort::shutdown_drain_turn_sessions)
/// so restarts do not stall waiting on multi-minute terminal turns.
pub async fn wait_for_active_turns(state: &AppState) {
    let deadline = tokio::time::Instant::now() + SHUTDOWN_ACTIVE_TURN_DRAIN_BUDGET;
    loop {
        let sessions = state.agent.shutdown_drain_turn_sessions();
        if sessions.is_empty() {
            break;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            tracing::warn!(
                remaining_sessions = sessions.len(),
                "shutdown active-turn drain budget elapsed; proceeding with transport detach"
            );
            break;
        }
        let mut timed_out = false;
        for session in sessions {
            let step_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if step_remaining.is_zero() {
                timed_out = true;
                break;
            }
            match tokio::time::timeout(
                step_remaining,
                state.agent.wait_for_shutdown_turn_completion(&session),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(
                        %error,
                        session_id = %session.0,
                        "active turn completion boundary unavailable during shutdown"
                    );
                    let sleep_for = POLL_INTERVAL
                        .min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                    if sleep_for.is_zero() {
                        timed_out = true;
                    } else {
                        tokio::time::sleep(sleep_for).await;
                    }
                    break;
                }
                Err(_) => {
                    tracing::warn!(
                        session_id = %session.0,
                        "shutdown active-turn wait timed out; proceeding with transport detach"
                    );
                    timed_out = true;
                    break;
                }
            }
        }
        if timed_out {
            break;
        }
    }
    state
        .agent
        .flush_pending_projections(PROJECTION_SHUTDOWN_FLUSH_TIMEOUT)
        .await;
}

/// Claim and execute at most one pending command. Returns `true` when a row was claimed.
pub async fn process_next(state: &AppState) -> Result<bool, NexusError> {
    process_next_for_lane_boxed(state, WorkerLane::Any).await
}

#[inline(never)]
fn process_next_for_lane_boxed<'a>(
    state: &'a AppState,
    lane: WorkerLane,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, NexusError>> + Send + 'a>> {
    Box::pin(process_next_for_lane(state, lane))
}

#[inline(never)]
fn complete_claimed_row_boxed<'a>(
    state: &'a AppState,
    row: CommandIntentRow,
    lane: WorkerLane,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<ClaimedRowDisposition, NexusError>> + Send + 'a>,
> {
    Box::pin(complete_claimed_row_with_fence(state, row, lane, None))
}

#[inline(never)]
fn complete_claimed_row_with_fence_boxed<'a>(
    state: &'a AppState,
    row: CommandIntentRow,
    lane: WorkerLane,
    stop_fence: Option<(String, u64)>,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<ClaimedRowDisposition, NexusError>> + Send + 'a>,
> {
    Box::pin(complete_claimed_row_with_fence(
        state, row, lane, stop_fence,
    ))
}

#[inline(never)]
fn execute_prompt_attempt_boxed<'a>(
    state: &'a AppState,
    row: CommandIntentRow,
    started_at: i64,
    stop_fence: Option<(String, u64)>,
) -> std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = (
                    PromptAttemptOutcome,
                    Option<Arc<routing::PromptDeliveryEvents>>,
                ),
            > + Send
            + 'a,
    >,
> {
    Box::pin(execute_prompt_attempt(state, row, started_at, stop_fence))
}

#[inline(never)]
fn execute_rpc_boxed<'a>(
    state: &'a AppState,
    row: CommandIntentRow,
    attempt: Option<&'a PromptAttempt>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, RpcError>> + Send + 'a>> {
    Box::pin(execute_rpc(state, row, attempt))
}

#[inline(never)]
fn route_request_for_prompt_attempt_boxed<'a>(
    state: &'a AppState,
    caller: Option<Caller>,
    request: Request,
    attempt: Option<&'a PromptAttempt>,
    provenance: nexus_contracts::VerifiedMessageProvenance,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = nexus_contracts::Response> + Send + 'a>> {
    Box::pin(routing::route_request_with_provenance(
        state,
        caller,
        request,
        attempt,
        provenance,
    ))
}

async fn supervise_worker_lanes(state: AppState) {
    // Bounded boot sweep BEFORE any worker lane claims a row:
    // 1. Move undelivered `harness.prompt`/`harness.steer` rows past the 1h TTL (or targeting a
    //    dead runtime) into the existing DLQ so days-old messages never fire late once an orphan
    //    blocker is cleared.
    // 2. Mark orphaned `pending` `initial_prompt_deliveries` for stopped/missing runtimes as
    //    `failed` (`runtime_stopped`) and record them in the DLQ.
    // 3. Move undelivered bus messages past the 24h TTL into the DLQ.
    let boot_now = now();
    let retention = crate::daemon::retention_policy::OperationalRetentionPolicy::from_state(&state);
    match CommandIntents::new(&state.store)
        .dead_letter_undeliverable_prompt_steers(boot_now, retention.prompt_steer_dlq_ttl_ms)
        .await
    {
        Ok(moved) if !moved.is_empty() => {
            tracing::warn!(
                target: "nexus::command_worker",
                moved_count = moved.len(),
                "boot sweep moved undeliverable prompt/steer intent(s) to DLQ"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(
                target: "nexus::command_worker",
                %error,
                "boot undeliverable prompt/steer DLQ sweep failed"
            );
        }
    }
    match nexus_store::repos::InitialPromptDeliveries::new(&state.store)
        .fail_orphaned_for_stopped_runtimes(boot_now)
        .await
    {
        Ok(reconciled) if reconciled > 0 => {
            tracing::warn!(
                target: "nexus::command_worker",
                reconciled_count = reconciled,
                "boot sweep moved orphaned pending initial_prompt_deliveries to DLQ (runtime_stopped)"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(
                target: "nexus::command_worker",
                %error,
                "boot orphaned initial_prompt_deliveries reconciliation failed"
            );
        }
    }
    if let Err(error) = nexus_store::repos::Inbox::new(&state.store)
        .dead_letter_expired_deliveries(boot_now, retention.delivery_timeout_ttl_ms)
        .await
    {
        tracing::warn!(
            target: "nexus::command_worker",
            %error,
            "boot bus delivery timeout DLQ sweep failed"
        );
    }

    let mut control = LaneHandle::spawn(state.clone(), WorkerLane::Control);
    let mut message_send = LaneHandle::spawn(state.clone(), WorkerLane::MessageSend);
    let mut inbox = LaneHandle::spawn(state.clone(), WorkerLane::InboxConsume);
    let mut harness_prompt = LaneHandle::spawn(state.clone(), WorkerLane::HarnessPrompt);
    let mut harness_steer = LaneHandle::spawn(state.clone(), WorkerLane::HarnessSteer);
    let mut harness_warm = LaneHandle::spawn(state.clone(), WorkerLane::HarnessWarm);
    let mut harness_compact = LaneHandle::spawn(state.clone(), WorkerLane::HarnessCompact);
    let mut harness_launch = LaneHandle::spawn(state.clone(), WorkerLane::HarnessLaunch);

    loop {
        tokio::select! {
            result = &mut control.handle => {
                log_lane_exit(WorkerLane::Control, result);
                if !state.command_worker_is_shutting_down() {
                    control.restart(state.clone());
                }
            }
            result = &mut message_send.handle => {
                log_lane_exit(WorkerLane::MessageSend, result);
                if !state.command_worker_is_shutting_down() {
                    message_send.restart(state.clone());
                }
            }
            result = &mut inbox.handle => {
                log_lane_exit(WorkerLane::InboxConsume, result);
                if !state.command_worker_is_shutting_down() {
                    inbox.restart(state.clone());
                }
            }
            result = &mut harness_prompt.handle => {
                log_lane_exit(WorkerLane::HarnessPrompt, result);
                if !state.command_worker_is_shutting_down() {
                    harness_prompt.restart(state.clone());
                }
            }
            result = &mut harness_steer.handle => {
                log_lane_exit(WorkerLane::HarnessSteer, result);
                if !state.command_worker_is_shutting_down() {
                    harness_steer.restart(state.clone());
                }
            }
            result = &mut harness_warm.handle => {
                log_lane_exit(WorkerLane::HarnessWarm, result);
                if !state.command_worker_is_shutting_down() {
                    harness_warm.restart(state.clone());
                }
            }
            result = &mut harness_compact.handle => {
                log_lane_exit(WorkerLane::HarnessCompact, result);
                if !state.command_worker_is_shutting_down() {
                    harness_compact.restart(state.clone());
                }
            }
            result = &mut harness_launch.handle => {
                log_lane_exit(WorkerLane::HarnessLaunch, result);
                if !state.command_worker_is_shutting_down() {
                    harness_launch.restart(state.clone());
                }
            }
        }
        if state.command_worker_is_shutting_down() {
            for lane in [
                &mut control,
                &mut message_send,
                &mut inbox,
                &mut harness_prompt,
                &mut harness_steer,
                &mut harness_warm,
                &mut harness_compact,
                &mut harness_launch,
            ] {
                lane.wait_for_shutdown().await;
            }
            return;
        }
    }
}

struct LaneHandle {
    lane: WorkerLane,
    handle: JoinHandle<WorkerLane>,
}

impl LaneHandle {
    fn spawn(state: AppState, lane: WorkerLane) -> Self {
        Self {
            lane,
            handle: spawn_lane_task(state, lane),
        }
    }

    fn restart(&mut self, state: AppState) {
        self.handle = spawn_lane_task(state, self.lane);
    }

    async fn wait_for_shutdown(&mut self) {
        if !self.handle.is_finished() {
            let _ = (&mut self.handle).await;
        }
    }
}

impl Drop for LaneHandle {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

fn spawn_lane_task(state: AppState, lane: WorkerLane) -> JoinHandle<WorkerLane> {
    tokio::spawn(async move {
        let result = AssertUnwindSafe(Box::pin(run_worker_loop(state, lane)))
            .catch_unwind()
            .await;
        match result {
            Ok(()) => tracing::warn!(?lane, "command worker lane exited unexpectedly"),
            Err(_) => tracing::error!(?lane, "command worker lane panicked; restarting"),
        }
        lane
    })
}

fn log_lane_exit(lane: WorkerLane, result: Result<WorkerLane, tokio::task::JoinError>) {
    match result {
        Ok(_) => tracing::warn!(?lane, "command worker lane stopped; restarting"),
        Err(err) if err.is_cancelled() => tracing::debug!(?lane, "command worker lane cancelled"),
        Err(err) => {
            tracing::error!(?lane, error = %err, "command worker lane join failed; restarting")
        }
    }
}

async fn run_worker_loop(state: AppState, lane: WorkerLane) {
    let mut retention_state = RetentionPolicyState::default();
    if matches!(lane, WorkerLane::HarnessPrompt) {
        run_harness_prompt_worker_loop(state).await;
        return;
    }

    loop {
        if matches!(lane, WorkerLane::Control) {
            if let Err(err) = maybe_reap_operational_tables(&state, &mut retention_state).await {
                tracing::warn!(error = %err, "operational retention reap failed");
            }
        }
        let idle_epoch = state.store.command_intents_epoch();
        match process_next_for_lane(&state, lane).await {
            Ok(true) => {}
            Ok(false) if state.command_worker_is_shutting_down() => {
                match lane_has_unsettled_commands(&state, lane).await {
                    Ok(false) => return,
                    Ok(true) => wait_for_command_intent_or_poll(&state, idle_epoch).await,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            ?lane,
                            "failed to verify command lane drain during shutdown"
                        );
                        wait_for_command_intent_or_poll(&state, idle_epoch).await;
                    }
                }
            }
            Ok(false) => {
                if matches!(lane, WorkerLane::HarnessCompact) {
                    let poll_timeout = state
                        .next_compact_retry_hold_remaining()
                        .map_or(POLL_INTERVAL, |remaining| POLL_INTERVAL.min(remaining));
                    wait_for_command_intent_or_poll_with(&state, idle_epoch, poll_timeout).await;
                } else {
                    wait_for_command_intent_or_poll(&state, idle_epoch).await;
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, ?lane, "command worker tick failed");
                wait_for_command_intent_or_poll(&state, idle_epoch).await;
            }
        }
    }
}

async fn run_harness_prompt_worker_loop(state: AppState) {
    let mut actors = PromptActorSet::default();
    loop {
        actors.reap_finished();
        let idle_epoch = state.store.command_intents_epoch();
        let ready_epoch = state.store.events().runtime_activated().epoch();
        let actor_sessions = actors.active_sessions();
        match claim_next_harness_prompt_serialized(&state, &actor_sessions).await {
            Ok(Some((row, stop_fence))) => match stop_fence.as_ref().map(|(sid, _)| sid.clone()) {
                Some(session_id) => {
                    if let Err((row, stop_fence)) =
                        actors.spawn(state.clone(), session_id, row, stop_fence)
                    {
                        if let Err(err) = complete_claimed_row_with_fence_boxed(
                            &state,
                            row,
                            WorkerLane::HarnessPrompt,
                            stop_fence,
                        )
                        .await
                        {
                            tracing::warn!(
                                error = %err,
                                "harness prompt worker execution task failed"
                            );
                        }
                    }
                }
                None => {
                    if let Err(err) =
                        complete_claimed_row_boxed(&state, row, WorkerLane::HarnessPrompt).await
                    {
                        tracing::warn!(
                            error = %err,
                            "harness prompt worker execution task failed"
                        );
                    }
                }
            },
            Ok(None) if state.command_worker_is_shutting_down() => {
                actors.wait_for_shutdown().await;
                wait_for_active_turns(&state).await;
                return;
            }
            Ok(None) => {
                let poll_timeout = state
                    .next_prompt_retry_hold_remaining()
                    .map_or(POLL_INTERVAL, |remaining| POLL_INTERVAL.min(remaining));
                wait_for_harness_prompt_wake(&state, idle_epoch, ready_epoch, poll_timeout).await;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    lane = ?WorkerLane::HarnessPrompt,
                    "command worker tick failed"
                );
                wait_for_command_intent_or_poll(&state, idle_epoch).await;
            }
        }
    }
}

#[derive(Default)]
struct PromptActorSet {
    handles: HashMap<String, JoinHandle<()>>,
}

impl PromptActorSet {
    fn active_sessions(&self) -> Vec<String> {
        self.handles.keys().cloned().collect()
    }

    fn reap_finished(&mut self) {
        self.handles.retain(|session_id, handle| {
            let keep = !handle.is_finished();
            if !keep {
                tracing::debug!(
                    session_id = %session_id,
                    "harness prompt session actor finished"
                );
            }
            keep
        });
    }

    async fn wait_for_shutdown(&mut self) {
        let handles = self
            .handles
            .drain()
            .map(|(_, handle)| handle)
            .collect::<Vec<_>>();
        for handle in handles {
            let _ = handle.await;
        }
    }

    fn spawn(
        &mut self,
        state: AppState,
        session_id: String,
        row: CommandIntentRow,
        stop_fence: Option<(String, u64)>,
    ) -> Result<(), (CommandIntentRow, Option<(String, u64)>)> {
        if self.handles.contains_key(&session_id) {
            tracing::warn!(
                session_id = %session_id,
                command_id = %row.command_id,
                "harness prompt session actor already active for claimed row"
            );
            return Err((row, stop_fence));
        }
        let actor_session_id = session_id.clone();
        let handle = tokio::spawn(async move {
            Box::pin(run_harness_prompt_session_actor_with_fence(
                state,
                actor_session_id,
                row,
                stop_fence,
            ))
            .await;
        });
        self.handles.insert(session_id, handle);
        Ok(())
    }
}

impl Drop for PromptActorSet {
    fn drop(&mut self) {
        for handle in self.handles.values() {
            handle.abort();
        }
    }
}

async fn run_harness_prompt_session_actor(
    state: AppState,
    session_id: String,
    first_row: CommandIntentRow,
) {
    run_harness_prompt_session_actor_with_fence(state, session_id, first_row, None).await;
}

async fn run_harness_prompt_session_actor_with_fence(
    state: AppState,
    session_id: String,
    first_row: CommandIntentRow,
    first_stop_fence: Option<(String, u64)>,
) {
    let mut next = Some((first_row, first_stop_fence));
    loop {
        let (row, stop_fence) = match next.take() {
            Some(pair) => pair,
            None => {
                if !state
                    .agent
                    .admits_operator_prompt_while_busy(&SessionId(session_id.clone()))
                    && state
                        .agent
                        .active_turn_sessions()
                        .iter()
                        .any(|active| active.0 == session_id)
                {
                    return;
                }
                match claim_next_harness_prompt_for_session(&state, &session_id).await {
                    Ok(Some(pair)) => pair,
                    Ok(None) => return,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            session_id = %session_id,
                            "harness prompt session actor claim failed"
                        );
                        return;
                    }
                }
            }
        };

        match complete_claimed_row_with_fence(&state, row, WorkerLane::HarnessPrompt, stop_fence)
            .await
        {
            Ok(ClaimedRowDisposition::Continue) => {}
            Ok(ClaimedRowDisposition::ExitActor) => return,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    session_id = %session_id,
                    "harness prompt session actor execution failed"
                );
            }
        }
    }
}

async fn resolve_harness_prompt_target_session(
    state: &AppState,
    row: &CommandIntentRow,
) -> Result<Option<String>, NexusError> {
    let Ok(prompt) = serde_json::from_str::<PromptRequest>(&row.request_json) else {
        return Ok(None);
    };
    let sessions = Sessions::new(&state.store);
    if let Some(agent_id) = prompt.agent_id.as_ref() {
        if let Some(session) = sessions
            .active_runtime_session_for_agent(&agent_id.0)
            .await?
        {
            return Ok(Some(session.session_id.0));
        }
        return Ok(sessions
            .find_by_agent_id(&agent_id.0)
            .await?
            .map(|session| session.session_id.0));
    }
    let agents = Agents::new(&state.store);
    let parsed = AgentRef::parse(&prompt.name);
    let resolved = match agents.resolve_ref("", &parsed, true).await {
        Err(NexusError::NotFound(_)) if matches!(parsed, AgentRef::Id(_)) => {
            agents
                .resolve_ref("", &AgentRef::Name(prompt.name.clone()), true)
                .await
        }
        result => result,
    };
    let session = match resolved {
        Ok(agent) => match sessions
            .active_runtime_session_for_agent(&agent.agent_id)
            .await?
        {
            Some(session) => Some(session),
            None => sessions.find_by_agent_id(&agent.agent_id).await?,
        },
        Err(NexusError::NotFound(_)) => {
            sessions
                .find_unique_by_name_any_project(&prompt.name)
                .await?
        }
        Err(error) => return Err(error),
    };
    Ok(session.map(|session| session.session_id.0))
}

async fn wait_for_command_intent_or_poll(state: &AppState, idle_epoch: u64) {
    wait_for_command_intent_or_poll_with(state, idle_epoch, POLL_INTERVAL).await;
}

async fn wait_for_command_intent_or_poll_with(
    state: &AppState,
    idle_epoch: u64,
    timeout: Duration,
) {
    if timeout.is_zero() {
        return;
    }
    tokio::select! {
        _ = state.store.wait_for_command_intent_after(idle_epoch) => {}
        _ = tokio::time::sleep(timeout) => {}
    }
}

async fn wait_for_harness_prompt_wake(
    state: &AppState,
    idle_epoch: u64,
    ready_epoch: u64,
    timeout: Duration,
) {
    if timeout.is_zero() {
        return;
    }
    tokio::select! {
        _ = state.store.wait_for_command_intent_after(idle_epoch) => {}
        _ = state.store.events().runtime_activated().wait_after(ready_epoch) => {}
        _ = tokio::time::sleep(timeout) => {}
    }
}

async fn process_next_for_lane(state: &AppState, lane: WorkerLane) -> Result<bool, NexusError> {
    let Some((row, stop_fence)) = claim_next_for_lane_with_fence(state, lane).await? else {
        return Ok(false);
    };
    complete_claimed_row_with_fence_boxed(state, row, lane, stop_fence).await?;
    Ok(true)
}

#[allow(dead_code)]
async fn claim_next_for_lane(
    state: &AppState,
    lane: WorkerLane,
) -> Result<Option<CommandIntentRow>, NexusError> {
    Ok(claim_next_for_lane_with_fence(state, lane)
        .await?
        .map(|(row, _)| row))
}

async fn claim_next_for_lane_with_fence(
    state: &AppState,
    lane: WorkerLane,
) -> Result<Option<(CommandIntentRow, Option<(String, u64)>)>, NexusError> {
    // Every claim is an UPDATE ... RETURNING statement. The worker lanes execute harness work
    // independently, but claims still serialize through the daemon's one embedded writer. Hold
    // the store's durable-write gate only while selecting/claiming a row; it is released
    // before any command execution, so long-running prompts, launches, and inbox waits remain
    // isolated by lane.
    if matches!(
        lane,
        WorkerLane::Any | WorkerLane::HarnessPrompt | WorkerLane::HarnessSteer
    ) {
        reconcile_prompt_steer_dlq(state).await;
    }

    let _claim_guard = state.store.write_lock().lock_owned().await;
    let repo = CommandIntents::new(&state.store);
    if matches!(lane, WorkerLane::Any | WorkerLane::Control) {
        repo.expire_started_prompt_claims(now()).await?;
    }
    let row = match lane {
        WorkerLane::Any => repo.claim_next(now(), LEASE_MS).await?,
        WorkerLane::Control => {
            repo.claim_next_excluding_kind_set(
                now(),
                LEASE_MS,
                &[
                    command_kinds::message_post::SEND,
                    command_kinds::notification::SEND,
                    command_kinds::inbox::CONSUME,
                    command_kinds::inbox::SUBSCRIPTION_NEXT,
                    command_kinds::harness::PROMPT,
                    command_kinds::harness::STEER,
                    command_kinds::harness::WARM,
                    command_kinds::harness::COMPACT,
                    command_kinds::harness::LAUNCH,
                    command_kinds::admin::SPAWN,
                    command_kinds::harness::REVIVE,
                    command_kinds::harness::RECOVER,
                    command_kinds::harness::SWITCH_MODE,
                    command_kinds::harness::RESTART,
                ],
            )
            .await?
        }
        WorkerLane::MessageSend => {
            repo.claim_next_matching_kind_set(
                now(),
                LEASE_MS,
                &[
                    command_kinds::message_post::SEND,
                    command_kinds::notification::SEND,
                ],
            )
            .await?
        }
        WorkerLane::InboxConsume => {
            repo.expire_stale_inbox_consumes(now(), state.heartbeat_ttl_ms())
                .await?;
            repo.claim_next_matching_kind_set(
                now(),
                LEASE_MS,
                &[
                    command_kinds::inbox::CONSUME,
                    command_kinds::inbox::SUBSCRIPTION_NEXT,
                ],
            )
            .await?
        }
        WorkerLane::HarnessPrompt => claim_next_harness_prompt(state, &[]).await?,
        WorkerLane::HarnessSteer => {
            // The claim gate is shared with begin_shutdown. Pending input belongs to the
            // next worker lifetime; repeatedly arming and deferring it would prevent drain.
            if state.command_worker_is_shutting_down() {
                return Ok(None);
            }
            repo.claim_next_ready_harness_command(
                now(),
                HARNESS_REDIRECT_LEASE_MS,
                command_kinds::harness::STEER,
            )
            .await?
        }
        WorkerLane::HarnessWarm => {
            repo.claim_next_ready_harness_command(now(), LEASE_MS, command_kinds::harness::WARM)
                .await?
        }
        WorkerLane::HarnessCompact => {
            if state.command_worker_is_shutting_down() {
                return Ok(None);
            }
            let held = state.compact_retry_held_sessions();
            repo.claim_next_ready_harness_command_excluding(
                now(),
                HARNESS_PROMPT_LEASE_MS,
                command_kinds::harness::COMPACT,
                &held,
            )
            .await?
        }
        WorkerLane::HarnessLaunch => {
            repo.claim_next_matching_kind_set(
                now(),
                LEASE_MS,
                &[
                    command_kinds::harness::LAUNCH,
                    command_kinds::admin::SPAWN,
                    command_kinds::harness::REVIVE,
                    command_kinds::harness::RECOVER,
                    command_kinds::harness::SWITCH_MODE,
                    command_kinds::harness::RESTART,
                ],
            )
            .await?
        }
    };
    let Some(row) = row else {
        return Ok(None);
    };
    let stop_fence = if row.kind == command_kinds::harness::PROMPT {
        resolve_claimed_prompt_stop_fence(state, &row).await
    } else {
        None
    };
    Ok(Some((row, stop_fence)))
}

async fn resolve_claimed_prompt_stop_fence(
    state: &AppState,
    row: &CommandIntentRow,
) -> Option<(String, u64)> {
    match resolve_harness_prompt_target_session(state, row).await {
        Ok(Some(session_id)) => {
            let epoch = state.stop_fence().epoch(&session_id);
            Some((session_id, epoch))
        }
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(
                command_id = %row.command_id,
                %error,
                "could not resolve target session for claimed harness.prompt; proceeding without stop fence so claim settles"
            );
            None
        }
    }
}

async fn claim_next_harness_prompt(
    state: &AppState,
    actor_sessions: &[String],
) -> Result<Option<CommandIntentRow>, NexusError> {
    if state.command_worker_is_shutting_down() {
        return Ok(None);
    }
    let mut busy_sessions = state
        .agent
        .active_turn_sessions()
        .into_iter()
        .filter(|session| !state.agent.admits_operator_prompt_while_busy(session))
        .map(|session| session.0)
        .chain(actor_sessions.iter().cloned())
        // A retried Lens prompt waits out its backoff, and nothing for its session overtakes it.
        .chain(state.prompt_retry_held_sessions())
        .chain(state.stop_fence().in_flight_sessions())
        .collect::<Vec<_>>();
    busy_sessions.sort();
    busy_sessions.dedup();
    CommandIntents::new(&state.store)
        .claim_next_ready_harness_prompt_with_native_queue_predicate(
            now(),
            HARNESS_PROMPT_LEASE_MS,
            &busy_sessions,
            |session| state.agent.accepts_prompt_while_busy(session),
        )
        .await
}

async fn reconcile_prompt_steer_dlq(state: &AppState) {
    let ttl_ms =
        crate::daemon::retention_policy::OperationalRetentionPolicy::from_state(state)
            .prompt_steer_dlq_ttl_ms;
    if let Err(error) = CommandIntents::new(&state.store)
        .dead_letter_undeliverable_prompt_steers_if(now(), ttl_ms, |sid| {
            state.stop_fence().is_restarting(sid)
        })
        .await
    {
        tracing::warn!(
            target: "nexus::command_worker",
            %error,
            "event-driven prompt/steer DLQ check failed"
        );
    }
}

async fn claim_next_harness_prompt_serialized(
    state: &AppState,
    actor_sessions: &[String],
) -> Result<Option<(CommandIntentRow, Option<(String, u64)>)>, NexusError> {
    reconcile_prompt_steer_dlq(state).await;
    let _claim_guard = state.store.write_lock().lock_owned().await;
    let Some(row) = claim_next_harness_prompt(state, actor_sessions).await? else {
        return Ok(None);
    };
    let stop_fence = resolve_claimed_prompt_stop_fence(state, &row).await;
    Ok(Some((row, stop_fence)))
}

async fn claim_next_harness_prompt_for_session(
    state: &AppState,
    session_id: &str,
) -> Result<Option<(CommandIntentRow, Option<(String, u64)>)>, NexusError> {
    reconcile_prompt_steer_dlq(state).await;
    let _claim_guard = state.store.write_lock().lock_owned().await;
    if state.command_worker_is_shutting_down() {
        return Ok(None);
    }
    let Some(stop_epoch) = state.stop_fence().epoch_if_idle(session_id) else {
        return Ok(None);
    };
    if !state
        .agent
        .admits_operator_prompt_while_busy(&SessionId(session_id.to_owned()))
        && state
            .agent
            .active_turn_sessions()
            .iter()
            .any(|active| active.0 == session_id)
    {
        return Ok(None);
    }
    if state
        .prompt_retry_held_sessions()
        .iter()
        .any(|held| held == session_id)
    {
        // Its retried Lens prompt is backing off: the global claim picks the session up again.
        return Ok(None);
    }
    let row = CommandIntents::new(&state.store)
        .claim_next_ready_harness_prompt_for_session_with_native_queue(
            now(),
            HARNESS_PROMPT_LEASE_MS,
            session_id,
            state
                .agent
                .accepts_prompt_while_busy(&SessionId(session_id.to_owned())),
        )
        .await?;
    Ok(row.map(|row| (row, Some((session_id.to_owned(), stop_epoch)))))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimedRowDisposition {
    Continue,
    ExitActor,
}

#[allow(dead_code)]
async fn complete_claimed_row(
    state: &AppState,
    row: CommandIntentRow,
    lane: WorkerLane,
) -> Result<ClaimedRowDisposition, NexusError> {
    complete_claimed_row_with_fence(state, row, lane, None).await
}

async fn mark_claimed_prompt_interrupted(
    repo: &CommandIntents<'_>,
    row: &CommandIntentRow,
    session_id: &str,
) -> Result<bool, NexusError> {
    let error_json = nexus_store::repos::command_intents::interrupted_prompt_error_json();
    let result_json = nexus_store::repos::command_intents::interrupted_prompt_result_json(
        session_id,
        &row.request_json,
        false,
    );
    repo.mark_prompt_interrupted(
        &row.command_id,
        row.attempts,
        &result_json,
        &error_json,
        now(),
    )
    .await
}

async fn complete_claimed_row_with_fence(
    state: &AppState,
    row: CommandIntentRow,
    _lane: WorkerLane,
    stop_fence: Option<(String, u64)>,
) -> Result<ClaimedRowDisposition, NexusError> {
    let repo = CommandIntents::new(&state.store);
    let command_id = row.command_id.clone();
    let row_created_at = row.created_at;
    let claimed_at = row.claimed_at;
    if matches!(
        row.kind.as_str(),
        command_kinds::harness::PROMPT | command_kinds::harness::STEER
    ) {
        if row.kind == command_kinds::harness::PROMPT {
            if let Some((ref session_id, claimed_epoch)) = stop_fence {
                if state
                    .stop_fence()
                    .was_interrupted_since(session_id, claimed_epoch)
                {
                    if state
                        .stop_fence()
                        .should_defer_for_restart(session_id, claimed_epoch)
                    {
                        if let Some(claimed_at) = row.claimed_at {
                            repo.release_claim_for_shutdown_retry(&row.command_id, claimed_at)
                                .await?;
                        }
                    } else {
                        mark_claimed_prompt_interrupted(&repo, &row, session_id).await?;
                    }
                    return Ok(ClaimedRowDisposition::ExitActor);
                }
            }
        }
        let started_at = now();
        if !repo.mark_prompt_started_for_claim(&row, started_at).await? {
            return Ok(ClaimedRowDisposition::Continue);
        }
        let params: Value = serde_json::from_str(&row.request_json).unwrap_or(Value::Null);
        if params.get("delivery").and_then(Value::as_str) == Some("auto") {
            // Ingress does not advertise/accept auto yet. Settle a pre-existing/direct-store
            // row explicitly rather than downgrading it or wedging behind legacy settlement.
            // No native call occurs. A previously armed row is instead handled by uncertainty
            // recovery and can never reach this claim path again.
            let error = ContractError {
                code: codes::INVALID_PARAMS,
                message: "delivery is not supported by this prompt endpoint".into(),
            };
            repo.settle_prompt_claim(
                &row,
                PromptCommandOutcome::Rejected(&json_string(&error)?),
                now(),
            )
            .await?;
            return Ok(ClaimedRowDisposition::Continue);
        }
        let mut disposition = ClaimedRowDisposition::Continue;
        let (outcome, tracked_delivery) =
            execute_prompt_attempt_boxed(state, row.clone(), started_at, stop_fence.clone()).await;
        let settled_delivery_track = matches!(
            outcome,
            PromptAttemptOutcome::Completed(_) | PromptAttemptOutcome::AcceptedByTransport(_)
        );
        let receipt_identity = match &outcome {
            PromptAttemptOutcome::Completed(result)
            | PromptAttemptOutcome::AcceptedByTransport(result)
                if result.get("receipt").is_some() =>
            {
                result["sessionId"]
                    .as_str()
                    .zip(result["clientMessageId"].as_str())
                    .map(|(sid, id)| (sid.to_owned(), id.to_owned()))
            }
            _ => None,
        };
        if receipt_identity.is_none() {
            state.delivery_confirmation.retire_dispatch(
                &row.command_id,
                row.attempts,
                "terminal_or_deferred",
            );
        }
        let settled = match outcome {
            PromptAttemptOutcome::Completed(result) => {
                repo.settle_prompt_claim(
                    &row,
                    PromptCommandOutcome::Completed(&json_string(&result)?),
                    now(),
                )
                .await?
            }
            PromptAttemptOutcome::AcceptedByTransport(result) => {
                repo.settle_prompt_claim(
                    &row,
                    PromptCommandOutcome::AcceptedByTransport(&json_string(&result)?),
                    now(),
                )
                .await?
            }
            PromptAttemptOutcome::Interrupted => {
                return Ok(ClaimedRowDisposition::Continue);
            }
            PromptAttemptOutcome::BusyDeferred { setup_hold } => {
                disposition = ClaimedRowDisposition::ExitActor;
                // Apply bounded backoff BEFORE returning the row to `pending` so the prompt
                // worker never spins tightly on setup holds or transient focus/redraw misses.
                let backoff = if setup_hold {
                    setup_hold_backoff(&row)
                } else {
                    busy_deferred_backoff(&row)
                };
                let not_before = std::time::Instant::now() + backoff;
                let resolved_backoff_session =
                    match resolve_harness_prompt_target_session(state, &row).await {
                        Ok(session) => session,
                        Err(error) => {
                            tracing::warn!(
                                command_id = %row.command_id,
                                %error,
                                setup_hold,
                                "deferred prompt could not resolve its target session for backoff"
                            );
                            None
                        }
                    };
                // Serialize against `route_interrupt`'s `write_lock()` + `SessionStopFence`:
                // while this row was `claimed`, Stop skipped it in `command_intents` and bumped
                // `SessionStopFence`. If Stop fired since this claim's fence epoch, settle as
                // interrupted instead of returning the pre-Stop prompt to `pending`.
                let defer_guard = state.store.write_lock().lock_owned().await;
                if row.kind == command_kinds::harness::PROMPT {
                    if let Some((ref session_id, claimed_epoch)) = stop_fence {
                        if state
                            .stop_fence()
                            .was_interrupted_since(session_id, claimed_epoch)
                            && !state
                                .stop_fence()
                                .should_defer_for_restart(session_id, claimed_epoch)
                        {
                            // Release `write_lock()` before `mark_prompt_interrupted`, which
                            // acquires it via `execute_identity_parameterized_write`.
                            drop(defer_guard);
                            mark_claimed_prompt_interrupted(&repo, &row, session_id).await?;
                            return Ok(ClaimedRowDisposition::ExitActor);
                        }
                    }
                }
                if let Some(session) = resolved_backoff_session {
                    state.hold_prompt_retry(session, not_before);
                }
                if setup_hold {
                    state.kick_setup_monitor();
                }
                repo.defer_prompt_claim_known_not_accepted(&row, now())
                    .await?
            }
            PromptAttemptOutcome::BootWaitDeferred {
                session_id,
                deadline,
                ready_epoch,
            } => {
                disposition = ClaimedRowDisposition::ExitActor;
                // Serialize against `route_interrupt`'s `write_lock()` + `SessionStopFence`:
                // if Stop fired since claim, settle as interrupted instead of returning to pending.
                let defer_guard = state.store.write_lock().lock_owned().await;
                if row.kind == command_kinds::harness::PROMPT {
                    if let Some((ref fence_session_id, claimed_epoch)) = stop_fence {
                        if state
                            .stop_fence()
                            .was_interrupted_since(fence_session_id, claimed_epoch)
                            && !state
                                .stop_fence()
                                .should_defer_for_restart(fence_session_id, claimed_epoch)
                        {
                            drop(defer_guard);
                            mark_claimed_prompt_interrupted(&repo, &row, fence_session_id).await?;
                            return Ok(ClaimedRowDisposition::ExitActor);
                        }
                    }
                }
                let already_activated =
                    state.store.events().runtime_activated().epoch() != ready_epoch;
                if !already_activated {
                    state.hold_boot_wait_prompt(session_id.0.clone(), deadline, ready_epoch);
                }
                let deferred = repo.defer_prompt_claim_known_not_accepted(&row, now()).await?;
                drop(defer_guard);
                if already_activated {
                    state.store.notify_command_intent_inserted();
                }
                deferred
            }
            PromptAttemptOutcome::Rejected(error) => {
                repo.settle_prompt_claim(
                    &row,
                    PromptCommandOutcome::Rejected(&json_string(&error)?),
                    now(),
                )
                .await?
            }
            PromptAttemptOutcome::DeferredForShutdown => {
                disposition = ClaimedRowDisposition::ExitActor;
                repo.defer_prompt_claim_known_not_accepted(&row, now())
                    .await?
            }
            PromptAttemptOutcome::Uncertain => {
                repo.settle_prompt_claim(&row, PromptCommandOutcome::Uncertain, now())
                    .await?
            }
        };
        if settled && settled_delivery_track {
            // Close the race where the harness confirmed delivery after routing returned
            // `native_queued`/`transport_written` but before `settle_prompt_claim` committed.
            if let Some((sid, id)) = receipt_identity {
                if state.delivery_confirmation.was_confirmed(&sid, &id) {
                    let delivered =
                        serde_json::json!({"delivered":true,"sessionId":sid,"clientMessageId":id});
                    let updated = repo
                        .confirm_prompt_delivered(
                            &row.command_id,
                            row.attempts,
                            &delivered.to_string(),
                        )
                        .await?;
                    tracing::info!(target:"nexus::delivery", event="delivery.dispatch.early_receipt",
                        trace_id=%row.command_id, session_id=%sid, client_message_id=%id, updated,
                        "rechecked receipt after claim settlement");
                }
            }
            if let Some(tracked) = tracked_delivery.filter(|tracked| tracked.was_delivered()) {
                tracked.confirm_delivered().await;
            }
        }
        if !settled {
            tracing::warn!(command_id = %row.command_id, attempts = row.attempts, "skipped prompt settlement; exact unexpired claim no longer current");
        }
        return Ok(disposition);
    }
    if row.kind == command_kinds::plugin::REGISTER {
        let result = super::proxy_control::registration::COMMAND_CLAIM
            .scope(row.clone(), execute_rpc_boxed(state, row.clone(), None))
            .await;
        if let Err(error) = result {
            // Failures before the registration handler arms are known no-effect outcomes. Once
            // armed, this original row no longer matches; handler/recovery owns its settlement.
            let tx = state
                .store
                .begin_identity_write_txn("registration_dispatch_refusal")
                .await?;
            let result = repo
                .settle_registration_in_txn(&tx, &row, None, Some(&json_string(&error)?), now())
                .await;
            match result {
                Ok(_) => {
                    tx.commit().await?;
                }
                Err(error) => {
                    tx.rollback(&error).await?;
                    return Err(error);
                }
            }
            state.store.events().command_intent_completed().signal();
        }
        return Ok(ClaimedRowDisposition::Continue);
    }
    if let Some(claimed_at) = claimed_at {
        if !repo
            .mark_started_for_claim(&command_id, claimed_at, now())
            .await?
        {
            tracing::warn!(
                command_id = %command_id,
                claimed_at,
                "skipped command execution because its claim was no longer current"
            );
            return Ok(ClaimedRowDisposition::Continue);
        }
    }
    let row_for_defer = row.clone();
    let publish = |error: Option<&RpcError>| {
        let Some(call_id) = command_id.strip_prefix("object:") else { return };
        let Some(boot) = &row_for_defer.caller_validated_boot_epoch else { return };
        if !is_local_operator(&row_for_defer) || row_for_defer.kind != command_kinds::thread::RENAME {
            return;
        }
        let Ok(params) = serde_json::from_str::<Value>(&row_for_defer.request_json) else { return };
        let mut data = serde_json::json!({"callId":call_id, "generation":boot,
            "target":params["expectedThreadId"], "result":null});
        let event = if let Some(err) = error {
            data["error"] = serde_json::json!({"code":err.code, "message":err.message});
            "command.refused"
        } else { "command.done" };
        state.core_events.publish_global(event, data, now());
    };
    let execution = execute_rpc_boxed(state, row, None).await;
    let _settlement = if command_id.starts_with("object:") && is_local_operator(&row_for_defer) {
        Some(state.store.lock_identity_write().await)
    } else { None };
    match execution {
        Ok(result) => {
            if let Some(claimed_at) = claimed_at {
                if !repo
                    .mark_done_for_claim(&command_id, claimed_at, &json_string(&result)?, now())
                    .await?
                {
                    tracing::warn!(
                        command_id = %command_id,
                        claimed_at,
                        "skipped stale command completion; claim was no longer current"
                    );
                    return Ok(ClaimedRowDisposition::Continue);
                }
            } else {
                repo.mark_done(&command_id, &json_string(&result)?, now())
                    .await?;
            }
            publish(None);
            if row_for_defer.kind == command_kinds::harness::COMPACT {
                state.store.notify_command_intent_inserted();
            }
        }
        Err(error)
            if row_for_defer.kind == command_kinds::harness::COMPACT
                && message_known_not_admitted(&error.message) =>
        {
            let setup_hold =
                nexus_pty::parse_headed_operator_action_deferred(&error.message).is_some();
            let backoff = if setup_hold {
                setup_hold_backoff(&row_for_defer)
            } else {
                busy_deferred_backoff(&row_for_defer)
            };
            let not_before = std::time::Instant::now() + backoff;
            match repo.resolve_target_session(&row_for_defer).await {
                Ok(Some(session)) => state.hold_compact_retry(session.session_id.0, not_before),
                Ok(None) => {}
                Err(resolve_err) => {
                    tracing::warn!(
                        command_id = %command_id,
                        error = %resolve_err,
                        setup_hold,
                        "deferred compact could not resolve target session for backoff"
                    );
                }
            }
            if setup_hold {
                state.kick_setup_monitor();
            }
            if !repo
                .defer_compact_claim_known_not_accepted(&row_for_defer, now())
                .await?
            {
                tracing::warn!(
                    command_id = %command_id,
                    attempts = row_for_defer.attempts,
                    "skipped compact deferral; exact unexpired claim no longer current"
                );
            }
        }
        Err(error) => {
            if let Some(claimed_at) = claimed_at {
                if !repo
                    .mark_error_for_claim(&command_id, claimed_at, &json_string(&error)?, now())
                    .await?
                {
                    tracing::warn!(
                        command_id = %command_id,
                        claimed_at,
                        "skipped stale command error; claim was no longer current"
                    );
                    return Ok(ClaimedRowDisposition::Continue);
                }
            } else {
                repo.mark_error(&command_id, &json_string(&error)?, now())
                    .await?;
            }
            publish(Some(&error));
            if row_for_defer.kind == command_kinds::harness::COMPACT {
                state.store.notify_command_intent_inserted();
            }
        }
    }
    Ok(ClaimedRowDisposition::Continue)
}

#[derive(Debug, Clone, Copy)]
enum WorkerLane {
    Any,
    Control,
    MessageSend,
    InboxConsume,
    HarnessPrompt,
    HarnessSteer,
    HarnessWarm,
    HarnessCompact,
    HarnessLaunch,
}

impl WorkerLane {
    fn owns_kind(self, kind: &str) -> bool {
        match self {
            Self::Any => true,
            Self::MessageSend => matches!(
                kind,
                command_kinds::message_post::SEND | command_kinds::notification::SEND
            ),
            Self::InboxConsume => matches!(
                kind,
                command_kinds::inbox::CONSUME | command_kinds::inbox::SUBSCRIPTION_NEXT
            ),
            Self::HarnessPrompt => kind == command_kinds::harness::PROMPT,
            Self::HarnessSteer => kind == command_kinds::harness::STEER,
            Self::HarnessWarm => kind == command_kinds::harness::WARM,
            Self::HarnessCompact => kind == command_kinds::harness::COMPACT,
            Self::HarnessLaunch => matches!(
                kind,
                command_kinds::harness::LAUNCH
                    | command_kinds::admin::SPAWN
                    | command_kinds::harness::RECOVER
                    | command_kinds::harness::REVIVE
                    | command_kinds::harness::SWITCH_MODE
                    | command_kinds::harness::RESTART
            ),
            Self::Control => {
                !Self::MessageSend.owns_kind(kind)
                    && !Self::InboxConsume.owns_kind(kind)
                    && !Self::HarnessPrompt.owns_kind(kind)
                    && !Self::HarnessSteer.owns_kind(kind)
                    && !Self::HarnessWarm.owns_kind(kind)
                    && !Self::HarnessCompact.owns_kind(kind)
                    && !Self::HarnessLaunch.owns_kind(kind)
            }
        }
    }
}

async fn lane_has_unsettled_commands(
    state: &AppState,
    lane: WorkerLane,
) -> Result<bool, NexusError> {
    Ok(CommandIntents::new(&state.store)
        .lane_depths()
        .await?
        .into_iter()
        .any(|depth| {
            let pending = if matches!(lane, WorkerLane::HarnessSteer | WorkerLane::HarnessCompact)
                && state.command_worker_is_shutting_down()
            {
                0
            } else {
                depth.pending
            };
            lane.owns_kind(&depth.kind) && pending + depth.claimed > 0
        }))
}

async fn execute(
    state: &AppState,
    row: CommandIntentRow,
    attempt: Option<&PromptAttempt>,
) -> Result<Value, ContractError> {
    execute_rpc_boxed(state, row, attempt)
        .await
        .map_err(|error| ContractError {
            code: error.code,
            message: error.message,
        })
}

async fn execute_rpc(
    state: &AppState,
    row: CommandIntentRow,
    attempt: Option<&PromptAttempt>,
) -> Result<Value, RpcError> {
    // Public notification trust terminates at the durable command worker. The ordinary `notify`
    // dispatch method deliberately remains unverified; only this command kind accepts the signed
    // raw-body envelope, independently re-verifies it, then enters verified ingest.
    if row.caller_device_authority_json.is_some() && !command_requires_caller(row.kind.as_str()) {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!(
                "device_command_not_allowed: '{}' is not permitted for remote devices",
                row.kind
            ),
        }
        .into());
    }
    if row.kind == command_kinds::notification::NOTIFY {
        return execute_verified_notification(state, &row)
            .await
            .map_err(RpcError::from);
    }
    let Some(method) = command_method(row.kind.as_str()) else {
        return Err(ContractError {
            code: codes::METHOD_NOT_FOUND,
            message: format!("unknown command intent kind: {}", row.kind),
        }
        .into());
    };
    let mut params =
        serde_json::from_str::<Value>(&row.request_json).map_err(|e| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid {} request_json: {e}", row.kind),
        })?;
    let daemon_provenance = params
        .as_object_mut()
        .and_then(|obj| obj.remove(super::daemon_ipc::DAEMON_PROVENANCE_PARAM_KEY))
        .and_then(|val| serde_json::from_value::<nexus_contracts::VerifiedMessageProvenance>(val).ok())
        .unwrap_or_default();
    promote_message_post_idempotency_key(&row, &mut params);
    let action_code = nexus_contracts::NonMessageActionCode::from_command_kind(row.kind.as_str());
    let action_id = action_code.map(|_| {
        nexus_contracts::resolve_action_id(
            nexus_contracts::extract_action_id_from_params(&params).as_deref(),
            nexus_common::new_trace_id,
        )
    });
    if let (Some(code), Some(id)) = (action_code, action_id.as_deref()) {
        if let Some(obj) = params.as_object_mut() {
            obj.entry("actionId".to_string())
                .or_insert_with(|| Value::String(id.to_string()));
            obj.entry("traceId".to_string())
                .or_insert_with(|| Value::String(id.to_string()));
        }
        tracing::info!(
            target: "nexus::actions",
            event = "action.dispatch",
            action_id = %id,
            trace_id = %id,
            action_code = code.as_str(),
            command_id = %row.command_id,
            kind = %row.kind,
            "dispatching non-message action"
        );
    }
    if row.kind == command_kinds::inbox::CONSUME
        || row.kind == command_kinds::inbox::SUBSCRIPTION_NEXT
    {
        clamp_inbox_consume_timeout(&mut params);
    }
    let _lease = row.caller_agent_id.as_ref()
        .map(|id| super::routing::identity_lease(state, id)).transpose()?;
    let (mut caller, sender_kind) = if command_requires_caller(row.kind.as_str()) {
        let (caller, kind) = resolve_command_caller_with_kind(state, &row).await?;
        (Some(caller), kind)
    } else {
        (None, None)
    };
    if let Some(ref mut c) = caller {
        super::routing::enforce_live_caller_binding(state, c, method).await?;
    }
    let merged_provenance = nexus_contracts::VerifiedMessageProvenance {
        kind: daemon_provenance.kind.or(sender_kind),
        via: daemon_provenance.via,
        node: daemon_provenance.node,
        plugin: daemon_provenance.plugin,
    };
    if row.kind == command_kinds::notification::SEND {
        let caller = caller.as_ref().ok_or_else(|| ContractError {
            code: codes::UNAUTHORIZED,
            message: "notification.send requires a verified caller".into(),
        })?;
        let _ = super::routing::take_envelope_action_trace_ids(&mut params);
        let request = serde_json::from_value::<nexus_contracts::NotifySendRequest>(params)
            .map_err(|error| ContractError {
                code: codes::INVALID_PARAMS,
                message: format!("invalid notification.send request_json: {error}"),
            })?;
        // T-940 / T-1225: `notification.send` (`nexus msg notify --source ...`) must NEVER inherit
        // `sender_kind = Kind::Human` from `is_local_operator(row)`. With enforcement switches off
        // (`daemon_provenance.kind == None`), keep `kind = None` so `nexus-bus` preserves pre-.72
        // `Kind::Notification`; with enforcement on, preserve verified `Kind::System` (never Human).
        let notify_provenance = nexus_contracts::VerifiedMessageProvenance {
            kind: daemon_provenance.kind.filter(|kind| *kind != Kind::Human),
            via: merged_provenance.via,
            node: merged_provenance.node,
            plugin: None,
        };
        // Resolve the immutable recipient, authorize policy, and execute `before_send` before the
        // runtime registry is touched. The returned preparation freezes that exact delivery set;
        // commit cannot re-resolve a renamed alias or execute the hook a second time.
        let notify_source = request
            .source
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&caller.name)
            .to_string();
        let notify_kind_label = if notify_source.starts_with("lens.") {
            "plugin_notice"
        } else {
            "notify_source"
        };
        let proven_sender = notify_provenance.kind.is_some() || caller.agent_id.is_some();
        let explicit_agent_id = match &request.target {
            nexus_contracts::NotifyTarget::Agent { agent_id } => Some(agent_id.0.clone()),
            nexus_contracts::NotifyTarget::Name { .. }
            | nexus_contracts::NotifyTarget::Auto { .. }
            | nexus_contracts::NotifyTarget::Group { .. }
            | nexus_contracts::NotifyTarget::Thread { .. } => None,
        };
        let body_text = request.body.clone();
        // Resolve the recipient through the bus first so `Auto` routing, thread precedence, and
        // same-spelling ambiguity errors match actual delivery before checking mute or writing
        // receiver history.
        let prepared = match state
            .bus
            .prepare_notify_with_provenance(caller, request, notify_provenance)
            .await
        {
            Ok(p) => p,
            Err(err) => {
                if let Some(ref agent_id) = explicit_agent_id {
                    let now = super::jobs::now_ms();
                    let _ = nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(
                        &state.store,
                    )
                    .record_failure(nexus_store::repos::job_receiver_prefs::RecordJobFailure {
                        source: &notify_source,
                        agent_id,
                        kind: notify_kind_label,
                        from_outside: true,
                        title: None,
                        summary: None,
                        proven_sender,
                        text: &body_text,
                        reason: &err.message,
                        now_ms: now,
                    })
                    .await;
                    state
                        .core_events
                        .publish_jobs_updated(agent_id, &notify_source, "failed", now);
                }
                return Err(err.into());
            }
        };
        let notify_agent_id = state
            .bus
            .prepared_hold_agent(caller, &prepared)
            .await?
            .map(|id| id.0);
        if let Some(ref agent_id) = notify_agent_id {
            let muted = match nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(
                &state.store,
            )
            .is_muted(&notify_source, agent_id)
            .await
            {
                Ok(muted) => muted,
                Err(e) => {
                    let _ = state.bus.discard_prepared(caller, prepared).await;
                    return Err(ContractError {
                        code: codes::INTERNAL_ERROR,
                        message: format!("failed to read mute state: {e}"),
                    }
                    .into());
                }
            };
            if muted {
                let _ = state.bus.discard_prepared(caller, prepared).await;
                return Ok(serde_json::json!({
                    "delivered": false,
                    "status": "muted_for_agent",
                    "source": notify_source,
                    "agentId": agent_id,
                }));
            }
            state
                .hold_cold_dm_target(None, Some(&nexus_contracts::AgentId(agent_id.clone())))
                .await;
        }
        let response = match state.bus.commit_prepared(caller, prepared).await {
            Ok(ack) => ack,
            Err(err) => {
                if let Some(ref agent_id) = notify_agent_id {
                    let now = super::jobs::now_ms();
                    let _ = nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(
                        &state.store,
                    )
                    .record_failure(nexus_store::repos::job_receiver_prefs::RecordJobFailure {
                        source: &notify_source,
                        agent_id,
                        kind: notify_kind_label,
                        from_outside: true,
                        title: None,
                        summary: None,
                        proven_sender,
                        text: &body_text,
                        reason: &err.message,
                        now_ms: now,
                    })
                    .await;
                    state
                        .core_events
                        .publish_jobs_updated(agent_id, &notify_source, "failed", now);
                }
                return Err(err.into());
            }
        };
        if let Some(ref agent_id) = notify_agent_id {
            let now = super::jobs::now_ms();
            let _ =
                nexus_store::repos::job_receiver_prefs::JobReceiverPrefs::new(&state.store)
                    .record_delivery(nexus_store::repos::job_receiver_prefs::RecordJobDelivery {
                        source: &notify_source,
                        agent_id,
                        kind: notify_kind_label,
                        from_outside: true,
                        title: None,
                        summary: None,
                        proven_sender,
                        message_id: Some(&response.message_id.0),
                        text: &body_text,
                        now_ms: now,
                    })
                    .await;
            state
                .core_events
                .publish_jobs_updated(agent_id, &notify_source, "delivered", now);
        }
        state
            .wake_notification_recipients(&response.message_id)
            .await;
        return serde_json::to_value(response).map_err(|error| {
            ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("failed to serialize notification.send response: {error}"),
            }
            .into()
        });
    }
    if row.kind == command_kinds::source::PUSH {
        let caller = caller.as_ref().ok_or_else(|| ContractError {
            code: codes::UNAUTHORIZED,
            message: "source.push command requires a verified caller".into(),
        })?;
        let _ = super::routing::take_envelope_action_trace_ids(&mut params);
        let request =
            serde_json::from_value::<nexus_contracts::PushRequest>(params).map_err(|e| {
                ContractError {
                    code: codes::INVALID_PARAMS,
                    message: format!("invalid source.push request_json: {e}"),
                }
            })?;
        let key = row
            .idempotency_key
            .clone()
            .filter(|key| !key.trim().is_empty())
            .or_else(|| Some(format!("source-command:{}", row.command_id)));
        let response = state
            .push_as_source_with_idempotency(caller, request, key)
            .await?;
        return serde_json::to_value(response).map_err(|e| {
            ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("failed to serialize source.push response: {e}"),
            }
            .into()
        });
    }
    let request_id = if matches!(method, "harness.restart" | "restart") {
        (!row.command_id.is_empty())
            .then(|| nexus_contracts::RequestId::Str(row.command_id.clone()))
    } else {
        None
    };
    let response = route_request_for_prompt_attempt_boxed(
        state,
        caller,
        Request {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id: request_id,
            method: method.to_string(),
            params: Some(params),
        },
        attempt,
        merged_provenance,
    )
    .await;
    if let Some(error) = response.error {
        return Err(error);
    }
    Ok(response.result.unwrap_or(Value::Null))
}

async fn execute_verified_notification(
    state: &AppState,
    row: &CommandIntentRow,
) -> Result<Value, ContractError> {
    if state.hmac_secret.trim().is_empty() {
        return Err(ContractError {
            code: codes::INTERNAL_ERROR,
            message: "notification HMAC secret is not configured".into(),
        });
    }
    let mut raw_envelope =
        serde_json::from_str::<Value>(&row.request_json).map_err(|error| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid notification command envelope: {error}"),
        })?;
    let _ = super::routing::take_envelope_action_trace_ids(&mut raw_envelope);
    let envelope: NotifyCommandRequest =
        serde_json::from_value(raw_envelope).map_err(|error| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("invalid notification command envelope: {error}"),
        })?;
    let timestamp_ms = envelope
        .timestamp
        .parse::<i64>()
        .ok()
        .filter(|timestamp| *timestamp >= 1_000_000_000_000)
        .ok_or_else(|| ContractError {
            code: codes::UNAUTHORIZED,
            message: "notification timestamp must be Unix milliseconds".into(),
        })?;
    if timestamp_ms.abs_diff(row.created_at) > 300_000 {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "notification timestamp is outside the command freshness window".into(),
        });
    }
    if !nexus_notify::verify_timestamped_hmac(
        &state.hmac_secret,
        &envelope.timestamp,
        envelope.raw_body.as_bytes(),
        &envelope.signature,
    ) {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "invalid notification signature".into(),
        });
    }
    let request: NotifyRequest =
        serde_json::from_str(&envelope.raw_body).map_err(|error| ContractError {
            code: codes::INVALID_PARAMS,
            message: format!("signed notification body is invalid: {error}"),
        })?;
    let idempotency_root = row
        .idempotency_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| ContractError {
            code: codes::INVALID_PARAMS,
            message: "verified notification command requires an idempotency key".into(),
        })?;
    let route_request = request.clone();
    let response = state
        .notify
        .ingest_verified(request, idempotency_root.to_string())
        .await?;
    drive_verified_notification_routes(
        state,
        &route_request,
        idempotency_root,
        &response.routed_to,
    )
    .await?;
    serde_json::to_value(response).map_err(|error| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("serialize notification result: {error}"),
    })
}

/// Wake every verified notification route after its bus commit, or persist an exact terminal
/// delivery error when the target cannot be revived. The notification effect key identifies the
/// one canonical routed message produced by this command reclaim; no recipient-wide mutation is
/// used, so unrelated pending mail remains untouched.
async fn drive_verified_notification_routes(
    state: &AppState,
    request: &NotifyRequest,
    idempotency_root: &str,
    routed_to: &[String],
) -> Result<(), ContractError> {
    if state.is_startup_revive_degraded() {
        return Ok(());
    }
    let sessions = Sessions::new(&state.store);
    let mut targets = Vec::with_capacity(routed_to.len());
    for recipient in routed_to {
        let Some(target) = sessions
            .find_unique_by_name_any_project(recipient)
            .await
            .map_err(|error| error.to_contract_error())?
        else {
            continue;
        };
        targets.push((recipient, target));
    }
    for (recipient, target) in targets {
        if state
            .inbox_subscription_owns_delivery(&target.session_id)
            .await
        {
            continue;
        }
        if state.handle_supervision_owned_wake(&target).await {
            continue;
        }
        let revival = match target.agent_id.as_deref() {
            Some(agent_id) => state.ensure_alive_agent(agent_id).await,
            None => state.ensure_alive(recipient, &target.project).await,
        };
        let Err(revival_error) = revival else {
            continue;
        };
        if state
            .is_non_terminal_revive_hold_error(
                &revival_error,
                &target.session_id.0,
                target.agent_id.as_deref(),
            )
            .await
        {
            continue;
        }

        let (effect, effect_target) = match request.topic.as_deref() {
            Some(topic) => ("topic", topic),
            None => ("dm", recipient.as_str()),
        };
        let effect_key =
            nexus_notify::notification_effect_key(Some(idempotency_root), effect, effect_target)
                .ok_or_else(|| ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "verified notification effect key was empty after validation".into(),
                })?;
        let message_id = verified_notification_delivery_message(
            state,
            &effect_key,
            &target.session_id,
            target.agent_id.as_deref(),
        )
        .await?
        .ok_or_else(|| ContractError {
            code: codes::INTERNAL_ERROR,
            message: format!(
                "verified notification delivery for {recipient} was committed without a canonical row"
            ),
        })?;
        let is_dead = match target.agent_id.as_deref() {
            Some(agent_id) => {
                Agents::new(&state.store)
                    .lifecycle_for_id(agent_id)
                    .await
                    .ok()
                    .and_then(|(lifecycle, _)| lifecycle)
                    .as_deref()
                    == Some("dead")
            }
            None => false,
        };
        let code = if is_dead {
            nexus_store::repos::inbox::TARGET_DEAD_ERROR_CODE
        } else {
            nexus_store::repos::inbox::TARGET_UNREACHABLE_ERROR_CODE
        };
        let changed = Inbox::new(&state.store)
            .mark_delivery_error(
                &message_id,
                &target.session_id,
                code,
                &format!(
                    "verified notification target could not be revived: {}",
                    revival_error.message
                ),
                Some("{\"source\":\"verified_notification_route\"}"),
            )
            .await
            .map_err(|error| error.to_contract_error())?;
        if changed > 0 {
            state
                .project_delivery_settlement_for_message(&message_id, &target.session_id)
                .await;
        }
    }
    Ok(())
}

async fn verified_notification_delivery_message(
    state: &AppState,
    effect_key: &str,
    recipient_session: &SessionId,
    recipient_agent_id: Option<&str>,
) -> Result<Option<MessageId>, ContractError> {
    let mut rows = state
        .store
        .conn
        .query(
            "SELECT m.message_id FROM messages m \
             JOIN in_flight f ON f.message_id = m.message_id \
             WHERE m.sender_session_id = 's_notify' AND m.idempotency_key = ?1 \
               AND (f.recipient_session = ?2 OR (?3 IS NOT NULL AND f.recipient_agent_id = ?3)) \
             ORDER BY m.created_at DESC LIMIT 1",
            libsql::params![
                effect_key,
                recipient_session.0.clone(),
                recipient_agent_id.map(str::to_string)
            ],
        )
        .await
        .map_err(|error| NexusError::Store(error.to_string()).to_contract_error())?;
    rows.next()
        .await
        .map_err(|error| NexusError::Store(error.to_string()).to_contract_error())?
        .map(|row| {
            row.get::<String>(0)
                .map(MessageId)
                .map_err(|error| NexusError::Store(error.to_string()).to_contract_error())
        })
        .transpose()
}

/// Carry a durable Message Post command key through to the canonical bus transaction.
///
/// A daemon can die after the bus commits but before the command receipt is marked done. The
/// expired command is then reclaimed and executed again. Store-backed producers are allowed to put
/// the retry key on the command envelope, so fill a missing nested `SendRequest.idempotencyKey`
/// before dispatch; an explicit request key remains authoritative.
fn promote_message_post_idempotency_key(row: &CommandIntentRow, params: &mut Value) {
    if row.kind != command_kinds::message_post::SEND {
        return;
    }
    let Some(key) = row
        .idempotency_key
        .as_deref()
        .filter(|key| !key.trim().is_empty())
    else {
        return;
    };
    let Some(object) = params.as_object_mut() else {
        return;
    };
    if object
        .get("idempotencyKey")
        .is_none_or(serde_json::Value::is_null)
    {
        object.insert("idempotencyKey".to_string(), Value::String(key.to_string()));
    }
}

async fn execute_prompt_attempt(
    state: &AppState,
    row: CommandIntentRow,
    started_at: i64,
    stop_fence: Option<(String, u64)>,
) -> (
    PromptAttemptOutcome,
    Option<Arc<routing::PromptDeliveryEvents>>,
) {
    let command_id = row.command_id.clone();
    let row_created_at = row.created_at;
    let timing = Arc::new(crate::daemon::prompt_timing::PromptTiming::new(
        &row.command_id,
        row.created_at,
        row.claimed_at,
        started_at,
    ));
    let is_steer = row.kind == command_kinds::harness::STEER;
    {
        let ready_epoch = state.store.events().runtime_activated().epoch();
        let resolved_launch = match resolve_harness_prompt_target_session(state, &row).await {
            Ok(Some(target_sid)) => {
                let sid = SessionId(target_sid);
                state
                    .starting_launch_state(&sid)
                    .map(|launch_state| (sid, launch_state))
            }
            Ok(None) => {
                let parsed_req = serde_json::from_str::<Value>(&row.request_json).ok();
                let req_agent_id = parsed_req
                    .as_ref()
                    .and_then(|v| v.get("agentId").or_else(|| v.get("agent_id")))
                    .and_then(Value::as_str);
                let req_name = parsed_req
                    .as_ref()
                    .and_then(|v| v.get("name").or_else(|| v.get("sessionId")))
                    .and_then(Value::as_str);
                state.starting_launch_state_for_target(req_agent_id, req_name)
            }
            Err(_) => None,
        };
        if let Some((sid, launch_state)) = resolved_launch {
            match launch_state {
                crate::daemon::app::StartingLaunchState::Starting => {
                    let wait_window_ms = state.starting_launch_prompt_wait_window().as_millis() as i64;
                    let deadline_ms = row_created_at.saturating_add(wait_window_ms);
                    let current_ms = now();
                    if current_ms < deadline_ms {
                        let remaining = Duration::from_millis((deadline_ms - current_ms) as u64);
                        timing.finish_and_log("boot_wait_deferred");
                        return (
                            PromptAttemptOutcome::BootWaitDeferred {
                                session_id: sid,
                                deadline: std::time::Instant::now() + remaining,
                                ready_epoch,
                            },
                            None,
                        );
                    }
                    timing.finish_and_log("rejected");
                    return (
                        PromptAttemptOutcome::Rejected(ContractError {
                            code: codes::INTERNAL_ERROR,
                            message: "agent did not finish starting before the startup wait expired"
                                .into(),
                        }),
                        None,
                    );
                }
                crate::daemon::app::StartingLaunchState::Failed(reason) => {
                    timing.finish_and_log("rejected");
                    return (
                        PromptAttemptOutcome::Rejected(ContractError {
                            code: codes::INTERNAL_ERROR,
                            message: format!("agent failed to start: {reason}"),
                        }),
                        None,
                    );
                }
            }
        }
    }
    // Any/process_next claims use the generic lease. Never keep their preflight permission
    // open beyond that captured lease, even though the dedicated prompt lane has a longer lease.
    let lease_remaining =
        Duration::from_millis(row.lease_until.unwrap_or(0).saturating_sub(now()).max(0) as u64);
    let budget = if is_steer {
        HARNESS_STEER_EXECUTION_TIMEOUT
    } else {
        state
            .prompt_execution_timeout
            .unwrap_or(HARNESS_PROMPT_EXECUTION_TIMEOUT)
    };
    let allows_acceptance =
        row.kind == command_kinds::harness::PROMPT && !state.captured_native_input_enabled();
    let deadline = tokio::time::Instant::now() + budget.min(lease_remaining);
    let attempt = PromptAttempt::with_transport_acceptance(deadline, allows_acceptance);
    let _ = attempt
        .0
        .command_claim
        .set((command_id.clone(), row.attempts));
    let stop_fence_guard = if !is_steer {
        stop_fence.map(|(session_id, claimed_epoch)| {
            attempt.set_stop_fence(session_id.clone(), claimed_epoch);
            crate::daemon::input_priority::OperatorStopFence::new(
                state.stop_fence().clone(),
                session_id,
                claimed_epoch,
            )
        })
    } else {
        None
    };
    let owned_attempt = attempt.clone();
    let owned_state = state.clone();
    let owned_timing = timing.clone();
    // A Lens prompt tells the harness its report deadline (it reports a delivery it is still
    // running as natively queued before then) and how to put the command back to pending when
    // such a delivery later ends with nothing submitted.
    let operator_attempt = (!is_steer).then(|| crate::daemon::input_priority::OperatorAttempt {
        deadline: deadline.into_std(),
        requeue: late_prompt_requeue(state, &row),
    });
    // Detach on timeout: cancellation during a store statement can interrupt unrelated work.
    // The permit closes before terminal settlement awaits; detached preflight cannot invoke.
    let exec_task = tokio::spawn(async move {
        let run = crate::daemon::prompt_timing::ACTIVE_PROMPT_TIMING.scope(
            owned_timing,
            execute(&owned_state, row, Some(&owned_attempt)),
        );
        match (operator_attempt, stop_fence_guard) {
            (Some(operator), Some(stop_fence)) => {
                crate::daemon::input_priority::with_operator_attempt(
                    operator,
                    crate::daemon::input_priority::with_operator_stop_fence(stop_fence, run),
                )
                .await
            }
            (Some(operator), None) => {
                crate::daemon::input_priority::with_operator_attempt(operator, run).await
            }
            (None, _) => run.await,
        }
    });
    let outcome = match tokio::time::timeout_at(deadline, exec_task).await {
        Ok(Ok(result)) => {
            if attempt.0.shutdown_rejected.load(Ordering::Acquire) {
                timing.finish_and_log("shutdown_deferred");
                return (PromptAttemptOutcome::DeferredForShutdown, None);
            }
            if attempt
                .tracked_delivery()
                .is_some_and(|tracked| tracked.was_interrupted())
                || attempt.was_interrupted_settled()
            {
                return (
                    PromptAttemptOutcome::Interrupted,
                    attempt.tracked_delivery(),
                );
            }
            if let Some((session_id, ready_epoch)) = attempt.boot_wait() {
                if attempt.close_before_entry() {
                    let wait_window_ms = state.boot_prompt_wait_window().as_millis() as i64;
                    let deadline_ms = row_created_at.saturating_add(wait_window_ms);
                    let current_ms = now();
                    if current_ms < deadline_ms {
                        let remaining = Duration::from_millis((deadline_ms - current_ms) as u64);
                        timing.finish_and_log("boot_wait_deferred");
                        return (
                            PromptAttemptOutcome::BootWaitDeferred {
                                session_id: session_id.clone(),
                                deadline: std::time::Instant::now() + remaining,
                                ready_epoch: *ready_epoch,
                            },
                            None,
                        );
                    }
                    timing.finish_and_log("rejected");
                    return (
                        PromptAttemptOutcome::Rejected(ContractError {
                            code: codes::INVALID_PARAMS,
                            message: "expectedSessionId/expectedRuntimeId did not become active before the agent startup wait expired".into(),
                        }),
                        None,
                    );
                }
            }
            if attempt.0.busy_deferred.load(Ordering::Acquire) && attempt.close_before_entry() {
                timing.finish_and_log("busy_deferred");
                return (
                    PromptAttemptOutcome::BusyDeferred { setup_hold: false },
                    None,
                );
            }
            match result {
                Ok(value) if attempt.0.entry.load(Ordering::Acquire) == PromptAttempt::ENTERED => {
                    if attempt.0.accepted_by_transport.load(Ordering::Acquire) {
                        PromptAttemptOutcome::AcceptedByTransport(value)
                    } else {
                        PromptAttemptOutcome::Completed(value)
                    }
                }
                Err(error)
                    if error
                        .message
                        .starts_with("failed to persist interrupted prompt settlement:") =>
                {
                    timing.finish_and_log("error");
                    PromptAttemptOutcome::Uncertain
                }
                // Held behind the foreground turn before entry (slash compaction): nothing was
                // written. The row returns to pending and is sent once the turn ends.
                Err(error)
                    if !is_steer
                        && crate::daemon::idle::parse_foreground_turn_hold(&error.message)
                            .is_some()
                        && attempt.close_before_entry() =>
                {
                    timing.finish_and_log("busy_deferred");
                    PromptAttemptOutcome::BusyDeferred { setup_hold: false }
                }
                Err(error) if attempt.close_before_entry() => {
                    timing.finish_and_log("rejected");
                    PromptAttemptOutcome::Rejected(error)
                }
                // Known not admitted after entry: the harness wrote nothing that was taken (a
                // question or dialog hold, a setup screen, a pending model switch, human typing,
                // a paste that never showed, a composer that kept the paste through every Enter).
                // The row returns to pending and is retried. Steer stays strict: its interrupt ran.
                Err(error) if !is_steer && prompt_known_not_admitted(&error) => {
                    timing.finish_and_log("busy_deferred");
                    PromptAttemptOutcome::BusyDeferred {
                        setup_hold: nexus_pty::parse_headed_operator_action_deferred(
                            &error.message,
                        )
                        .is_some(),
                    }
                }
                // Ended before anything was written, and only the caller may decide to send again.
                Err(mut error) if nexus_pty::parse_headed_not_sent(&error.message).is_some() => {
                    timing.finish_and_log("rejected");
                    if let Some(reason) = nexus_pty::parse_headed_not_sent(&error.message) {
                        error.message = reason.to_owned();
                    }
                    PromptAttemptOutcome::Rejected(error)
                }
                // The native queue capacity check runs before any model or composer write.
                Err(error) if !is_steer && error.code == codes::COMMAND_QUEUE_FULL => {
                    timing.finish_and_log("rejected");
                    PromptAttemptOutcome::Rejected(error)
                }
                // This published code is native known-no-admission, not a transport timeout.
                // Explicit steer remains strict: reject; never catch-and-prompt or retry.
                Err(error) if is_steer && error.code == codes::ACTIVE_TURN_REQUIRED => {
                    timing.finish_and_log("rejected");
                    PromptAttemptOutcome::Rejected(error)
                }
                Err(error) => {
                    timing.finish_and_log("error");
                    attempt.unresolved(&error.message).await
                }
                Ok(_) => {
                    timing.finish_and_log("uncertain");
                    PromptAttemptOutcome::Uncertain
                }
            }
        }
        Ok(Err(error)) => {
            attempt.close_before_entry();
            if attempt
                .tracked_delivery()
                .is_some_and(|tracked| tracked.was_interrupted())
            {
                return (
                    PromptAttemptOutcome::Interrupted,
                    attempt.tracked_delivery(),
                );
            }
            timing.finish_and_log("error");
            tracing::warn!(%command_id, %error, "prompt execution task failed; delivery outcome remains unknown");
            attempt
                .unresolved("prompt receipt task ended before settlement")
                .await
        }
        Err(_) => {
            attempt.close_before_entry();
            if attempt
                .tracked_delivery()
                .is_some_and(|tracked| tracked.was_interrupted())
            {
                return (
                    PromptAttemptOutcome::Interrupted,
                    attempt.tracked_delivery(),
                );
            }
            timing.finish_and_log("timeout");
            tracing::warn!(%command_id, "prompt report deadline elapsed; detached preflight is fenced and delivery outcome remains unknown");
            attempt.unresolved("prompt receipt deadline elapsed").await
        }
    };
    (outcome, attempt.tracked_delivery())
}

/// How often, and how many times, a late "nothing was submitted" retries putting its prompt back
/// to pending while the attempt's own settlement has not been written yet.
const LATE_REQUEUE_RECHECK: Duration = Duration::from_millis(250);
const LATE_REQUEUE_ATTEMPTS: usize = 240;
/// A prompt put back after "nothing was submitted" is claimed again only after this backoff,
/// doubled for each earlier attempt of the same command up to [`LATE_REQUEUE_BACKOFF_MAX`]: a
/// composer that keeps refusing the paste never re-pastes it in a hot loop.
#[cfg(not(test))]
const LATE_REQUEUE_BACKOFF: Duration = Duration::from_secs(1);
#[cfg(test)]
const LATE_REQUEUE_BACKOFF: Duration = Duration::from_millis(300);
#[cfg(not(test))]
const LATE_REQUEUE_BACKOFF_MAX: Duration = Duration::from_secs(30);
#[cfg(test)]
const LATE_REQUEUE_BACKOFF_MAX: Duration = Duration::from_secs(2);

/// The backoff before a late requeue of the attempt claimed as `row` makes it pending again.
fn late_requeue_backoff(row: &CommandIntentRow) -> Duration {
    let doublings = u32::try_from(row.attempts.saturating_sub(1).clamp(0, 5)).unwrap_or(5);
    (LATE_REQUEUE_BACKOFF * 2u32.pow(doublings)).min(LATE_REQUEUE_BACKOFF_MAX)
}

/// Put the prompt claimed as `row` back to pending once its harness, which reported it
/// natively queued while its delivery kept running, proves nothing was submitted. The row is
/// pending again as soon as the attempt's own settlement is written (never left "queued" in a
/// sleeping task, which a daemon restart would strand); the backoff ([`late_requeue_backoff`],
/// returned to the harness) is waited out by the prompt worker's claim
/// ([`AppState::hold_prompt_retry`]). Never touches a newer attempt or another outcome.
fn late_prompt_requeue(
    state: &AppState,
    row: &CommandIntentRow,
) -> Arc<dyn Fn() -> Duration + Send + Sync> {
    let state = state.clone();
    let row = row.clone();
    Arc::new(move || {
        let state = state.clone();
        let row = row.clone();
        let backoff = late_requeue_backoff(&row);
        let not_before = std::time::Instant::now() + backoff;
        tokio::spawn(async move {
            // Held before it is pending, so no claim takes it early.
            match resolve_harness_prompt_target_session(&state, &row).await {
                Ok(Some(session)) => state.hold_prompt_retry(session, not_before),
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(command_id = %row.command_id, %error, "held prompt requeue could not resolve its session; retried without backoff");
                }
            }
            let repo = CommandIntents::new(&state.store);
            for _ in 0..LATE_REQUEUE_ATTEMPTS {
                match repo.reopen_prompt_claim_known_not_accepted(&row).await {
                    Ok(true) => {
                        if let Err(error) = nexus_store::repos::daemon_state::clear_prompt_receipt(
                            &state.store,
                            &row.command_id,
                            row.attempts,
                        )
                        .await
                        {
                            tracing::warn!(%error, command_id = %row.command_id, "could not clear reopened prompt receipt");
                        }
                        tracing::info!(command_id = %row.command_id, "held prompt ended with nothing submitted; returned to pending for retry");
                        return;
                    }
                    Ok(false) => match repo.get(&row.command_id).await {
                        // The attempt's own settlement is not written yet.
                        Ok(Some(current))
                            if current.status == "claimed"
                                && current.claimed_at == row.claimed_at
                                && current.attempts == row.attempts => {}
                        _ => {
                            tracing::warn!(command_id = %row.command_id, "held prompt ended with nothing submitted, but its command row has moved on; not requeued");
                            return;
                        }
                    },
                    Err(error) => {
                        tracing::warn!(command_id = %row.command_id, %error, "held prompt requeue failed; retrying");
                    }
                }
                tokio::time::sleep(LATE_REQUEUE_RECHECK).await;
            }
            tracing::error!(command_id = %row.command_id, "held prompt ended with nothing submitted; its command row could not be returned to pending");
        });
        backoff
    })
}

/// Exponential backoff for a Lens prompt deferred on an interactive setup / sign-in screen
/// (`2s -> 4s -> 8s -> 10s` in production; `300ms -> 600ms -> 1s` in tests), cleared immediately
/// when the setup monitor observes setup completion.
#[cfg(not(test))]
const SETUP_HOLD_BACKOFF_BASE: Duration = Duration::from_secs(2);
#[cfg(test)]
const SETUP_HOLD_BACKOFF_BASE: Duration = Duration::from_millis(300);
#[cfg(not(test))]
const SETUP_HOLD_BACKOFF_MAX: Duration = Duration::from_secs(10);
#[cfg(test)]
const SETUP_HOLD_BACKOFF_MAX: Duration = Duration::from_secs(1);

fn setup_hold_backoff(row: &CommandIntentRow) -> Duration {
    let doublings = u32::try_from(row.attempts.saturating_sub(1).clamp(0, 4)).unwrap_or(4);
    (SETUP_HOLD_BACKOFF_BASE * 2u32.pow(doublings)).min(SETUP_HOLD_BACKOFF_MAX)
}

/// Bounded exponential backoff for a non-setup `BusyDeferred` retry (50ms through 5s).
/// Early redraw misses stay responsive; repeated pre-entry holds cannot spin at 4Hz forever.
const BUSY_DEFERRED_BACKOFF_BASE: Duration = Duration::from_millis(50);
const BUSY_DEFERRED_BACKOFF_MAX: Duration = Duration::from_secs(5);

fn busy_deferred_backoff(row: &CommandIntentRow) -> Duration {
    let doublings = u32::try_from(row.attempts.saturating_sub(1).clamp(0, 7)).unwrap_or(7);
    (BUSY_DEFERRED_BACKOFF_BASE * 2u32.pow(doublings)).min(BUSY_DEFERRED_BACKOFF_MAX)
}

/// A harness error that proves the prompt or compact was not admitted: retry it, never settle uncertain.
fn message_known_not_admitted(message: &str) -> bool {
    nexus_pty::parse_headed_pre_entry_deferred(message).is_some()
        || nexus_pty::parse_headed_operator_action_deferred(message).is_some()
        || crate::daemon::idle::parse_foreground_turn_hold(message).is_some()
}

fn prompt_known_not_admitted(error: &ContractError) -> bool {
    message_known_not_admitted(&error.message)
}

fn clamp_inbox_consume_timeout(params: &mut Value) {
    let Some(obj) = params.as_object_mut() else {
        return;
    };
    let Some(current) = obj
        .get("timeoutMs")
        .and_then(|v| v.as_u64())
        .or_else(|| obj.get("timeout_ms").and_then(|v| v.as_u64()))
    else {
        return;
    };
    if current > u64::from(INBOX_CONSUME_SLICE_MS) {
        obj.insert("timeoutMs".to_string(), Value::from(INBOX_CONSUME_SLICE_MS));
        obj.remove("timeout_ms");
    }
}

pub(super) fn command_method(kind: &str) -> Option<&'static str> {
    match kind {
        command_kinds::message_post::SEND => Some("send"),
        command_kinds::metadata::SET => Some("metadata.set"),
        command_kinds::notification::NOTIFY => Some("notify"),
        command_kinds::notification::SEND => Some("notification.send"),
        command_kinds::identity::REGISTER => Some("register"),
        command_kinds::identity::ATTACH => Some("identity.attach"),
        command_kinds::identity::RENAME => Some("rename"),
        command_kinds::inbox::CONSUME => Some("consume"),
        command_kinds::inbox::SUBSCRIBE => Some("inbox.subscribe"),
        command_kinds::inbox::SUBSCRIPTION_NEXT => Some("inbox.next"),
        command_kinds::inbox::SUBSCRIPTION_ACK => Some("inbox.subscriptionAck"),
        command_kinds::inbox::UNSUBSCRIBE => Some("inbox.unsubscribe"),
        command_kinds::inbox::ACK => Some("ack"),
        command_kinds::inbox::ACK_THREADS => Some("ackThreads"),
        command_kinds::presence::STATUS => Some("status"),
        command_kinds::presence::HEARTBEAT => Some("heartbeat"),
        command_kinds::topic::SUBSCRIBE => Some("subscribe"),
        command_kinds::topic::UNSUBSCRIBE => Some("unsubscribe"),
        command_kinds::thread::CREATE => Some("thread.new"),
        command_kinds::thread::JOIN => Some("thread.join"),
        command_kinds::thread::LEAVE => Some("thread.leave"),
        command_kinds::thread::ARCHIVE => Some("thread.archive"),
        command_kinds::thread::DELETE => Some("thread.delete"),
        command_kinds::thread::RENAME => Some("thread.rename"),
        command_kinds::thread::ADD_MEMBER => Some("thread.addMember"),
        command_kinds::thread::REMOVE_MEMBER => Some("thread.removeMember"),
        command_kinds::harness::LAUNCH => Some("launch"),
        command_kinds::harness::REVIVE => Some("revive"),
        command_kinds::harness::RECOVER => Some("recover"),
        command_kinds::harness::SWITCH_MODE => Some("switchMode"),
        command_kinds::harness::RESTART => Some("restart"),
        command_kinds::harness::STOP => Some("stop"),
        command_kinds::harness::PROMPT => Some("prompt"),
        command_kinds::harness::STEER => Some("steer"),
        command_kinds::harness::INTERRUPT => Some("interrupt"),
        command_kinds::harness::COMPACT => Some("compact"),
        command_kinds::harness::MODEL => Some("model"),
        command_kinds::harness::CLEAR => Some("clear"),
        command_kinds::harness::SLASH_COMMAND => Some("slash_command"),
        command_kinds::harness::WARM => Some("warm"),
        command_kinds::admin::SPAWN => Some("admin.spawn"),
        command_kinds::admin::REMOVE => Some("admin.remove"),
        command_kinds::admin::EVICT => Some("admin.evict"),
        command_kinds::admin::DELETE => Some("admin.delete"),
        command_kinds::admin::RENAME => Some("admin.rename"),
        command_kinds::admin::ASSIGN => Some("admin.assign"),
        command_kinds::admin::ASSIGN_ROLE => Some("admin.assignRole"),
        command_kinds::admin::ASSIGN_PROJECT => Some("admin.assignProject"),
        command_kinds::admin::GRANT_TIER => Some("admin.grantTier"),
        command_kinds::admin::GROUP_ASSIGN => Some("admin.group.assign"),
        command_kinds::admin::CHANNEL => Some("admin.channel"),
        command_kinds::admin::ROUTE => Some("admin.route"),
        command_kinds::admin::MONITOR => Some("admin.monitor"),
        command_kinds::admin::DLQ_LIST => Some("admin.dlq.list"),
        command_kinds::admin::DLQ_REQUEUE => Some("admin.dlq.requeue"),
        command_kinds::admin::DLQ_PURGE => Some("admin.dlq.purge"),
        command_kinds::session::IDLE_STATUS => Some("session.idle_status"),
        command_kinds::session::IDLE_SUBSCRIBE => Some("session.idle.subscribe"),
        command_kinds::harness::AVAILABILITY => Some("harness.availability"),
        command_kinds::harness::MODELS => Some("harness.models"),
        command_kinds::agent::CREATE => Some("agent.create"),
        command_kinds::agent::GRANT_ACCESS => Some("agent.grantAccess"),
        command_kinds::agent::REVOKE_ACCESS => Some("agent.revokeAccess"),
        command_kinds::agent::TRANSFER_OWNER => Some("agent.transferOwner"),
        command_kinds::agent::credential::CREATE => Some("agent.credential.create"),
        command_kinds::agent::credential::REVOKE => Some("agent.credential.revoke"),
        command_kinds::source::REGISTER => Some("source.register"),
        command_kinds::source::ENABLE => Some("source.enable"),
        command_kinds::source::DISABLE => Some("source.disable"),
        command_kinds::source::ROTATE => Some("source.rotate"),
        command_kinds::source::REMOVE => Some("source.remove"),
        command_kinds::source::PUSH => Some("push"),
        command_kinds::plugin::REGISTER => Some("plugin.register"),
        command_kinds::mcp_hub::GRANT => Some("mcp_hub.grant"),
        command_kinds::mcp_hub::REVOKE => Some("mcp_hub.revoke"),
        command_kinds::mcp_hub::RESET => Some("mcp_hub.reset"),
        command_kinds::mcp_hub::LIST => Some("mcp_hub.list"),
        command_kinds::mcp_hub::EFFECTIVE => Some("mcp_hub.effective"),
        command_kinds::mcp_hub::AUDIT => Some("mcp_hub.audit"),
        command_kinds::mcp_hub::GLOBAL => Some("mcp_hub.global"),
        command_kinds::mcp_hub::SET_GLOBAL => Some("mcp_hub.set_global"),
        command_kinds::mcp_hub::MIGRATE_AUTHORITY => Some("mcp_hub.migrate_authority"),
        _ => None,
    }
}

fn command_requires_caller(kind: &str) -> bool {
    !matches!(
        kind,
        command_kinds::identity::REGISTER | command_kinds::notification::NOTIFY
    )
}

#[cfg_attr(not(test), allow(dead_code))]
async fn resolve_command_caller(
    state: &AppState,
    row: &CommandIntentRow,
) -> Result<Caller, ContractError> {
    resolve_command_caller_with_kind(state, row)
        .await
        .map(|(caller, _)| caller)
}

async fn resolve_command_caller_with_kind(
    state: &AppState,
    row: &CommandIntentRow,
) -> Result<(Caller, Option<Kind>), ContractError> {
    if let Some(raw_auth) = row.caller_device_authority_json.as_deref() {
        return resolve_device_authority_command_caller(state, row, raw_auth).await;
    }
    if is_gateway_peer_delivery_notification(row) {
        return Ok((
            Caller {
                agent_id: None,
                session: SessionId(
                    row.caller_session_id
                        .clone()
                        .expect("validated peer notification"),
                ),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: Tier::Agent,
                locality: Locality::Trusted,
                access: Some("peer-delivery".into()),
                principal_id: row.caller_principal_id.clone(),
            },
            Some(Kind::Notification),
        ));
    }
    if is_local_operator(row) {
        return Ok((
            Caller {
                agent_id: None,
                session: nexus_contracts::SessionId(
                    row.caller_session_id
                        .clone()
                        .unwrap_or_else(|| LOCAL_OPERATOR_SESSION_ID.to_string()),
                ),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: nexus_contracts::Tier::Admin,
                locality: Default::default(),
                access: None,
                principal_id: None,
            },
            Some(Kind::Human),
        ));
    }

    if is_daemon_stamped_system_caller(row) {
        let current_epoch = DaemonState::new(&state.store)
            .boot_epoch()
            .await
            .map_err(|error| error.to_contract_error())?;
        if current_epoch.is_none() || row.caller_validated_boot_epoch != current_epoch {
            return Err(unauthorized_command_caller(
                "daemon-stamped system caller failed boot-epoch verification",
            ));
        }
        return Ok((
            Caller {
                agent_id: row.caller_agent_id.clone().map(nexus_contracts::AgentId),
                session: nexus_contracts::SessionId(
                    row.caller_session_id
                        .clone()
                        .unwrap_or_else(|| format!("sys:{}", row.caller_name)),
                ),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: Tier::System,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            },
            Some(Kind::System),
        ));
    }

    if let Some(caller) = gateway_delegated_owner_caller(row) {
        return Ok((caller, Some(Kind::Human)));
    }

    if is_verified_source_push(row) {
        return Ok((
            Caller {
                agent_id: None,
                session: SessionId(format!("source:{}", row.caller_name)),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: Tier::Agent,
                locality: Default::default(),
                access: None,
                principal_id: None,
            },
            Some(Kind::Notification),
        ));
    }

    if is_gateway_transport_external_principal(row) {
        return Ok((
            Caller {
                agent_id: None,
                session: SessionId(
                    row.caller_session_id
                        .clone()
                        .expect("verified transport caller has a session id"),
                ),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: Tier::Agent,
                locality: Locality::External,
                access: Some("guest".into()),
                principal_id: row.caller_principal_id.clone(),
            },
            Some(Kind::Human),
        ));
    }

    if is_gateway_delegated_peer_principal(row) {
        let (_, kind) = row
            .caller_kind
            .as_deref()
            .and_then(entity_kind::parse)
            .ok_or_else(|| {
                unauthorized_command_caller(
                    "delegated peer command caller requires a verified entity kind",
                )
            })?;
        let access = if row.caller_tier.as_deref() == Some("peer_owner") {
            "peer:owner"
        } else {
            "peer"
        };
        return Ok((
            Caller {
                agent_id: None,
                session: SessionId(
                    row.caller_session_id
                        .clone()
                        .expect("verified peer caller has a session id"),
                ),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: Tier::Agent,
                locality: Locality::Trusted,
                access: Some(access.into()),
                principal_id: row.caller_principal_id.clone(),
            },
            Some(kind),
        ));
    }

    if is_gateway_local_bus_bridge_principal(row) {
        return Ok((
            Caller {
                agent_id: None,
                session: SessionId("local-bus-cli".into()),
                name: row.caller_name.clone(),
                project: row.project.clone(),
                tier: Tier::Agent,
                locality: Locality::Local,
                access: None,
                principal_id: None,
            },
            Some(Kind::Human),
        ));
    }

    // A human command accepted under the previous daemon boot owns the exact caller snapshot
    // stamped at ingress. A reconnect may legitimately bind the same client key to a fresh
    // session before the new worker drains that command; the new registration must not replace
    // or invalidate the already-accepted authority.
    if let Some(caller) = resolve_restart_validated_human_caller(state, row).await? {
        return Ok((caller, Some(Kind::Human)));
    }

    let sessions = Sessions::new(&state.store);
    let Some(client_key) = row.caller_client_key.as_deref() else {
        return Err(unauthorized_command_caller(
            "command intent caller requires a verified client key",
        ));
    };

    // The intent carries the stored (hashed) handle, never the presented key.
    let Some(session) = sessions
        .find_by_stored_client_key_any_project(client_key)
        .await
        .map_err(|e| e.to_contract_error())?
    else {
        return Err(unauthorized_command_caller(
            "command intent caller client key is not registered",
        ));
    };
    let caller = if !session.is_agent() {
        // The registered session kind is authoritative. Ignore pre-fix `agent_id` residue (and
        // mutable caller labels) so a durable human/app credential cannot inherit an agent alias.
        let (locality, _) = session
            .entity_kind()
            .map_err(|error| error.to_contract_error())?;
        Caller {
            agent_id: None,
            session: session.session_id.clone(),
            name: session.display_name(),
            project: session.project.clone(),
            tier: tier_from_session(&session),
            locality,
            access: session
                .access()
                .map_err(|error| error.to_contract_error())?,
            principal_id: row.caller_principal_id.clone(),
        }
    } else if let Some(agent_id) = session.agent_id.as_deref() {
        let agent = Agents::new(&state.store)
            .find_by_id(agent_id)
            .await
            .map_err(|error| error.to_contract_error())?
            .ok_or_else(|| {
                unauthorized_command_caller(
                    "command intent caller registered agent id is not a durable identity",
                )
            })?;
        let (locality, _) = session
            .entity_kind()
            .map_err(|error| error.to_contract_error())?;
        Caller {
            agent_id: Some(AgentId(agent.agent_id)),
            session: session.session_id.clone(),
            name: agent.name.unwrap_or_else(|| session.display_name()),
            project: session.project.clone(),
            tier: tier_from_session(&session),
            locality,
            access: session
                .access()
                .map_err(|error| error.to_contract_error())?,
            principal_id: row.caller_principal_id.clone(),
        }
    } else if session.is_agent() {
        let session_name = session.name.as_deref().ok_or_else(|| {
            unauthorized_command_caller(
                "command intent caller agent session has no durable agent identity",
            )
        })?;
        state
            .identity
            .resolve(&session.project, session_name)
            .await?
    } else {
        unreachable!("agent-session branch handles missing durable ids above")
    };
    validate_command_caller_row(row, &session, &caller)?;
    // Any verified registered command proves recent activity for presence purposes. Route the
    // refresh through the daemon presence writer so an offline→online transition also publishes
    // its ordered fleet-status fact; explicitly paused peers remain paused/offline.
    state
        .presence
        .restore_online_on_activity(&session.session_id)
        .await
        .map_err(|e| e.to_contract_error())?;
    if session.is_agent() {
        state
            .ensure_live_headed_model_observer(&session.session_id)
            .await;
    }

    Ok((caller, None))
}

async fn resolve_restart_validated_human_caller(
    state: &AppState,
    row: &CommandIntentRow,
) -> Result<Option<Caller>, ContractError> {
    let Some(validated_boot_epoch) = row
        .caller_validated_boot_epoch
        .as_deref()
        .filter(|epoch| !epoch.is_empty())
    else {
        return Ok(None);
    };
    let current_boot_epoch = DaemonState::new(&state.store)
        .boot_epoch()
        .await
        .map_err(|error| error.to_contract_error())?;
    if current_boot_epoch
        .as_deref()
        .is_none_or(|epoch| epoch.is_empty() || epoch == validated_boot_epoch)
    {
        return Ok(None);
    }
    let Some((locality, caller_kind)) = row.caller_kind.as_deref().and_then(entity_kind::parse)
    else {
        return Ok(None);
    };
    if locality != Locality::Local
        || caller_kind != Kind::Human
        || row.caller_agent_id.is_some()
        || row.caller_client_key.as_deref().is_none_or(str::is_empty)
        || row.caller_name.is_empty()
        || row.project.is_empty()
    {
        return Ok(None);
    }
    let Some(session_id) = row
        .caller_session_id
        .as_deref()
        .filter(|session_id| !session_id.is_empty())
    else {
        return Ok(None);
    };
    if row.caller_runtime_id.as_deref() != Some(session_id) {
        return Ok(None);
    }
    let tier = match row.caller_tier.as_deref().and_then(Tier::from_token) {
        Some(tier) => tier,
        None => return Ok(None),
    };
    Ok(Some(Caller {
        agent_id: None,
        session: SessionId(session_id.to_string()),
        name: row.caller_name.clone(),
        project: row.project.clone(),
        tier,
        locality,
        access: None,
        principal_id: row.caller_principal_id.clone(),
    }))
}

async fn resolve_device_authority_command_caller(
    state: &AppState,
    row: &CommandIntentRow,
    raw_auth: &str,
) -> Result<(Caller, Option<Kind>), ContractError> {
    let auth: nexus_contracts::DeviceCallerAuthority =
        serde_json::from_str(raw_auth).map_err(|_| ContractError {
            code: codes::FORBIDDEN,
            message: "invalid_device_caller: corrupt device authority payload".into(),
        })?;
    let expected_principal = format!("device:{}", auth.device_id);
    if row.caller_kind.as_deref()
        != Some(entity_kind::dotted(Locality::External, Kind::Human).as_str())
        || row.caller_tier.as_deref() != Some("agent")
        || row.caller_client_key.is_some()
        || row.caller_agent_id.is_some()
        || row.caller_session_id.as_deref() != Some(auth.session_id.as_str())
        || row.caller_runtime_id.as_deref() != Some(auth.session_id.as_str())
        || row.caller_principal_id.as_deref() != Some(expected_principal.as_str())
    {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: "invalid_device_caller: queued row does not match device authority".into(),
        });
    }
    let params = serde_json::from_str::<Value>(&row.request_json).map_err(|e| ContractError {
        code: codes::INVALID_PARAMS,
        message: format!("invalid {} request_json: {e}", row.kind),
    })?;
    let evidence = nexus_contracts::DaemonIpcCaller {
        name: Some(row.caller_name.clone()),
        project: row.project.clone(),
        session_id: row.caller_session_id.clone(),
        agent_id: row.caller_agent_id.clone(),
        runtime_id: row.caller_runtime_id.clone(),
        client_key: row.caller_client_key.clone(),
        kind: Kind::Human,
        locality: Locality::External,
        access: Some("device".into()),
        principal_id: row.caller_principal_id.clone(),
        tier: Tier::Agent,
        device_authority: Some(auth),
    };
    let verified = super::device_authority::verify_remote_device_authority(
        &state.store,
        &evidence,
        &row.kind,
        &params,
        nexus_common::now(),
    )
    .await?;
    Ok((verified.caller, Some(Kind::Human)))
}

pub(super) fn is_local_operator(row: &CommandIntentRow) -> bool {
    row.caller_device_authority_json.is_none()
        && row.caller_session_id.as_deref() == Some(LOCAL_OPERATOR_SESSION_ID)
        && matches!(
            row.caller_runtime_id.as_deref(),
            None | Some(LOCAL_OPERATOR_SESSION_ID)
        )
        && row.caller_client_key.is_none()
        && row.caller_kind.as_deref()
            == Some(entity_kind::dotted(Locality::Local, Kind::Human).as_str())
        && row.caller_tier.as_deref() == Some("admin")
}

fn is_daemon_stamped_system_caller(row: &CommandIntentRow) -> bool {
    row.caller_device_authority_json.is_none()
        && row.caller_client_key.is_none()
        && row.caller_validated_boot_epoch.is_some()
        && row.caller_kind.as_deref()
            == Some(entity_kind::dotted(Locality::Local, Kind::System).as_str())
        && row.caller_tier.as_deref() == Some("system")
        && (row
            .caller_session_id
            .as_deref()
            .is_some_and(|s| s.starts_with("sys:") || s == LOCAL_OPERATOR_SESSION_ID))
}

fn gateway_delegated_owner_caller(row: &CommandIntentRow) -> Option<Caller> {
    if row.caller_device_authority_json.is_some()
        || row.caller_client_key.is_some()
        || row.caller_agent_id.is_some()
        || row.caller_tier.as_deref() != Some("admin")
    {
        return None;
    }
    let (locality, kind) = row.caller_kind.as_deref().and_then(entity_kind::parse)?;
    if kind != Kind::Human || locality == Locality::Local {
        return None;
    }
    let session_id = row.caller_session_id.as_deref()?;
    if !session_id.starts_with("dvs_") || session_id.len() <= 4 {
        return None;
    }
    if row
        .caller_runtime_id
        .as_deref()
        .is_some_and(|runtime_id| runtime_id != session_id)
    {
        return None;
    }
    let principal_id = row.caller_principal_id.as_deref()?;
    if !principal_id.starts_with("owner:") || principal_id.len() <= 6 {
        return None;
    }
    Some(Caller {
        agent_id: None,
        session: SessionId(session_id.to_string()),
        name: row.caller_name.clone(),
        project: row.project.clone(),
        tier: Tier::Admin,
        locality,
        access: Some("owner".into()),
        principal_id: Some(principal_id.to_string()),
    })
}

fn is_verified_source_push(row: &CommandIntentRow) -> bool {
    row.kind == command_kinds::source::PUSH
        && row.caller_kind.as_deref()
            == Some(entity_kind::dotted(Locality::Local, Kind::Notification).as_str())
        && row.caller_tier.as_deref() == Some("agent")
        && row.caller_client_key.is_none()
}

fn is_gateway_peer_delivery_notification(row: &CommandIntentRow) -> bool {
    if row.caller_kind.as_deref()
        != Some(entity_kind::dotted(Locality::Trusted, Kind::Notification).as_str())
        || row.caller_tier.as_deref() != Some("agent")
    {
        return false;
    }
    let caller = nexus_contracts::DaemonIpcCaller {
        name: Some(row.caller_name.clone()),
        project: row.project.clone(),
        session_id: row.caller_session_id.clone(),
        runtime_id: row.caller_runtime_id.clone(),
        agent_id: row.caller_agent_id.clone(),
        client_key: row.caller_client_key.clone(),
        principal_id: row.caller_principal_id.clone(),
        kind: Kind::Notification,
        locality: Locality::Trusted,
        access: Some("peer-delivery".into()),
        tier: Tier::Agent,
        device_authority: None,
    };
    serde_json::from_str(&row.request_json).is_ok_and(|params| {
        super::peer_delivery_failure::valid_durable_request(
            &row.kind,
            &caller,
            &params,
            row.idempotency_key.as_deref(),
        )
    })
}

fn is_gateway_transport_external_principal(row: &CommandIntentRow) -> bool {
    row.kind == command_kinds::message_post::SEND
        && row
            .caller_session_id
            .as_deref()
            .is_some_and(|session_id| session_id.starts_with("transport:") && session_id.len() > 10)
        && row.caller_runtime_id == row.caller_session_id
        && row.caller_agent_id.is_none()
        && row.caller_client_key.is_none()
        && row
            .caller_principal_id
            .as_deref()
            .is_some_and(|principal_id| principal_id.starts_with("x_") && principal_id.len() > 2)
        && row.caller_kind.as_deref()
            == Some(entity_kind::dotted(Locality::External, Kind::Human).as_str())
        && row.caller_tier.as_deref() == Some("agent")
}

fn is_gateway_local_bus_bridge_principal(row: &CommandIntentRow) -> bool {
    row.kind == command_kinds::message_post::SEND
        && row.caller_session_id.as_deref() == Some("local-bus-cli")
        && row.caller_runtime_id.as_deref() == Some("local-bus-cli")
        && row.caller_agent_id.is_none()
        && row.caller_client_key.is_none()
        && row.caller_kind.as_deref()
            == Some(entity_kind::dotted(Locality::Local, Kind::Human).as_str())
        && row.caller_tier.as_deref() == Some("agent")
}

/// Gateway-authenticated remote peer caller for cross-node session/bus operations.
/// Strictly non-admin (`Tier::Agent`), `Locality::Trusted`, bound by matching `peer:<ns>:*`
/// session and principal identifiers, and restricted to the explicit border command allowlist.
fn is_gateway_delegated_peer_principal(row: &CommandIntentRow) -> bool {
    let Some(_) = nexus_store::peer_caller::parse_qualified_peer_name(&row.caller_name) else {
        return false;
    };
    let Some((session_ns, _)) = row
        .caller_session_id
        .as_deref()
        .and_then(nexus_store::peer_caller::parse_peer_identity)
    else {
        return false;
    };
    let Some((principal_ns, _)) = row
        .caller_principal_id
        .as_deref()
        .and_then(nexus_store::peer_caller::parse_peer_identity)
    else {
        return false;
    };
    let tier_and_kind_ok = match row.caller_tier.as_deref() {
        Some("agent") => matches!(
            row.caller_kind.as_deref(),
            Some(kind)
                if kind == entity_kind::dotted(Locality::Trusted, Kind::Human).as_str()
                    || kind == entity_kind::dotted(Locality::Trusted, Kind::Agent).as_str()
        ),
        Some("peer_owner") => {
            row.caller_kind.as_deref()
                == Some(entity_kind::dotted(Locality::Trusted, Kind::Human).as_str())
        }
        _ => false,
    };
    tier_and_kind_ok
        && row.project == "default"
        && session_ns == principal_ns
        && row.caller_runtime_id == row.caller_session_id
        && row.caller_agent_id.is_none()
        && row.caller_client_key.is_none()
}

fn unauthorized_command_caller(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::UNAUTHORIZED,
        message: message.into(),
    }
}

fn tier_from_session(session: &SessionRow) -> Tier {
    Tier::from_stored(session.tier.as_str())
}

fn validate_command_caller_row(
    row: &CommandIntentRow,
    session: &SessionRow,
    caller: &Caller,
) -> Result<(), ContractError> {
    if let Some(caller_session_id) = row.caller_session_id.as_deref() {
        if !matches_session_id(caller_session_id, session, caller) {
            return Err(unauthorized_command_caller(
                "command intent caller session does not match registered client key",
            ));
        }
    }
    if let Some(caller_runtime_id) = row.caller_runtime_id.as_deref() {
        if !matches_session_id(caller_runtime_id, session, caller) {
            return Err(unauthorized_command_caller(
                "command intent caller runtime does not match registered client key",
            ));
        }
    }
    if session.is_agent() {
        if let Some(caller_agent_id) = row.caller_agent_id.as_deref() {
            if caller.agent_id.as_ref().map(|id| id.0.as_str()) != Some(caller_agent_id) {
                return Err(unauthorized_command_caller(
                    "command intent caller agent does not match registered client key",
                ));
            }
        }
    }
    if let Some(caller_kind) = row.caller_kind.as_deref() {
        if session.kind != caller_kind {
            return Err(unauthorized_command_caller(
                "command intent caller kind does not match registered client key",
            ));
        }
    }
    // T-1261: a registered caller's tier always comes from `session.tier` (`tier_from_session`),
    // never from `row.caller_tier`. A tier change between enqueue and execution (or a stale
    // client env) must not break the caller, and an over-claim in `row.caller_tier` gains nothing.
    Ok(())
}

fn matches_session_id(value: &str, session: &SessionRow, caller: &Caller) -> bool {
    value == session.session_id.0
        || value == caller.session.0
        || session.harness_session_id.as_deref() == Some(value)
}

fn json_string<T: Serialize>(value: &T) -> Result<String, NexusError> {
    serde_json::to_string(value).map_err(|e| NexusError::Internal(e.to_string()))
}

#[cfg(test)]
#[path = "../../tests/unit/command_worker.rs"]
mod tests;
