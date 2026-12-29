//! Daemon-owned live loop for headed Antigravity native bridge output.
//!
//! `nexus-harness-antigravity` owns hook/transcript parsing and cursor persistence through
//! `nexus_harness_antigravity::native::forwarder::forward_once_with_observations`. The daemon owns
//! lifecycle: after a headed Antigravity runtime is launched, revived, or adopted on daemon boot,
//! this module polls `hooks.jsonl` and `transcript_full.jsonl` into the shared [`EventSink`],
//! updates turn-completion state, and feeds [`NativeModelReporting`].

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_common::input_receipt::{
    carries_expected_ids, exact_normalized_match, matches_input_with_kind, normalize_line_endings,
    queue_carries_expected_ids, queue_preview_prefix, record_ids, row_is_fresh_for_pending,
    sha256_hex_parts, unique_queue_prefix, InputReceiptKind, RowIdentityFence, RowTimestamp,
};
use nexus_common::NexusError;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_dispatch::Bell;
use nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths;
use nexus_harness_antigravity::native::forwarder::{
    drain_after_teardown, file_identity, forward_once_with_observations,
    forward_once_with_observations_in_brain_root, AntigravityForwarderStats,
    AntigravityHookObservationSink, AntigravityToolObservationSink,
    AntigravityTranscriptUserInputRow,
};
pub(crate) async fn drain_native_after_teardown(
    store: Arc<Store>,
    session: SessionId,
    state_dir: &Path,
    events: Arc<dyn EventSink>,
) -> Result<(), NexusError> {
    drain_after_teardown(store, session, state_dir, events)
        .await
        .map(|_| ())
}
use nexus_harness_antigravity::native::input_queue::{queue_entry_shows_with_kind, QueueEntry};
use nexus_harness_antigravity::native::model_reporting::{
    capture_response_source, capture_response_source_in_brain_root, AntigravityResponseModel,
    AntigravityTranscriptCheckpoint, AntigravityTranscriptRead, CapturedAntigravityResponseSource,
};
use nexus_harness_antigravity::native::transcript::{
    prompt_matches_hook_record, AntigravityHookRecord,
};
use nexus_harness_antigravity::storage::AntigravityRuntimeStateRepo;
use nexus_pty::TurnAcceptanceObserver;
use nexus_store::Store;
use nexus_transcript::ToolCallObservation;
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::adopted_idle::{AdoptedIdleProof, AdoptedTurnTail, Boundary};

use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use crate::daemon::subagents::{HarnessSubagentSink, RuntimeSubagentRegistry, SubagentSourceSink};
use crate::daemon::transcript_archive::archive_antigravity_once;

/// Default polling cadence for launch-local Antigravity hook & transcript JSONL files.
pub const DEFAULT_ANTIGRAVITY_NATIVE_FORWARDER_POLL_MS: u64 = 250;
/// Fast polling cadence while an active prompt delivery awaits its receipt confirmation.
const FAST_RECEIPT_POLL: Duration = Duration::from_millis(25);
/// Observation-only burst after explicit Stop; expiry never supplies turn-end evidence.
const FAST_OBSERVATION_WINDOW: Duration = Duration::from_secs(2);

/// Operator prompts agy has queued natively and whose receipt is still owed, per binding. Beyond
/// this a new queued admission is refused before any write; admitted ones are never evicted.
pub(crate) const MAX_RETAINED_NATIVE_QUEUE_INPUTS: usize = 16;
/// Number of waiting messages in headed agy's queue tray that triggers automatic `Alt+M`
/// (send immediately) so busy bursts never wait indefinitely for turn end (T-1095).
pub(crate) const ANTIGRAVITY_AUTO_SEND_NOW_THRESHOLD: usize = 10;
/// Minimum cooldown before re-pressing automatic `Alt+M` if agy has not yet started draining.
const AUTO_SEND_NOW_COOLDOWN: Duration = Duration::from_secs(3);
pub(crate) const ANTIGRAVITY_NATIVE_QUEUE_FULL: &str =
    "Antigravity native queue receipt capacity reached; input was not submitted";
/// An input accepted from agy's transcript stays registered this long so the same submit's late
/// `PreInvocation` hook is absorbed instead of echoed a second time.
const TRANSCRIPT_ACCEPTED_RETENTION: Duration = Duration::from_secs(60);
/// A retained queue receipt whose input no longer shows in agy's native queue while no turn is
/// open is an orphan once this long has passed: agy takes a queued input at its next invocation
/// or turn and its `PreInvocation` can take several seconds, so a shorter grace could drop a live
/// one. Orphans come from the operator editing or clearing the queue, agy merging queued inputs,
/// or a receipt that never arrives.
#[cfg(not(test))]
const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_secs(30);

/// While agy's turn state is not known idle (a turn open, adopted, or hooks unread), a retained
/// queue receipt whose input has shown in no native queue row for this long is an orphan too:
/// a queued input shows its row until it is taken, so this long without one means it was taken
/// (and its record missed) or removed. Resolved as outcome unknown, never replayed, so the row
/// never stays in limbo.
#[cfg(not(test))]
const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_secs(30 * 60);

/// How often a queued-input settlement rechecks for orphans between notifications.
#[cfg(not(test))]
const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_secs(5);
#[cfg(all(test))]
#[path = "../../tests/unit/antigravity_native_forwarder_timings.rs"]
mod test_timings;
#[cfg(all(test))]
use test_timings::{
    QUEUED_SETTLEMENT_RECHECK, RETAINED_QUEUE_ORPHAN_GRACE, RETAINED_QUEUE_UNKNOWN_TURN_GRACE,
};

use crate::daemon::unsubmitted_paste::UnsubmittedPasteTracker;

/// Binding-owned native activity, prompt-acceptance, and model-reporting state for headed
/// Antigravity runtimes.
pub struct AntigravityTurnCompletion {
    owner: uuid::Uuid,
    /// Owned guards: a delivery that holds after its paste keeps the lane while it settles.
    input_lane: Arc<tokio::sync::Mutex<()>>,
    pub(super) raw_write_lane: Mutex<()>,
    adopting: bool,
    resume_root: Option<String>,
    hook_log: Mutex<Option<PathBuf>>,
    /// Live `transcript.jsonl` `(path, file_id, file_len)` updated on every forwarder pass.
    transcript_source: Mutex<Option<(PathBuf, Option<String>, u64)>>,
    transcript_row_fence: Mutex<RowIdentityFence>,
    activity: Mutex<AntigravityActivity>,
    generation: AtomicU64,
    notify: tokio::sync::Notify,
    submission_generation: AtomicU64,
    submission_notify: tokio::sync::Notify,
    receipt_poll_wake: tokio::sync::Notify,
    model_switch_waiters: std::sync::atomic::AtomicUsize,
    fast_observation_until: Mutex<Option<tokio::time::Instant>>,
    next_accepted_input_id: AtomicU64,
    accepted_inputs: Mutex<VecDeque<PendingAcceptedInput>>,
    /// Operator prompts waiting for the input lane. Bus input that has not pasted yet yields.
    operator_waiting: std::sync::atomic::AtomicUsize,
    operator_notify: tokio::sync::Notify,
    /// Open native question or permission request for this session (hook-decision broker).
    question_probe: Mutex<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
    /// Whether the binding's native queue shows any row above its composer; `None` when unknown.
    queue_probe: Mutex<Option<Arc<dyn Fn() -> Option<Vec<String>> + Send + Sync>>>,
    /// Structured live TUI queue tray probe (entries + `Sending to agent...` state).
    queue_screen_probe: Mutex<
        Option<
            Arc<
                dyn Fn() -> Option<nexus_harness_antigravity::native::input_queue::NativeQueueScreenState>
                    + Send
                    + Sync,
            >,
        >,
    >,
    /// Live TUI queue-state revision, send-now history, and auto-Alt+M debounce state.
    native_queue_tracking: Mutex<AntigravityNativeQueueTracking>,
    /// Optional Gateway push publisher for live `queue.state` updates (T-1120).
    queue_state_publisher: Mutex<Option<GatewayStreamPublisher>>,
    stop_queue_probe: Mutex<Option<Arc<dyn Fn() -> Option<QueueEntry> + Send + Sync>>>,
    /// Until this instant a Lens prompt that is being retried keeps its place ahead of bus input
    /// (see the Claude counterpart).
    operator_retry_until: Mutex<Option<std::time::Instant>>,
    /// Counts held bus deliveries that ended with their paste taken back and released the input
    /// lane after their batch was put back for retry. A bus input that waited for the lane across
    /// one defers, so the put-back batch keeps its place.
    bus_lane_putbacks: Arc<AtomicU64>,
    /// Optional daemon setup-screen monitor kick triggered on `SessionStart`.
    setup_kick: Mutex<Option<Arc<tokio::sync::Notify>>>,
    subagents: Mutex<Option<AntigravitySubagentTracker>>,
    pub(super) unsubmitted_paste: Mutex<UnsubmittedPasteTracker>,
    /// The one delivery confirmation, asked before anything is typed or submitted again.
    pub(super) typed_inputs: crate::daemon::delivery_confirmation::TypedInputs,
}

/// RAII ticket keeping `operator_waiting` elevated until dropped (releasing bus deliveries on
/// normal exit, error, timeout, or cancellation).
pub(crate) struct OperatorWaitTicket<'a>(&'a AntigravityTurnCompletion);

impl Drop for OperatorWaitTicket<'_> {
    fn drop(&mut self) {
        self.0.operator_waiting.fetch_sub(1, Ordering::SeqCst);
        self.0.operator_notify.notify_waiters();
    }
}

#[derive(Clone)]
struct AntigravitySubagentTracker {
    runtime_id: String,
    agent_id: Option<String>,
    sink: HarnessSubagentSink,
}

#[derive(Default)]
struct AntigravityNativeQueueTracking {
    revision: u64,
    next_send_now_seq: u64,
    last_send_now: Option<nexus_contracts::NativeQueueSendNowEvent>,
    last_auto_send_now_at: Option<std::time::Instant>,
    auto_send_now_armed: bool,
    last_published_fingerprint: Option<NativeQueueFingerprint>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NativeQueueFingerprint {
    tray_observable: bool,
    sending: bool,
    send_now_available: bool,
    tray: Vec<(String, bool, bool, nexus_contracts::NativeQueueItemOrigin, u32, Vec<String>)>,
    overflow_ids: Vec<String>,
    last_send_now_seq: Option<u64>,
}

struct AntigravityActivity {
    revision: u64,
    valid_owner: bool,
    native_session: Option<String>,
    retired_roots: Vec<String>,
    /// Auxiliary or nested subprocess conversation IDs observed while the active root was mid-turn
    /// or not fully idle (`T-1763`). Ignored so side calls never hijack or retire the active root.
    auxiliary_roots: Vec<String>,
    /// `fullyIdle` value of the most recent active-root `Stop` hook, cleared when a new turn opens
    /// or the root rotates legitimately.
    last_stop_fully_idle: Option<bool>,
    /// Verified SessionStart for the first root of a fresh launch.
    first_root_start: Option<AntigravityHookRecord>,
    offset: u64,
    unknown: bool,
    ambiguous: bool,
    open: Option<AntigravityHookRecord>,
    /// Prompt identity of the latest `PreInvocation`: a later invocation of the same turn that
    /// names a different input is agy draining its native queue into the running turn.
    last_invocation_prompt: Option<(Option<String>, Option<String>)>,
    adopted_idle: Option<AdoptedIdleProof>,
    adopted_foreground_idle: Option<AdoptedIdleProof>,
    degraded_compaction_reason: Option<String>,
    model_reporting_attached: bool,
    model_reporting: Option<AntigravityModelReporter>,
}

pub(crate) enum AntigravityModelSource {
    Ready(CapturedAntigravityResponseSource),
    Pending {
        hook_path: PathBuf,
        after_offset: u64,
        root: Option<String>,
        stored: Option<(String, PathBuf)>,
    },
}

struct AntigravityModelReporter {
    reporting: nexus_agent::adapter::NativeModelReporting,
    source: Option<AntigravityTranscriptCheckpoint>,
    pending: Option<AntigravityModelSource>,
    offset: u64,
    messages: HashSet<String>,
    message_bytes: usize,
    usage_messages: HashSet<String>,
    usage_message_bytes: usize,
    last_statusline_observed_at: Option<i64>,
}

impl Drop for AntigravityModelReporter {
    fn drop(&mut self) {
        self.reporting.sink().revoke();
    }
}

struct PendingAcceptedInput {
    id: u64,
    text: String,
    receipt_kind: InputReceiptKind,
    observer: Arc<dyn TurnAcceptanceObserver>,
    accepted: Arc<AtomicBool>,
    owner: uuid::Uuid,
    after_offset: u64,
    transcript_after_offset: u64,
    transcript_file_id: Option<String>,
    receipt: Option<AntigravityHookRecord>,
    accepting: bool,
    terminal: Arc<AtomicBool>,
    /// The `PreInvocation` hook of this input was already suppressed from display echo.
    hook_absorbed: bool,
    /// agy's transcript recorded this input (`USER_INPUT`) strictly after the pre-paste snapshot.
    transcript_credited: bool,
    /// Kept after its admission returned `NativeQueued`; removed once accepted, or once it is an
    /// orphan (see [`RETAINED_QUEUE_ORPHAN_GRACE`]).
    retained_after_queue_admission: bool,
    accepted_at: Option<std::time::Instant>,
    /// First time a retained, unaccepted queue receipt was seen with no native queue row and no
    /// open turn.
    orphan_since: Option<std::time::Instant>,
    /// Our paste is in agy's composer and our own Enter has not submitted it yet: no receipt
    /// (hook or transcript) may bind, unless a human key landed after the paste. `Some` (with a probe of whether a human key landed after the paste) while it waits.
    awaiting_enter: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Wall-clock time (Unix nanoseconds) from which agy's transcript rows may credit this
    /// input (registration, moved up to our first Enter).
    registered_at_ns: i128,
    /// Retained as a bus input's queue receipt (bus backlog has its own capacity).
    bus_queue: bool,
    stop_release_attempted: bool,
    stop_queue_keyed: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    stop_queue_entered: bool,
    stop_queue_row: Option<QueueEntry>,
}

pub(crate) struct AntigravityStopQueueInput {
    id: u64,
    owner: uuid::Uuid,
    native_session: String,
    revision: u64,
    terminal_generation: u64,
    submission_generation: u64,
    invocation_prompt: Option<PromptIdentity>,
    pub(crate) text: String,
}

impl PendingAcceptedInput {
    /// Our paste waits for our own Enter and no human key landed after it: no receipt binds.
    fn awaits_our_enter(&self) -> bool {
        self.awaiting_enter.as_ref().is_some_and(|keyed| !keyed())
    }
}

/// A prompt identity for native turn boundaries.
type PromptIdentity = (Option<String>, Option<String>);

fn prompt_identity_of(record: &AntigravityHookRecord) -> Option<PromptIdentity> {
    record.has_prompt_identity().then(|| {
        (
            record.last_user_input.clone().filter(|_| !record.truncated),
            record.last_user_input_sha256.clone(),
        )
    })
}

/// Both identities are known and name different inputs (digest when both carry one, otherwise
/// the text). Anything that cannot be told apart is the same input.
fn different_inputs(a: &PromptIdentity, b: &PromptIdentity) -> bool {
    match (&a.1, &b.1) {
        (Some(a), Some(b)) => a != b,
        _ => match (&a.0, &b.0) {
            (Some(a), Some(b)) => !exact_normalized_match(a, b),
            _ => false,
        },
    }
}

/// A fully-idle `stop` that names another input than the open turn's and than agy's latest
/// invocation: it was logged after the next turn's `PreInvocation` (separate hook processes
/// append out of order), so the turn that is open is still running.
fn stop_for_an_earlier_turn(
    stop: &AntigravityHookRecord,
    open: &AntigravityHookRecord,
    latest: Option<&PromptIdentity>,
) -> bool {
    let (Some(stop), Some(open)) = (prompt_identity_of(stop), prompt_identity_of(open)) else {
        return false;
    };
    different_inputs(&stop, &open) && latest.is_none_or(|latest| different_inputs(&stop, latest))
}

/// RAII guard keeping the hook forwarder at fast observation cadence while a queued
/// model switch waits for the session to settle idle.
pub(crate) struct ModelSwitchPollGuard<'a> {
    owner: &'a AntigravityTurnCompletion,
}

impl Drop for ModelSwitchPollGuard<'_> {
    fn drop(&mut self) {
        self.owner
            .model_switch_waiters
            .fetch_sub(1, Ordering::AcqRel);
    }
}

/// RAII ownership for one programmatic input awaiting its native `PreInvocation` receipt and
/// foreground `Stop` completion.
pub struct AntigravityAcceptedInputRegistration {
    remove_on_drop: bool,
    completion: Arc<AntigravityTurnCompletion>,
    id: u64,
    accepted: Arc<AtomicBool>,
    terminal: Arc<AtomicBool>,
}

impl AntigravityAcceptedInputRegistration {
    /// Exact caller-bound native receipt, visible before its asynchronous acceptance callback.
    /// A different input's submission generation cannot satisfy this probe.
    pub(crate) fn receipt_probe(&self) -> Arc<dyn Fn() -> bool + Send + Sync> {
        let completion = self.completion.clone();
        let accepted = self.accepted.clone();
        let id = self.id;
        let owner = completion.owner_id();
        Arc::new(move || {
            accepted.load(Ordering::SeqCst)
                || completion
                    .accepted_inputs
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|pending| {
                        pending.id == id
                            && pending.owner == owner
                            && (pending.receipt.is_some() || pending.transcript_credited)
                    })
        })
    }

    pub fn was_accepted(&self) -> bool {
        self.accepted.load(Ordering::SeqCst)
    }

    /// See [`AntigravityTurnCompletion::reserve_operator_retry`].
    pub(crate) fn reserve_operator_retry(&self, hold: Duration) {
        self.completion.reserve_operator_retry(hold);
    }

    /// Settlement for a natively queued input: resolves once agy's own receipt (hook or
    /// transcript) accepted it, or with outcome unknown once that can no longer happen (binding
    /// replaced, or the input left agy's queue without a receipt). Never bounded by a caller's
    /// completion timeout and never replayed. Take it before
    /// [`retain_after_queue_admission`](Self::retain_after_queue_admission).
    pub(crate) fn queued_settlement(&self) -> nexus_contracts::NativeQueueSettlement {
        let completion = self.completion.clone();
        let accepted = self.accepted.clone();
        let id = self.id;
        Box::pin(async move {
            loop {
                let changed = completion.notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if accepted.load(Ordering::SeqCst) {
                    return Ok(());
                }
                if !completion.is_current() {
                    return Err(nexus_pty::headed_delivery_uncertain_error(
                        "native binding was replaced while the input was queued; delivery outcome unknown",
                    ));
                }
                completion.sweep_retained_queue_receipts();
                let present = completion
                    .accepted_inputs
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|pending| pending.id == id);
                if !present {
                    return if accepted.load(Ordering::SeqCst) {
                        Ok(())
                    } else {
                        Err(nexus_pty::headed_delivery_uncertain_error(
                            "the queued input left agy's native queue without a receipt; delivery outcome unknown",
                        ))
                    };
                }
                tokio::select! {
                    () = &mut changed => {}
                    () = tokio::time::sleep(QUEUED_SETTLEMENT_RECHECK) => {}
                }
            }
        })
    }

    pub(crate) async fn wait_accepted(&self, timeout: Duration) -> Result<(), String> {
        tokio::time::timeout(timeout, async {
            loop {
                let changed = self.completion.notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if !self.completion.is_current() {
                    return Err("native binding was replaced".into());
                }
                if self.was_accepted() {
                    return Ok(());
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| "native input receipt timed out; submission outcome is unknown".to_string())?
    }

    pub async fn wait(&self, timeout: Duration) -> Result<(), String> {
        tokio::time::timeout(timeout, async {
            loop {
                let changed = self.completion.notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if !self.completion.is_current() {
                    return Err("native binding was replaced".into());
                }
                if self.was_accepted() && self.terminal.load(Ordering::SeqCst) {
                    return Ok(());
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| "native receipt/terminal completion timed out".to_string())?
    }
}

impl AntigravityAcceptedInputRegistration {
    /// Keep this input registered after its admission returned `NativeQueued`: agy holds it in
    /// its own queue and its receipt (hook or transcript) still settles it. Capacity was checked
    /// before the write. Returns `false` when agy already accepted it (nothing is retained; the
    /// registration is released as usual).
    pub(crate) fn retain_after_queue_admission(self) -> bool {
        self.retain_queued(false)
    }

    /// [`retain_after_queue_admission`](Self::retain_after_queue_admission) for bus input: it
    /// counts against the bus capacity, never an operator prompt's.
    pub(crate) fn retain_bus_after_queue_admission(self) -> bool {
        self.retain_queued(true)
    }

    fn retain_queued(mut self, bus: bool) -> bool {
        let queue_row = self.completion.stop_queue_admission_row(self.id);
        let retained = {
            // Acceptance stores its flag under this lock, so the check cannot race it.
            let mut inputs = self.completion.accepted_inputs.lock().unwrap();
            match inputs.iter_mut().find(|pending| pending.id == self.id) {
                Some(pending) if !self.accepted.load(Ordering::SeqCst) => {
                    pending.retained_after_queue_admission = true;
                    pending.bus_queue = bus;
                    pending.stop_queue_row = queue_row;
                    true
                }
                _ => false,
            }
        };
        if retained {
            self.remove_on_drop = false;
        }
        retained
    }
}

impl Drop for AntigravityAcceptedInputRegistration {
    fn drop(&mut self) {
        if self.remove_on_drop {
            self.completion.remove_accepted_input(self.id);
        }
    }
}

impl Default for AntigravityTurnCompletion {
    fn default() -> Self {
        Self::new(None, None)
    }
}

fn classify_adopted_hook(value: &Value, root: &str) -> Boundary {
    let record = nexus_harness_antigravity::native::transcript::parse_hook_record(value, 0);
    if !record.valid || record.conversation_id.as_deref() != Some(root) {
        return Boundary::Uncertain;
    }
    let prompt_identity = || {
        record
            .has_prompt_identity()
            .then(|| {
                if record.truncated {
                    record.last_user_input_sha256.clone()
                } else {
                    record
                        .last_user_input
                        .as_ref()
                        .map(|text| format!("{:x}", Sha256::digest(text.as_bytes())))
                }
            })
            .flatten()
    };
    match record.event.as_deref() {
        Some("PreInvocation") if record.is_turn_start() => match prompt_identity() {
            Some(prompt) => Boundary::Start(Some(prompt)),
            None => Boundary::Uncertain,
        },
        Some("Stop") if record.is_terminal_stop() => match prompt_identity() {
            Some(prompt) => Boundary::Stop(Some(prompt)),
            None => Boundary::Uncertain,
        },
        Some("Stop") if record.fully_idle == Some(false) => match prompt_identity() {
            Some(prompt) => Boundary::ForegroundStop(Some(prompt)),
            None => Boundary::Activity,
        },
        Some("PreInvocation") if record.invocation_num.is_some_and(|n| n > 0) => Boundary::Activity,
        Some("PreToolUse" | "PostToolUse" | "PostInvocation") => Boundary::Activity,
        Some("SessionStart") => Boundary::Resume,
        _ => Boundary::Uncertain,
    }
}

impl AntigravityTurnCompletion {
    pub fn new(native_session: Option<String>, hook_log: Option<PathBuf>) -> Self {
        let offset = hook_log
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(0, |m| m.len());
        Self {
            owner: uuid::Uuid::new_v4(),
            input_lane: Arc::new(tokio::sync::Mutex::new(())),
            raw_write_lane: Mutex::new(()),
            adopting: false,
            resume_root: None,
            hook_log: Mutex::new(hook_log),
            transcript_source: Mutex::new(None),
            transcript_row_fence: Mutex::new(RowIdentityFence::default()),
            activity: Mutex::new(AntigravityActivity {
                revision: 0,
                valid_owner: true,
                native_session,
                retired_roots: Vec::new(),
                auxiliary_roots: Vec::new(),
                last_stop_fully_idle: None,
                first_root_start: None,
                offset,
                unknown: true,
                ambiguous: false,
                open: None,
                last_invocation_prompt: None,
                adopted_idle: None,
                adopted_foreground_idle: None,
                degraded_compaction_reason: None,
                model_reporting_attached: false,
                model_reporting: None,
            }),
            generation: AtomicU64::new(0),
            notify: tokio::sync::Notify::new(),
            submission_generation: AtomicU64::new(0),
            submission_notify: tokio::sync::Notify::new(),
            receipt_poll_wake: tokio::sync::Notify::new(),
            model_switch_waiters: std::sync::atomic::AtomicUsize::new(0),
            fast_observation_until: Mutex::new(None),
            next_accepted_input_id: AtomicU64::new(0),
            accepted_inputs: Mutex::new(VecDeque::new()),
            operator_waiting: std::sync::atomic::AtomicUsize::new(0),
            operator_notify: tokio::sync::Notify::new(),
            question_probe: Mutex::new(None),
            queue_probe: Mutex::new(None),
            queue_screen_probe: Mutex::new(None),
            native_queue_tracking: Mutex::new(AntigravityNativeQueueTracking {
                auto_send_now_armed: true,
                ..Default::default()
            }),
            queue_state_publisher: Mutex::new(None),
            stop_queue_probe: Mutex::new(None),
            operator_retry_until: Mutex::new(None),
            bus_lane_putbacks: Arc::new(AtomicU64::new(0)),
            setup_kick: Mutex::new(None),
            subagents: Mutex::new(None),
            unsubmitted_paste: Mutex::new(UnsubmittedPasteTracker::default()),
            typed_inputs: Default::default(),
        }
    }

    /// Attach a setup-screen monitor kick notified whenever a `SessionStart` hook arrives.
    pub(crate) fn set_setup_kick(&self, kick: Arc<tokio::sync::Notify>) {
        *self.setup_kick.lock().unwrap() = Some(kick);
    }

    fn kick_setup_monitor(&self) {
        if let Some(kick) = self.setup_kick.lock().unwrap().clone() {
            kick.notify_one();
        }
    }

    pub(crate) fn for_resume(native_session: Option<String>, hook_log: Option<PathBuf>) -> Self {
        Self {
            resume_root: native_session.clone(),
            ..Self::new(native_session, hook_log)
        }
    }

    pub(crate) fn for_adoption(hook_log: Option<PathBuf>) -> Self {
        let mut instance = Self::new(None, hook_log);
        instance.adopting = true;
        instance.activity.lock().unwrap().unknown = true;
        instance
    }

    pub fn owner_id(&self) -> uuid::Uuid {
        self.owner
    }

    pub fn is_current(&self) -> bool {
        self.activity.lock().unwrap().valid_owner
    }

    pub(crate) async fn lock_input(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.input_lane.clone().lock_owned().await
    }

    /// See the `bus_lane_putbacks` field.
    pub(crate) fn bus_lane_putbacks(&self) -> Arc<AtomicU64> {
        self.bus_lane_putbacks.clone()
    }

    /// Operator input (Stop, send now, compact) takes the input lane ahead of bus input that
    /// has not pasted yet; a retried Lens prompt's reserved place is kept (see the Claude
    /// counterpart).
    pub(crate) async fn lock_operator_input(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_operator_lane(false).await
    }

    /// Stop captures the lane only when free; a held prompt must not delay its fenced key.
    pub(crate) fn try_lock_operator_input(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.input_lane.clone().try_lock_owned().ok()
    }

    /// A Lens prompt takes the input lane; a retried prompt's reserved place ends.
    pub(crate) async fn lock_operator_prompt_input(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_operator_lane(true).await
    }

    /// Hold operator priority ahead of bus deliveries without holding the input lane (for
    /// example while waiting on a queued model switch to settle). Decrements and wakes waiting
    /// bus deliveries on drop, including on timeout or cancellation.
    pub(crate) fn begin_operator_wait(&self) -> OperatorWaitTicket<'_> {
        self.operator_waiting.fetch_add(1, Ordering::SeqCst);
        OperatorWaitTicket(self)
    }

    async fn lock_operator_lane(&self, prompt: bool) -> tokio::sync::OwnedMutexGuard<()> {
        let ticket = self.begin_operator_wait();
        let lane = self.input_lane.clone().lock_owned().await;
        if prompt {
            self.operator_retry_until.lock().unwrap().take();
        }
        drop(ticket);
        lane
    }

    /// Keep the next operator prompt's place ahead of bus input for `hold` (a retried Lens
    /// prompt; see the Claude counterpart). Ends when a Lens prompt takes the lane; never
    /// shortened by a shorter hold.
    pub(crate) fn reserve_operator_retry(&self, hold: Duration) {
        crate::daemon::claude_native_forwarder::extend_reserve(&self.operator_retry_until, hold);
        self.operator_notify.notify_waiters();
    }

    fn operator_retry_remaining(&self) -> Option<Duration> {
        let mut reserved = self.operator_retry_until.lock().unwrap();
        let left = reserved
            .map(|until| until.saturating_duration_since(std::time::Instant::now()))
            .filter(|left| !left.is_zero());
        if left.is_none() {
            *reserved = None;
        }
        left
    }

    /// Bus input lane: yields to every waiting operator prompt (or a retried one's reserved
    /// place), before and after it acquires the lane. Never held while waiting for agy to
    /// become idle.
    pub(crate) async fn lock_bus_input(&self) -> tokio::sync::OwnedMutexGuard<()> {
        loop {
            loop {
                let released = self.operator_notify.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                let reserved = self.operator_retry_remaining();
                if self.operator_waiting.load(Ordering::SeqCst) == 0 && reserved.is_none() {
                    break;
                }
                match reserved {
                    Some(left) => {
                        tokio::select! {
                            () = released => {}
                            () = tokio::time::sleep(left) => {}
                        }
                    }
                    None => released.await,
                }
            }
            let lane = self.input_lane.clone().lock_owned().await;
            if !self.operator_waiting() {
                return lane;
            }
        }
    }

    pub(crate) fn set_question_probe(&self, probe: Arc<dyn Fn() -> bool + Send + Sync>) {
        *self.question_probe.lock().unwrap() = Some(probe);
    }

    /// agy is asking a question or permission for this session.
    pub(crate) fn question_open(&self) -> bool {
        let probe = self.question_probe.lock().unwrap().clone();
        probe.is_some_and(|probe| probe())
    }

    /// An operator prompt is waiting for the input lane and has not been written yet.
    pub(crate) fn operator_waiting(&self) -> bool {
        self.operator_waiting.load(Ordering::SeqCst) > 0
            || self.operator_retry_remaining().is_some()
    }

    pub(crate) fn set_queue_rows_probe(
        &self,
        probe: Arc<dyn Fn() -> Option<Vec<String>> + Send + Sync>,
    ) {
        *self.queue_probe.lock().unwrap() = Some(probe);
    }

    pub(crate) fn set_queue_screen_probe(
        &self,
        probe: Arc<
            dyn Fn() -> Option<nexus_harness_antigravity::native::input_queue::NativeQueueScreenState>
                + Send
                + Sync,
        >,
    ) {
        *self.queue_screen_probe.lock().unwrap() = Some(probe);
    }

    pub(crate) fn set_queue_state_publisher(&self, publisher: GatewayStreamPublisher) {
        *self.queue_state_publisher.lock().unwrap() = Some(publisher);
    }

    /// Wake the forwarder promptly so a fresh `queue.state` frame is pushed to Gateway/Lens.
    pub(crate) fn notify_queue_state_changed(&self) {
        {
            let mut tracking = self.native_queue_tracking.lock().unwrap();
            tracking.revision = tracking.revision.saturating_add(1);
        }
        self.receipt_poll_wake.notify_one();
    }

    fn native_queue_screen_state(
        &self,
    ) -> Option<nexus_harness_antigravity::native::input_queue::NativeQueueScreenState> {
        if let Some(probe) = self.queue_screen_probe.lock().unwrap().clone() {
            return probe();
        }
        // Fallback for unit tests that only installed `set_queue_rows_probe`.
        self.native_queue_rows().map(|rows| {
            let count = rows.len();
            nexus_harness_antigravity::native::input_queue::NativeQueueScreenState {
                entries: rows
                    .into_iter()
                    .enumerate()
                    .map(|(idx, preview)| nexus_harness_antigravity::native::input_queue::QueueEntry {
                        preview,
                        truncated: false,
                        send_now: idx + 1 == count,
                    })
                    .collect(),
                sending: false,
            }
        })
    }

    pub(crate) fn set_stop_queue_probe(
        &self,
        probe: Arc<dyn Fn() -> Option<QueueEntry> + Send + Sync>,
    ) {
        *self.stop_queue_probe.lock().unwrap() = Some(probe);
    }

    fn native_queue_rows(&self) -> Option<Vec<String>> {
        if let Some(probe) = self.queue_probe.lock().unwrap().clone() {
            return probe();
        }
        self.queue_screen_probe
            .lock()
            .unwrap()
            .clone()
            .and_then(|probe| probe())
            .map(|state| state.entries.into_iter().map(|entry| entry.preview).collect())
    }

    /// Total logical messages currently waiting in agy's native TUI queue tray (counting each
    /// coalesced bus batch by its message count, each operator prompt as 1, and any extra visible
    /// TUI rows typed directly in the terminal).
    pub(crate) fn tray_waiting_message_count(&self) -> usize {
        let observed = self.observe_native_queue("");
        if observed.tray_observable {
            return observed.tray_message_count as usize;
        }
        self.accepted_inputs
            .lock()
            .unwrap()
            .iter()
            .filter(|pending| {
                pending.owner == self.owner
                    && pending.retained_after_queue_admission
                    && !pending.accepted.load(Ordering::SeqCst)
            })
            .map(pending_message_count)
            .sum()
    }

    /// Whether Nexus should automatically press `Alt+M` right now (tray at or above threshold,
    /// not already actively `Sending to agent...`, and not within cooldown of a prior auto-press).
    pub(crate) fn should_auto_send_now(&self) -> bool {
        if !self.is_current() {
            return false;
        }
        let waiting = self.tray_waiting_message_count();
        let screen = self.native_queue_screen_state();
        let sending = screen.as_ref().is_some_and(|s| s.sending);
        let mut tracking = self.native_queue_tracking.lock().unwrap();
        if waiting < ANTIGRAVITY_AUTO_SEND_NOW_THRESHOLD {
            tracking.auto_send_now_armed = true;
            return false;
        }
        if sending {
            tracking.auto_send_now_armed = false;
            return false;
        }
        if !tracking.auto_send_now_armed {
            if tracking
                .last_auto_send_now_at
                .is_some_and(|at| at.elapsed() < AUTO_SEND_NOW_COOLDOWN)
            {
                return false;
            }
        }
        true
    }

    /// Record a completed `Alt+M` send-now press (manual or automatic at 10 waiting).
    pub(crate) fn record_send_now(
        &self,
        trigger: nexus_contracts::NativeQueueSendNowTrigger,
        tray_count: u32,
        message_count: u32,
    ) -> nexus_contracts::NativeQueueSendNowEvent {
        let mut tracking = self.native_queue_tracking.lock().unwrap();
        tracking.next_send_now_seq = tracking.next_send_now_seq.saturating_add(1);
        tracking.revision = tracking.revision.saturating_add(1);
        if trigger == nexus_contracts::NativeQueueSendNowTrigger::AutoThreshold {
            tracking.last_auto_send_now_at = Some(std::time::Instant::now());
            tracking.auto_send_now_armed = false;
        }
        let event = nexus_contracts::NativeQueueSendNowEvent {
            seq: tracking.next_send_now_seq,
            trigger,
            tray_count,
            message_count,
            triggered_at: nexus_common::now(),
        };
        tracking.last_send_now = Some(event.clone());
        drop(tracking);
        self.receipt_poll_wake.notify_one();
        event
    }

    /// Build the live TUI tray + send-now snapshot (before store overflow/command enrichment).
    pub(crate) fn observe_native_queue(
        &self,
        session_id: &str,
    ) -> nexus_contracts::NativeQueueState {
        use nexus_contracts::{NativeQueueItemOrigin, NativeQueueState, NativeQueueTrayItem};
        use nexus_harness_antigravity::native::input_queue::queue_entry_shows_with_kind;

        self.sweep_retained_queue_receipts();
        let screen = self.native_queue_screen_state();
        let tray_observable = screen.is_some();
        let (entries, sending) = match screen {
            Some(s) => (s.entries, s.sending),
            None => (Vec::new(), false),
        };
        let send_now_available = !sending && entries.iter().any(|entry| entry.send_now);

        struct TrackedCandidate {
            text: String,
            kind: InputReceiptKind,
            bus: bool,
            message_count: u32,
            message_ids: Vec<String>,
            used: bool,
        }
        let mut candidates: Vec<TrackedCandidate> = {
            let inputs = self.accepted_inputs.lock().unwrap();
            inputs
                .iter()
                .filter(|pending| {
                    pending.owner == self.owner
                        && pending.retained_after_queue_admission
                        && !pending.accepted.load(Ordering::SeqCst)
                })
                .map(|pending| {
                    let message_ids = match &pending.receipt_kind {
                        InputReceiptKind::BusEnvelope { expected_ids } => expected_ids.clone(),
                        InputReceiptKind::ExactPrompt => Vec::new(),
                    };
                    TrackedCandidate {
                        text: pending.text.clone(),
                        kind: pending.receipt_kind.clone(),
                        bus: pending.bus_queue,
                        message_count: pending_message_count(pending) as u32,
                        message_ids,
                        used: false,
                    }
                })
                .collect()
        };

        let mut tray = Vec::with_capacity(entries.len());
        for (idx, entry) in entries.into_iter().enumerate() {
            let matched_idx = candidates
                .iter()
                .position(|c| !c.used && queue_entry_shows_with_kind(&entry, &c.text, &c.kind))
                .or_else(|| {
                    candidates.iter().position(|c| {
                        !c.used && queue_preview_prefix(&c.text, &entry.preview).is_some()
                    })
                });
            let (origin, message_count, message_ids) = if let Some(pos) = matched_idx {
                let cand = &mut candidates[pos];
                cand.used = true;
                let origin = if cand.bus {
                    NativeQueueItemOrigin::Bus
                } else {
                    NativeQueueItemOrigin::Operator
                };
                (origin, cand.message_count.max(1), cand.message_ids.clone())
            } else {
                let mut ids: Vec<String> = record_ids(&entry.preview)
                    .into_iter()
                    .map(|id| match id {
                        nexus_common::input_receipt::InputId::Bus(raw) => raw.to_string(),
                    })
                    .collect();
                ids.sort();
                if !ids.is_empty() || entry.preview.trim_start().starts_with("<nexus") {
                    (
                        NativeQueueItemOrigin::Bus,
                        (ids.len().max(1)) as u32,
                        ids,
                    )
                } else {
                    (NativeQueueItemOrigin::Terminal, 1, Vec::new())
                }
            };
            tray.push(NativeQueueTrayItem {
                index: idx as u32,
                preview: entry.preview,
                truncated: entry.truncated,
                send_now: entry.send_now,
                origin,
                message_count,
                message_ids,
                command_id: None,
                client_message_id: None,
            });
        }
        let tray_count = tray.len() as u32;
        let tray_message_count: u32 = tray.iter().map(|item| item.message_count).sum();
        let (revision, last_send_now) = {
            let mut tracking = self.native_queue_tracking.lock().unwrap();
            if tray_message_count < ANTIGRAVITY_AUTO_SEND_NOW_THRESHOLD as u32 && !sending {
                tracking.auto_send_now_armed = true;
            }
            (tracking.revision, tracking.last_send_now.clone())
        };
        NativeQueueState {
            session_id: session_id.to_string(),
            owner: self.is_current().then(|| self.owner.to_string()),
            revision,
            tray_observable,
            tray_count,
            tray_message_count,
            tray_capacity: MAX_RETAINED_NATIVE_QUEUE_INPUTS as u32,
            auto_send_now_threshold: ANTIGRAVITY_AUTO_SEND_NOW_THRESHOLD as u32,
            send_now_available,
            sending,
            tray,
            overflow_count: 0,
            overflow: Vec::new(),
            last_send_now,
        }
    }

    /// Re-read live tray + Nexus overflow state and publish `queue.state` when anything changed.
    pub(crate) async fn publish_native_queue_if_changed(
        &self,
        store: &Store,
        session: &SessionId,
    ) {
        let Some(publisher) = self.queue_state_publisher.lock().unwrap().clone() else {
            return;
        };
        if !self.is_current() {
            return;
        }
        let base = self.observe_native_queue(&session.0);
        let mut state = enrich_native_queue_state(store, session, base, None).await;
        if !self.is_current() {
            return;
        }
        let fp = NativeQueueFingerprint {
            tray_observable: state.tray_observable,
            sending: state.sending,
            send_now_available: state.send_now_available,
            tray: state
                .tray
                .iter()
                .map(|item| {
                    (
                        item.preview.clone(),
                        item.truncated,
                        item.send_now,
                        item.origin,
                        item.message_count,
                        item.message_ids.clone(),
                    )
                })
                .collect(),
            overflow_ids: state.overflow.iter().map(|item| item.id.clone()).collect(),
            last_send_now_seq: state.last_send_now.as_ref().map(|e| e.seq),
        };
        let revision = {
            let mut tracking = self.native_queue_tracking.lock().unwrap();
            if tracking.last_published_fingerprint.as_ref() == Some(&fp) {
                return;
            }
            tracking.revision = tracking.revision.saturating_add(1);
            tracking.last_published_fingerprint = Some(fp);
            tracking.revision
        };
        state.revision = revision;
        publisher.publish_native_queue_state(&session.0, state);
    }

    pub(crate) fn has_unique_queue_prefix(&self, written: &str, prefix: &str) -> bool {
        let inputs = self.accepted_inputs.lock().unwrap();
        let pending = inputs.iter().filter(|pending| {
            pending.owner == self.owner
                && pending.receipt.is_none()
                && !pending.accepting
                && !pending.accepted.load(Ordering::SeqCst)
                && !pending.transcript_credited
        });
        unique_queue_prefix(
            written,
            prefix,
            pending.map(|pending| pending.text.as_str()),
        )
    }

    fn stop_queue_admission_row(&self, id: u64) -> Option<QueueEntry> {
        let (text, kind, keyed) = {
            let inputs = self.accepted_inputs.lock().unwrap();
            let mut unresolved = inputs.iter().filter(|pending| {
                pending.receipt.is_none()
                    && !pending.accepting
                    && !pending.transcript_credited
                    && !pending.accepted.load(Ordering::SeqCst)
            });
            let pending = unresolved.next()?;
            if unresolved.next().is_some() || pending.id != id || !pending.stop_queue_entered {
                return None;
            }
            (
                pending.text.clone(),
                pending.receipt_kind.clone(),
                pending.stop_queue_keyed.clone()?,
            )
        };
        if keyed() {
            return None;
        }
        // Probe outside accepted_inputs: the production callback reads the terminal screen.
        let probe = self.stop_queue_probe.lock().unwrap().clone()?;
        let row = probe()?;
        (queue_entry_shows_with_kind(&row, &text, &kind)
            || queue_preview_prefix(&text, &row.preview).is_some())
        .then_some(row)
    }

    /// Capture one unchanged receipt-bound native queue admission in the pinned conversation.
    /// The queue policy preserves the binding's truncated multiline preview metadata.
    pub(crate) fn capture_stop_queue_input(
        &self,
        row: &QueueEntry,
    ) -> Option<AntigravityStopQueueInput> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner || state.unknown || state.ambiguous || state.open.is_none() {
            return None;
        }
        let native_session = state.native_session.clone()?;
        let inputs = self.accepted_inputs.lock().unwrap();
        let mut candidates = inputs.iter().filter(|pending| {
            pending.receipt.is_none()
                && !pending.accepting
                && !pending.accepted.load(Ordering::SeqCst)
                && !pending.transcript_credited
        });
        let pending = candidates.next()?;
        if candidates.next().is_some()
            || pending.owner != self.owner
            || !pending.retained_after_queue_admission
            || pending.stop_release_attempted
            || !pending
                .stop_queue_keyed
                .as_ref()
                .is_some_and(|keyed| !keyed())
            || pending.stop_queue_row.as_ref() != Some(row)
        {
            return None;
        }
        Some(AntigravityStopQueueInput {
            id: pending.id,
            owner: self.owner,
            native_session,
            revision: state.revision,
            terminal_generation: self.snapshot(),
            submission_generation: self.submission_snapshot(),
            invocation_prompt: state.last_invocation_prompt.clone(),
            text: pending.text.clone(),
        })
    }

    pub(crate) fn stop_queue_input_pending(&self, captured: &AntigravityStopQueueInput) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner
            && !state.unknown
            && !state.ambiguous
            && captured.owner == self.owner
            && state.native_session.as_deref() == Some(captured.native_session.as_str())
            && state.last_invocation_prompt == captured.invocation_prompt
            && self.submission_snapshot() == captured.submission_generation
            && self.accepted_inputs.lock().unwrap().iter().any(|pending| {
                pending.id == captured.id
                    && pending.owner == captured.owner
                    && pending.text == captured.text
                    && pending.retained_after_queue_admission
                    && !pending.stop_release_attempted
                    && pending.receipt.is_none()
                    && !pending.accepting
                    && !pending.transcript_credited
                    && !pending.accepted.load(Ordering::SeqCst)
            })
    }

    /// Admission remains under native fact exclusion until the captured queue key is enqueued.
    /// A matched root Stop must be newer, with no successor or intervening queue consumption.
    pub(crate) fn with_stopped_queue_input<T>(
        &self,
        captured: &AntigravityStopQueueInput,
        write: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner
            || state.unknown
            || state.ambiguous
            || state.open.is_some()
            || captured.owner != self.owner
            || state.native_session.as_deref() != Some(captured.native_session.as_str())
            || state.last_invocation_prompt != captured.invocation_prompt
            || state.revision <= captured.revision
            || self.snapshot() <= captured.terminal_generation
            || self.submission_snapshot() != captured.submission_generation
        {
            return None;
        }
        let mut inputs = self.accepted_inputs.lock().unwrap();
        if inputs
            .iter()
            .filter(|pending| {
                pending.text == captured.text
                    && pending.receipt.is_none()
                    && !pending.accepting
                    && !pending.transcript_credited
                    && !pending.accepted.load(Ordering::SeqCst)
            })
            .count()
            != 1
        {
            return None;
        }
        let pending = inputs.iter_mut().find(|pending| {
            pending.id == captured.id
                && pending.owner == captured.owner
                && pending.text == captured.text
                && pending.retained_after_queue_admission
                && !pending.stop_release_attempted
                && pending.receipt.is_none()
                && !pending.accepting
                && !pending.transcript_credited
                && !pending.accepted.load(Ordering::SeqCst)
        })?;
        let written = write()?;
        pending.stop_release_attempted = true;
        Some(written)
    }

    /// Drop retained queue receipts whose input can no longer be in agy's native queue: no queue
    /// row is visible and no turn is open, for [`RETAINED_QUEUE_ORPHAN_GRACE`]. An input agy has
    /// already given a receipt (awaiting its acceptance callback) is never dropped. Their
    /// settlements resolve as outcome unknown, never replayed. Returns whether any was dropped.
    pub(crate) fn sweep_retained_queue_receipts(&self) -> bool {
        // Known idle: the short grace. An unknown or adopted turn may still hold the queue.
        // Unknown or busy, the grace is far longer: see [`RETAINED_QUEUE_UNKNOWN_TURN_GRACE`].
        // No time counts while a question or permission is open or the composer and its queue
        // cannot be read: the input may still be queued behind it.
        let rows = if self.question_open() {
            None
        } else {
            self.native_queue_rows()
        };
        let queue_keeps = |kind: &InputReceiptKind, text: &str| {
            rows.as_ref().is_none_or(|rows| match kind {
                InputReceiptKind::BusEnvelope { expected_ids } if !expected_ids.is_empty() => {
                    // Keep an admitted receipt while its preview may still be present. A
                    // subsequent registration with the same prefix can make the row ambiguous.
                    rows.iter().any(|row| {
                        queue_carries_expected_ids(expected_ids, row)
                            || queue_preview_prefix(text, row).is_some()
                    })
                }
                InputReceiptKind::BusEnvelope { .. } | InputReceiptKind::ExactPrompt => {
                    !rows.is_empty()
                }
            })
        };
        let grace = if self.bus_idle() {
            RETAINED_QUEUE_ORPHAN_GRACE
        } else {
            RETAINED_QUEUE_UNKNOWN_TURN_GRACE
        };
        let now = std::time::Instant::now();
        let removed = {
            let mut inputs = self.accepted_inputs.lock().unwrap();
            let before = inputs.len();
            inputs.retain_mut(|pending| {
                if pending.owner != self.owner
                    || !pending.retained_after_queue_admission
                    || pending.accepting
                    || pending.accepted.load(Ordering::SeqCst)
                    || pending.receipt.is_some()
                    || pending.transcript_credited
                {
                    return true;
                }
                if queue_keeps(&pending.receipt_kind, &pending.text) {
                    pending.orphan_since = None;
                    return true;
                }
                let since = *pending.orphan_since.get_or_insert(now);
                now.duration_since(since) < grace
            });
            inputs.len() < before
        };
        if removed {
            self.notify.notify_waiters();
        }
        removed
    }

    /// Check before any native write while holding the input lane used for queue admission.
    /// The cap counts only while agy shows a native queue row (or the screen is unknown):
    /// receipts for inputs no longer queued expire instead of refusing every later prompt.
    /// Operator prompts count only operator receipts: bus backlog never refuses a Lens prompt.
    pub(crate) fn native_queue_is_full(&self) -> bool {
        self.queue_capacity_reached(false)
    }

    /// The bus input's own capacity ([`native_queue_is_full`](Self::native_queue_is_full)).
    pub(crate) fn bus_native_queue_is_full(&self) -> bool {
        self.queue_capacity_reached(true)
    }

    fn queue_capacity_reached(&self, bus: bool) -> bool {
        self.sweep_retained_queue_receipts();
        if self.native_queue_rows().is_some_and(|rows| rows.is_empty()) {
            return false;
        }
        self.accepted_inputs
            .lock()
            .unwrap()
            .iter()
            .filter(|pending| {
                pending.owner == self.owner
                    && pending.retained_after_queue_admission
                    && pending.bus_queue == bus
                    && !pending.accepted.load(Ordering::SeqCst)
            })
            .count()
            >= MAX_RETAINED_NATIVE_QUEUE_INPUTS
    }

    pub(super) fn model_binding(&self) -> Option<String> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner || state.ambiguous {
            return None;
        }
        state.native_session.clone()
    }

    pub fn has_open_turn(&self) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner && state.open.is_some()
    }

    /// First degraded oversized-hook compaction reason observed on this native binding, if any
    /// (for example `"no_helper"` or `"capture_ceiling_exceeded"`).
    pub fn degraded_compaction_reason(&self) -> Option<String> {
        let state = self.activity.lock().unwrap();
        state
            .valid_owner
            .then(|| state.degraded_compaction_reason.clone())
            .flatten()
    }

    pub fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        use nexus_contracts::{TurnObservation, TurnObservationStamp, TurnState};
        let state = self.activity.lock().unwrap();
        let adopted_proof_stale = state
            .adopted_idle
            .as_ref()
            .or(state.adopted_foreground_idle.as_ref())
            .is_some_and(|proof| !proof.is_current());
        TurnObservation {
            state: if !state.valid_owner {
                TurnState::Unavailable
            } else if state.unknown || adopted_proof_stale {
                TurnState::Unknown
            } else if state.open.is_some() {
                TurnState::NativeOpen
            } else {
                TurnState::VerifiedIdle
            },
            stamp: Some(TurnObservationStamp {
                owner: self.owner.to_string(),
                revision: state.revision,
            }),
            ..Default::default()
        }
    }

    pub fn attach_subagent_registry(
        &self,
        runtime_id: impl Into<String>,
        agent_id: Option<String>,
        registry: Arc<RuntimeSubagentRegistry>,
    ) {
        let runtime_id = runtime_id.into();
        if let Some(aid) = agent_id.as_deref() {
            registry.bind_agent(&runtime_id, aid);
        }
        *self.subagents.lock().unwrap() = Some(AntigravitySubagentTracker {
            runtime_id,
            agent_id,
            sink: HarnessSubagentSink::antigravity(registry),
        });
    }

    pub fn clear_tracked_subagents(&self) {
        if let Some(tracker) = self.subagents.lock().unwrap().clone() {
            tracker.sink.clear_all(&tracker.runtime_id);
        }
    }

    pub fn invalidate(&self) {
        let _raw_write = self.raw_write_lane.lock().unwrap();
        let mut state = self.activity.lock().unwrap();
        if state.valid_owner {
            state.valid_owner = false;
            state.revision += 1;
        }
        state.model_reporting.take();
        drop(state);
        self.clear_tracked_subagents();
        self.notify.notify_waiters();
        self.submission_notify.notify_waiters();
        self.receipt_poll_wake.notify_waiters();
    }

    pub(crate) fn attach_resume_identity(&self, native_session: Option<String>) {
        let mut state = self.activity.lock().unwrap();
        if self.adopting && state.valid_owner && state.native_session.is_none() {
            state.revision += u64::from(native_session.is_some());
            state.native_session = native_session;
        }
    }

    /// Use the completed baseline of the pane this binding adopted for bus admission only.
    /// Historical events must not signal live completion or authorize model changes.
    pub(crate) fn seed_adopted_idle(&self, path: &Path) {
        self.capture_adopted_idle(path, None);
    }

    fn capture_adopted_idle(&self, path: &Path, observed_len: Option<u64>) {
        let (root, revision, len) = {
            let state = self.activity.lock().unwrap();
            let Some(root) = state.native_session.as_ref() else {
                return;
            };
            if (!self.adopting && self.resume_root.as_ref() != Some(root))
                || !state.valid_owner
                || !state.unknown
                || state.open.is_some()
                || state.ambiguous
            {
                return;
            }
            (
                root.clone(),
                state.revision,
                observed_len.unwrap_or(state.offset),
            )
        };
        let Some(tail) =
            AdoptedTurnTail::capture(path, len, |event| classify_adopted_hook(event, &root))
        else {
            return;
        };
        match tail {
            AdoptedTurnTail::Idle(proof) => {
                let mut changed = false;
                {
                    let mut state = self.activity.lock().unwrap();
                    if state.valid_owner
                        && state.revision == revision
                        && self.hook_log.lock().unwrap().as_deref() == Some(path)
                        && proof.is_current()
                    {
                        state.adopted_idle = Some(proof);
                        state.adopted_foreground_idle = None;
                        state.open = None;
                        state.last_stop_fully_idle = Some(true);
                        state.unknown = false;
                        state.ambiguous = false;
                        changed = true;
                    }
                }
                if changed {
                    self.notify.notify_waiters();
                }
            }
            AdoptedTurnTail::ForegroundIdle(proof) => {
                let mut changed = false;
                {
                    let mut state = self.activity.lock().unwrap();
                    if state.valid_owner
                        && state.revision == revision
                        && self.hook_log.lock().unwrap().as_deref() == Some(path)
                        && proof.is_current()
                    {
                        state.adopted_idle = None;
                        state.adopted_foreground_idle = Some(proof);
                        state.open = None;
                        state.last_stop_fully_idle = Some(false);
                        state.unknown = false;
                        state.ambiguous = false;
                        changed = true;
                    }
                }
                if changed {
                    self.notify.notify_waiters();
                }
            }
            AdoptedTurnTail::Open {
                record,
                end_offset,
                proof,
            } => {
                // Only live adoption of an already-running pane may reconstruct an open turn
                // from historical hooks. A freshly spawned `--resume` incarnation starts after
                // the previous process exited and must never inherit a killed turn as live.
                if !self.adopting {
                    return;
                }
                let parsed = nexus_harness_antigravity::native::transcript::parse_hook_record(
                    &record, end_offset,
                );
                if !parsed.valid
                    || !parsed.is_turn_start()
                    || parsed.conversation_id.as_deref() != Some(root.as_str())
                {
                    return;
                }
                let mut state = self.activity.lock().unwrap();
                if state.valid_owner
                    && state.revision == revision
                    && self.hook_log.lock().unwrap().as_deref() == Some(path)
                    && proof.is_current()
                {
                    state.adopted_idle = None;
                    state.adopted_foreground_idle = None;
                    if parsed.has_prompt_identity() {
                        state.last_invocation_prompt = Some((
                            parsed.last_user_input.clone(),
                            parsed.last_user_input_sha256.clone(),
                        ));
                    }
                    state.open = Some(parsed);
                    state.last_stop_fully_idle = None;
                    state.unknown = false;
                    state.ambiguous = false;
                }
            }
        }
    }

    pub(super) fn bus_idle(&self) -> bool {
        let state = self.activity.lock().unwrap();
        let adopted_idle_current = state
            .adopted_idle
            .as_ref()
            .is_some_and(AdoptedIdleProof::is_current);
        let adopted_proof_stale = state
            .adopted_idle
            .as_ref()
            .is_some_and(|proof| !proof.is_current());
        // Foreground-only Stop (`fullyIdle: false`) clears foreground turn state while keeping
        // bus admission deferred until background tasks finish.
        let foreground_only_adopted = state.adopted_foreground_idle.is_some();
        state.valid_owner
            && state.open.is_none()
            && !state.ambiguous
            && !foreground_only_adopted
            && !adopted_proof_stale
            && (!state.unknown || adopted_idle_current)
    }

    pub(crate) fn attach_hook_source(&self, path: PathBuf) {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let mut source = self.hook_log.lock().unwrap();
        if source.as_ref() != Some(&path) {
            state.adopted_idle = None;
            state.adopted_foreground_idle = None;
            state.revision += 1;
            state.offset =
                std::fs::metadata(&path).map_or(state.offset, |m| m.len().max(state.offset));
            *source = Some(path);
        }
    }

    pub(crate) fn attach_model_reporting(
        &self,
        reporting: nexus_agent::adapter::NativeModelReporting,
        source: AntigravityModelSource,
    ) -> bool {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner
            || state.model_reporting_attached
            || !reporting
                .sink()
                .accepts_profile(reporting.profile().identity())
        {
            return false;
        }
        state.model_reporting_attached = true;
        state.model_reporting = Some(AntigravityModelReporter {
            reporting,
            offset: 0,
            source: None,
            pending: Some(source),
            messages: HashSet::new(),
            message_bytes: 0,
            usage_messages: HashSet::new(),
            usage_message_bytes: 0,
            last_statusline_observed_at: None,
        });
        self.resolve_ready_model_source(&mut state);
        true
    }

    pub(crate) async fn capture_stored_model_source(
        &self,
        store: &Store,
        runtime: &SessionId,
        paths: &AntigravityNativeBridgePaths,
    ) -> Result<AntigravityModelSource, NexusError> {
        let native = AntigravityRuntimeStateRepo::new(store)
            .find_by_runtime_id(runtime)
            .await?;
        let stored = native.as_ref().and_then(|state| {
            state
                .antigravity_session_id
                .as_deref()
                .zip(state.transcript_path.as_deref())
                .filter(|(_, p)| p.exists())
        });
        let (root, offset) = {
            let state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return Err(NexusError::Internal(
                    "captured native owner was replaced".into(),
                ));
            }
            (state.native_session.clone(), state.offset)
        };
        let hook_log_path = paths.hook_log_path.clone();
        let root_clone = root.clone();
        let stored_owned = stored.map(|(r, p)| (r.to_string(), p.to_path_buf()));
        let stored_for_blocking = stored_owned.clone();
        let selected = tokio::task::spawn_blocking(move || {
            capture_response_source(
                &hook_log_path,
                offset,
                root_clone.as_deref(),
                stored_for_blocking
                    .as_ref()
                    .map(|(r, p)| (r.as_str(), p.as_path())),
            )
        })
        .await
        .map_err(|error| {
            NexusError::Internal(format!("capture response source task failed: {error}"))
        })?
        .map_err(|error| {
            NexusError::Internal(format!("capture Antigravity response source: {error}"))
        })?;
        Ok(match selected {
            Some(source) => AntigravityModelSource::Ready(source),
            None => AntigravityModelSource::Pending {
                hook_path: paths.hook_log_path.clone(),
                after_offset: offset,
                root,
                stored: stored_owned,
            },
        })
    }

    pub(crate) fn close_model_reporting(&self) {
        let mut state = self.activity.lock().unwrap();
        state.model_reporting.take();
    }

    pub(crate) fn has_live_model_reporting(&self) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner
            && state.model_reporting.as_ref().is_some_and(|reporter| {
                reporter
                    .reporting
                    .sink()
                    .accepts_profile(reporter.reporting.profile().identity())
            })
    }

    pub(crate) fn prepare_model_reporting_reattach(&self) -> bool {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return false;
        }
        let still_live = state.model_reporting.as_ref().is_some_and(|reporter| {
            reporter
                .reporting
                .sink()
                .accepts_profile(reporter.reporting.profile().identity())
        });
        if still_live {
            return false;
        }
        state.model_reporting.take();
        state.model_reporting_attached = false;
        true
    }

    fn resolve_ready_model_source(&self, state: &mut AntigravityActivity) {
        let Some(reporter) = state.model_reporting.as_mut() else {
            return;
        };
        if !matches!(reporter.pending, Some(AntigravityModelSource::Ready(_))) {
            return;
        }
        let Some(AntigravityModelSource::Ready(source)) = reporter.pending.take() else {
            return;
        };
        if !reporter
            .reporting
            .sink()
            .accepts_profile(reporter.reporting.profile().identity())
        {
            state.model_reporting.take();
            return;
        }
        Self::publish_discovered_model_source(state, source);
    }

    fn publish_discovered_model_source(
        state: &mut AntigravityActivity,
        source: CapturedAntigravityResponseSource,
    ) {
        let Some(reporter) = state.model_reporting.as_mut() else {
            return;
        };
        if state
            .native_session
            .as_deref()
            .is_none_or(|root| root == source.root())
            && reporter.reporting.sink().bind_native_root(source.root())
        {
            if state.native_session.is_none() {
                state.native_session = Some(source.root().into());
                state.revision += 1;
            }
            let checkpoint = source.into_checkpoint();
            reporter.offset = checkpoint.byte_floor();
            reporter.source = Some(checkpoint);
            reporter.pending = None;
        } else {
            state.model_reporting.take();
        }
    }

    /// Resolve a deferred `Pending` model source off the activity mutex via `spawn_blocking`,
    /// publishing the discovered checkpoint only if this owner is still current and still pending.
    pub(crate) async fn resolve_pending_model_source_off_mutex(&self, brain_root: Option<&Path>) {
        let pending_params = {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return;
            }
            self.resolve_ready_model_source(&mut state);
            let Some(reporter) = state.model_reporting.as_mut() else {
                return;
            };
            if reporter.source.is_some() {
                return;
            }
            if !reporter
                .reporting
                .sink()
                .accepts_profile(reporter.reporting.profile().identity())
            {
                state.model_reporting.take();
                return;
            }
            match reporter.pending.as_ref() {
                Some(AntigravityModelSource::Pending {
                    hook_path,
                    after_offset,
                    root,
                    stored,
                }) => Some((
                    hook_path.clone(),
                    *after_offset,
                    root.clone(),
                    stored.clone(),
                )),
                _ => None,
            }
        };

        let Some((hook_path, after_offset, root, stored)) = pending_params else {
            return;
        };
        let brain_root_owned = brain_root.map(Path::to_path_buf);
        let result = tokio::task::spawn_blocking(move || {
            let stored_ref = stored.as_ref().map(|(r, p)| (r.as_str(), p.as_path()));
            match brain_root_owned.as_deref() {
                Some(brain) => capture_response_source_in_brain_root(
                    &hook_path,
                    after_offset,
                    root.as_deref(),
                    stored_ref,
                    Some(brain),
                ),
                None => {
                    capture_response_source(&hook_path, after_offset, root.as_deref(), stored_ref)
                }
            }
        })
        .await;

        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let Some(reporter) = state.model_reporting.as_mut() else {
            return;
        };
        if reporter.source.is_some()
            || !matches!(
                reporter.pending,
                Some(AntigravityModelSource::Pending { .. })
            )
        {
            return;
        }
        if !reporter
            .reporting
            .sink()
            .accepts_profile(reporter.reporting.profile().identity())
        {
            state.model_reporting.take();
            return;
        }
        match result {
            Ok(Ok(None)) => {}
            Ok(Ok(Some(source))) => Self::publish_discovered_model_source(&mut state, source),
            Ok(Err(_)) | Err(_) => {
                state.model_reporting.take();
            }
        }
    }

    pub async fn wait_for_idle(&self) {
        loop {
            let changed = self.notify.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.has_open_turn() {
                return;
            }
            changed.await;
        }
    }

    pub fn snapshot(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    pub fn signal(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Event-driven wakeup notified when native turn state settles to idle or binding invalidates.
    pub(crate) fn turn_notify(&self) -> &tokio::sync::Notify {
        &self.notify
    }

    pub async fn wait_after(&self, observed: u64, timeout: Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.is_current() {
                return Err("native binding was replaced".into());
            }
            if self.snapshot() > observed {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err("Antigravity native turn completion timed out".to_string());
            }
            tokio::time::timeout(remaining, notified)
                .await
                .map_err(|_| "Antigravity native turn completion timed out".to_string())?;
        }
    }

    pub fn submission_snapshot(&self) -> u64 {
        self.submission_generation.load(Ordering::SeqCst)
    }

    pub fn signal_submission(&self) {
        self.submission_generation.fetch_add(1, Ordering::SeqCst);
        self.submission_notify.notify_waiters();
    }

    pub(crate) fn submission_notify_handle(&self) -> &tokio::sync::Notify {
        &self.submission_notify
    }

    pub(crate) fn has_in_flight_receipt_wait(&self) -> bool {
        self.accepted_inputs.lock().unwrap().iter().any(|pending| {
            !pending.retained_after_queue_admission
                && !pending.awaits_our_enter()
                && !pending.accepted.load(Ordering::SeqCst)
                && !pending.terminal.load(Ordering::SeqCst)
        })
    }

    /// Wake the captured native observer after explicit Stop and poll briefly at receipt cadence.
    /// Neither requesting the burst nor its expiry changes native turn evidence.
    pub(crate) fn request_fast_observation_poll(&self) {
        if !self.is_current() {
            return;
        }
        let until = tokio::time::Instant::now() + FAST_OBSERVATION_WINDOW;
        let mut deadline = self.fast_observation_until.lock().unwrap();
        if deadline.is_none_or(|old| old < until) {
            *deadline = Some(until);
        }
        drop(deadline);
        // Retain a permit when the observer is between its pass and wait registration.
        self.receipt_poll_wake.notify_one();
    }

    fn fast_poll_active(&self) -> bool {
        self.fast_observation_until
            .lock()
            .unwrap()
            .is_some_and(|until| tokio::time::Instant::now() < until)
    }

    /// Keep the native hook forwarder polling at fast cadence while a queued model switch awaits
    /// turn completion or idle confirmation, waking the forwarder immediately.
    pub(crate) fn enter_model_switch_wait(&self) -> ModelSwitchPollGuard<'_> {
        self.model_switch_waiters.fetch_add(1, Ordering::AcqRel);
        self.receipt_poll_wake.notify_one();
        ModelSwitchPollGuard { owner: self }
    }

    fn should_poll_fast(&self) -> bool {
        self.fast_poll_active()
            || self.has_in_flight_receipt_wait()
            || self.model_switch_waiters.load(Ordering::Acquire) > 0
    }

    fn receipt_poll_wake(&self) -> &tokio::sync::Notify {
        &self.receipt_poll_wake
    }

    pub fn register_accepted_input(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> AntigravityAcceptedInputRegistration {
        self.register_accepted_input_with_kind(text, observer, InputReceiptKind::exact_prompt())
    }

    pub fn register_bus_accepted_input(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> AntigravityAcceptedInputRegistration {
        let text = text.into();
        let kind = InputReceiptKind::bus_from_envelope(&text);
        self.register_accepted_input_with_kind(text, observer, kind)
    }

    pub fn register_accepted_input_with_kind(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
        receipt_kind: InputReceiptKind,
    ) -> AntigravityAcceptedInputRegistration {
        let id = self.next_accepted_input_id.fetch_add(1, Ordering::SeqCst);
        let accepted = Arc::new(AtomicBool::new(false));
        let terminal = Arc::new(AtomicBool::new(false));
        let registered_at_ns = nexus_common::time::now_ns();
        let (transcript_after_offset, transcript_file_id) = {
            let source = self.transcript_source.lock().unwrap().clone();
            match source {
                Some((path, cached_id, cached_len)) => match std::fs::symlink_metadata(&path) {
                    Ok(meta) if meta.file_type().is_file() => {
                        (meta.len(), Some(file_identity(&meta)))
                    }
                    Ok(_) => (cached_len, cached_id),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (0, None),
                    Err(_) => (cached_len, cached_id),
                },
                None => (0, None),
            }
        };
        let state = self.activity.lock().unwrap();
        let after_offset = self
            .hook_log
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(state.offset, |m| m.len().max(state.offset));
        let mut inputs = self.accepted_inputs.lock().unwrap();
        prune_accepted_retention(&mut inputs);
        inputs.push_back(PendingAcceptedInput {
            id,
            text: text.into(),
            receipt_kind,
            observer,
            accepted: accepted.clone(),
            owner: self.owner,
            after_offset,
            transcript_after_offset,
            transcript_file_id,
            receipt: None,
            accepting: false,
            terminal: terminal.clone(),
            hook_absorbed: false,
            transcript_credited: false,
            retained_after_queue_admission: false,
            accepted_at: None,
            orphan_since: None,
            awaiting_enter: None,
            registered_at_ns,
            bus_queue: false,
            stop_release_attempted: false,
            stop_queue_keyed: None,
            stop_queue_entered: false,
            stop_queue_row: None,
        });
        drop(inputs);
        drop(state);
        self.receipt_poll_wake.notify_waiters();
        AntigravityAcceptedInputRegistration {
            remove_on_drop: true,
            completion: self.clone(),
            id,
            accepted,
            terminal,
        }
    }

    /// The composer driver is about to paste `written`: no receipt binds to its registration
    /// until [`release_receipts_after_enter`](Self::release_receipts_after_enter).
    pub(crate) fn hold_receipts_until_enter(
        &self,
        written: &str,
        keyed: Arc<dyn Fn() -> bool + Send + Sync>,
    ) {
        self.with_driven_input(written, |pending| {
            pending
                .stop_queue_keyed
                .get_or_insert_with(|| keyed.clone());
            pending.awaiting_enter = Some(keyed);
        });
    }

    /// The composer driver is about to press its first Enter for `written`: from now on a
    /// receipt recorded after this moment may bind (hook log offset and transcript time move up
    /// to now), never an identical submit that was already under way.
    pub(crate) fn release_receipts_after_enter(&self, written: &str) {
        let state = self.activity.lock().unwrap();
        let offset = self
            .hook_log
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(state.offset, |m| m.len().max(state.offset));
        let now_ns = nexus_common::time::now_ns();
        drop(state);
        self.with_driven_input(written, |pending| {
            if pending.awaiting_enter.take().is_some() {
                pending.stop_queue_entered = true;
                pending.after_offset = pending.after_offset.max(offset);
                pending.registered_at_ns = pending.registered_at_ns.max(now_ns);
            }
        });
        self.receipt_poll_wake.notify_waiters();
    }

    /// The newest pending registration the composer driver is delivering as `written` (not yet
    /// receipted, not a retained queue receipt).
    fn with_driven_input(&self, written: &str, change: impl FnOnce(&mut PendingAcceptedInput)) {
        let mut inputs = self.accepted_inputs.lock().unwrap();
        if let Some(pending) = inputs.iter_mut().rev().find(|pending| {
            pending.owner == self.owner
                && pending.receipt.is_none()
                && !pending.accepting
                && !pending.transcript_credited
                && !pending.retained_after_queue_admission
                && !pending.accepted.load(Ordering::SeqCst)
                && exact_normalized_match(&pending.text, written)
        }) {
            change(pending);
        }
    }

    fn remove_accepted_input(&self, id: u64) {
        let mut inputs = self.accepted_inputs.lock().unwrap();
        // An input accepted from the transcript before its hook was absorbed stays briefly,
        // so the hook of that same submit is absorbed rather than echoed as a second input
        // (even when `observe_hooks` already bound `pending.receipt` before `Drop` ran).
        inputs.retain(|pending| {
            pending.id != id
                || (pending.transcript_credited
                    && !pending.hook_absorbed
                    && pending.accepted_at.is_some())
        });
        prune_accepted_retention(&mut inputs);
    }

    pub async fn accept_native_user_input(&self, record: &AntigravityHookRecord) -> bool {
        // PreInvocation hooks track turn lifecycle and suppress duplicate UserInput display echoes,
        // but never confirm prompt delivery; only `transcript.jsonl` `USER_INPUT` confirms delivery.
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return false;
        }
        let mut inputs = self.accepted_inputs.lock().unwrap();
        let mut any = false;
        let mut index = 0;
        while index < inputs.len() {
            let pending = &mut inputs[index];
            if pending.owner == self.owner
                && pending.receipt.as_ref() == Some(record)
                && !pending.hook_absorbed
            {
                pending.hook_absorbed = true;
                any = true;
                if pending.transcript_credited && pending.accepted.load(Ordering::SeqCst) {
                    inputs.remove(index);
                    continue;
                }
            }
            index += 1;
        }
        any
    }

    fn finish_acceptance(&self, id: u64, accepted: &AtomicBool) {
        {
            let mut inputs = self.accepted_inputs.lock().unwrap();
            accepted.store(true, Ordering::SeqCst);
            if let Some(index) = inputs.iter().position(|pending| pending.id == id) {
                let pending = &mut inputs[index];
                pending.accepted_at = Some(std::time::Instant::now());
                if pending.retained_after_queue_admission
                    && !(pending.transcript_credited && !pending.hook_absorbed)
                {
                    inputs.remove(index);
                }
            }
        }
        self.notify.notify_waiters();
        self.submission_notify.notify_waiters();
    }

    /// Credit agy's transcript `USER_INPUT` records to the inputs they match (synthetic test helper).
    pub fn credit_transcript_user_inputs(&self, prompts: &[String]) {
        static SYNTHETIC_SEQ: AtomicU64 = AtomicU64::new(1);
        let rows: Vec<AntigravityTranscriptUserInputRow> = prompts
            .iter()
            .map(|prompt| {
                let seq = SYNTHETIC_SEQ.fetch_add(1, Ordering::Relaxed);
                let ts_ns = nexus_common::time::now_ns() + i128::from(seq);
                AntigravityTranscriptUserInputRow {
                    prompt: prompt.clone(),
                    step_index: None,
                    raw_timestamp: Some(nexus_common::time::format_rfc3339_ns(ts_ns)),
                    timestamp: Some(RowTimestamp::from_unix_ns(ts_ns, true)),
                    end_offset: 0,
                }
            })
            .collect();
        self.credit_transcript_user_input_entries(&rows);
    }

    /// [`credit_transcript_user_inputs`](Self::credit_transcript_user_inputs) with each row's
    /// `created_at` (synthetic fallback when `end_offset == 0`).
    pub(crate) fn credit_transcript_user_input_rows(&self, rows: &[(String, Option<u64>)]) {
        let rows: Vec<(String, Option<u64>, u64)> = rows
            .iter()
            .map(|(prompt, at_ms)| (prompt.clone(), *at_ms, 0))
            .collect();
        self.credit_transcript_user_input_rows_with_offsets(&rows);
    }

    /// Credit `transcript.jsonl` `USER_INPUT` rows written strictly after the pre-paste byte
    /// offset snapshot.
    pub(crate) fn credit_transcript_user_input_rows_with_offsets(
        &self,
        rows: &[(String, Option<u64>, u64)],
    ) {
        let converted: Vec<AntigravityTranscriptUserInputRow> = rows
            .iter()
            .map(|(prompt, at_ms, end_offset)| {
                let raw_timestamp = at_ms
                    .and_then(|ms| i128::try_from(ms).ok())
                    .map(|ms| nexus_common::time::format_rfc3339_ns(ms * 1_000_000));
                let timestamp = at_ms.map(RowTimestamp::from_millis);
                AntigravityTranscriptUserInputRow {
                    prompt: prompt.clone(),
                    step_index: None,
                    raw_timestamp,
                    timestamp,
                    end_offset: *end_offset,
                }
            })
            .collect();
        self.credit_transcript_user_input_entries(&converted);
    }

    /// Credit `transcript_full.jsonl` `USER_INPUT` entries using native step/timestamp freshness
    /// and a bounded persistent row-identity fence across rotations and replays.
    pub(crate) fn credit_transcript_user_input_entries(
        &self,
        rows: &[AntigravityTranscriptUserInputRow],
    ) {
        let transcript = self.transcript_source.lock().unwrap().clone();
        let current_file_id = transcript.as_ref().and_then(|(_, fid, _)| fid.as_deref());
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let mut inputs = self.accepted_inputs.lock().unwrap();
        for row in rows {
            let ids = record_ids(&row.prompt);
            let row_identity = agy_row_identity(row, current_file_id);
            let (exact_consumed_before, bus_consumed_before) = {
                let fence = self.transcript_row_fence.lock().unwrap();
                (
                    fence.is_exact_consumed(&row_identity),
                    fence.is_bus_consumed(&row_identity),
                )
            };
            let mut exact_claimed = false;
            let mut bus_claimed = false;
            for has_hook in [true, false] {
                for pending in inputs.iter_mut() {
                    if pending.owner != self.owner
                        || pending.awaits_our_enter()
                        || pending.receipt.is_some() != has_hook
                        || pending.transcript_credited
                        || pending.accepting
                    {
                        continue;
                    }
                    let fresh_cold_start = transcript.as_ref().is_some_and(|(path, file_id, _)| {
                        file_id.is_some()
                            && pending.transcript_file_id.is_none()
                            && pending.transcript_after_offset == 0
                            && row.step_index == Some(0)
                            && row.end_offset > 0
                            && row.timestamp.is_some_and(|ts| {
                                !ts.has_subsecond
                                    && ts.is_not_before_for_same_file_append(
                                        pending.registered_at_ns,
                                    )
                            })
                            && state.first_root_start.as_ref().is_some_and(|start| {
                                // A first-root file has no pre-Enter inode. Only a verified root
                                // Start and the registration's own subsequent PreInvocation can
                                // substitute for its byte floor. Existing and rotated roots still
                                // use the shared freshness rules.
                                pending.after_offset < start.end_offset
                                    && start
                                        .transcript_path
                                        .as_deref()
                                        .is_some_and(|p| Path::new(p) == path)
                                    && pending.receipt.as_ref().is_some_and(|submit| {
                                        submit.is_turn_start()
                                            && start.end_offset < submit.end_offset
                                            && submit.conversation_id == start.conversation_id
                                            && submit.conversation_id == state.native_session
                                    })
                            })
                    });
                    if !fresh_cold_start
                        && !row_is_fresh_for_pending(
                            pending.transcript_file_id.as_deref(),
                            pending.transcript_after_offset,
                            pending.registered_at_ns,
                            current_file_id,
                            row.end_offset,
                            row.timestamp,
                        )
                    {
                        continue;
                    }
                    let (entry_is_bus, expected_ids) = match &pending.receipt_kind {
                        InputReceiptKind::BusEnvelope { expected_ids }
                            if !expected_ids.is_empty() =>
                        {
                            (true, Some(expected_ids.as_slice()))
                        }
                        _ => (false, None),
                    };
                    let blocked_by_fence = if entry_is_bus {
                        bus_consumed_before
                    } else {
                        exact_consumed_before || exact_claimed
                    };
                    if blocked_by_fence {
                        continue;
                    }
                    let matched = if let Some(expected_ids) = expected_ids {
                        carries_expected_ids(expected_ids, &ids)
                    } else {
                        exact_normalized_match(&pending.text, &row.prompt)
                    };
                    if !matched {
                        continue;
                    }
                    if entry_is_bus {
                        bus_claimed = true;
                    } else {
                        exact_claimed = true;
                    }
                    pending.transcript_credited = true;
                }
            }
            if exact_claimed || bus_claimed {
                let mut fence = self.transcript_row_fence.lock().unwrap();
                if exact_claimed {
                    fence.record_exact(row_identity.clone());
                }
                if bus_claimed {
                    fence.record_bus(row_identity);
                }
            }
        }
        drop(inputs);
        drop(state);
        self.notify.notify_waiters();
        self.submission_notify.notify_waiters();
    }

    /// Accept any transcript-credited pending inputs matching `prompt` synchronously inside the
    /// forwarder pass. When `before_stop_offset` is `Some(stop_offset)`, only pending inputs
    /// registered strictly before `stop_offset` may be accepted before that `Stop` emits
    /// `TurnEnd`. Only entries already credited by `credit_transcript_user_input_entries`
    /// (preserving native-only freshness and row fences) can settle here.
    pub(crate) async fn accept_transcript_user_input_matching(
        &self,
        prompt: &str,
        before_stop_offset: Option<u64>,
    ) {
        loop {
            let claimed = {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return;
                }
                let mut inputs = self.accepted_inputs.lock().unwrap();
                inputs
                    .iter_mut()
                    .find(|pending| {
                        pending.owner == self.owner
                            && !pending.accepting
                            && !pending.accepted.load(Ordering::SeqCst)
                            && pending.transcript_credited
                            // After a paired Stop, let the forwarder finish publishing this
                            // pass before it signals the caller's native result.
                            && (before_stop_offset.is_some() || !pending.terminal.load(Ordering::SeqCst))
                            && before_stop_offset
                                .is_none_or(|stop_offset| pending.after_offset < stop_offset)
                            && matches_input_with_kind(&pending.receipt_kind, &pending.text, prompt)
                    })
                    .map(|pending| {
                        pending.accepting = true;
                        (
                            pending.id,
                            pending.observer.clone(),
                            pending.accepted.clone(),
                        )
                    })
            };
            let Some((id, observer, accepted)) = claimed else {
                return;
            };
            observer.accepted().await;
            if !self.is_current() {
                return;
            }
            self.signal_submission();
            self.finish_acceptance(id, &accepted);
        }
    }

    /// Accept inputs confirmed by agy's `transcript.jsonl` `USER_INPUT` record. Run after each
    /// forwarder pass.
    pub async fn accept_drained_inputs(&self) {
        loop {
            let claimed = {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return;
                }
                let mut inputs = self.accepted_inputs.lock().unwrap();
                inputs
                    .iter_mut()
                    .find(|pending| {
                        pending.owner == self.owner
                            && !pending.accepting
                            && !pending.accepted.load(Ordering::SeqCst)
                            && pending.transcript_credited
                    })
                    .map(|pending| {
                        pending.accepting = true;
                        (
                            pending.id,
                            pending.observer.clone(),
                            pending.accepted.clone(),
                            pending.terminal.load(Ordering::SeqCst)
                                && pending.receipt.as_ref().is_some_and(|submit| {
                                    submit.conversation_id == state.native_session
                                }),
                        )
                    })
            };
            let Some((id, observer, accepted, matched_stop)) = claimed else {
                return;
            };
            observer.accepted().await;
            if !self.is_current() {
                return;
            }
            if matched_stop {
                observer
                    .native_result(nexus_pty::NativeTurnResult::Completed)
                    .await;
            }
            self.signal_submission();
            self.finish_acceptance(id, &accepted);
        }
    }
}

/// Drop transcript-accepted inputs once their hook is no longer expected.
fn prune_accepted_retention(inputs: &mut VecDeque<PendingAcceptedInput>) {
    inputs.retain(|pending| {
        !(pending.transcript_credited
            && !pending.hook_absorbed
            && pending
                .accepted_at
                .is_some_and(|at| at.elapsed() >= TRANSCRIPT_ACCEPTED_RETENTION))
    });
}

fn record_degraded_once(state: &mut AntigravityActivity, record: &AntigravityHookRecord) {
    if record.degraded && state.degraded_compaction_reason.is_none() {
        let reason = record
            .degraded_reason
            .clone()
            .unwrap_or_else(|| "degraded".to_string());
        tracing::warn!(
            native_session = ?state.native_session,
            event = ?record.event,
            degraded_reason = %reason,
            "oversized hook compaction degraded"
        );
        state.degraded_compaction_reason = Some(reason);
    }
}

#[async_trait]
impl AntigravityHookObservationSink for AntigravityTurnCompletion {
    fn model_byte_floor(&self, path: &Path) -> Option<u64> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return None;
        }
        state
            .model_reporting
            .as_ref()
            .filter(|reporter| {
                reporter
                    .source
                    .as_ref()
                    .is_some_and(|source| source.matches_path(path))
            })
            .map(|reporter| reporter.offset)
    }

    fn observe_models(
        &self,
        path: &Path,
        records: &[(AntigravityResponseModel, u64)],
        source: Option<&AntigravityTranscriptRead>,
        _complete: bool,
    ) {
        use nexus_contracts::model_report::ModelEvidenceValue;
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        self.resolve_ready_model_source(&mut state);
        let root = state.native_session.clone();
        let Some(reporter) = state.model_reporting.as_mut() else {
            return;
        };
        let Some(checkpoint) = reporter.source.as_ref() else {
            return;
        };
        if source.is_none() && checkpoint.is_missing() && checkpoint.matches_path(path) {
            return;
        }
        let Some(source) = source.filter(|s| s.continues(checkpoint)) else {
            state.model_reporting.take();
            return;
        };
        let mut revoke = false;
        for (record, offset) in records {
            if *offset <= reporter.offset {
                continue;
            }
            if *offset > source.len() {
                revoke = true;
                break;
            }
            reporter.offset = *offset;
            if root.as_deref() != Some(&record.native_session_id) {
                continue;
            }
            if let Some(usage) = record.usage.as_ref().filter(|_| {
                !reporter.usage_messages.contains(&record.native_message_id)
                    && reporter
                        .reporting
                        .profile()
                        .telemetry()
                        .is_some_and(|profile| {
                            profile.usage().capability()
                                == nexus_contracts::ModelEvidenceCapability::Supported
                        })
            }) {
                if reporter.usage_messages.len() >= 4096
                    || record.native_message_id.len()
                        > 262_144usize.saturating_sub(reporter.usage_message_bytes)
                    || !reporter
                        .reporting
                        .sink()
                        .bind_native_root(&record.native_session_id)
                {
                    revoke = true;
                    break;
                }
                let observed_at = nexus_common::now();
                let update = usage.update(&record.native_session_id, observed_at);
                let observed = matches!(
                    &update,
                    nexus_contracts::telemetry::NativeTelemetryUpdate::Usage {
                        value: nexus_contracts::telemetry::NativeTelemetryValue::Observed(_),
                        ..
                    }
                );
                if !reporter.reporting.sink().observe_telemetry(update) {
                    revoke = true;
                    break;
                }
                if reporter
                    .reporting
                    .profile()
                    .telemetry()
                    .is_some_and(|profile| {
                        profile.context().capability()
                            == nexus_contracts::ModelEvidenceCapability::Supported
                    })
                {
                    if let Some(context_update) =
                        usage.context_update(&record.native_session_id, observed_at)
                    {
                        if !reporter.reporting.sink().observe_telemetry(context_update) {
                            revoke = true;
                            break;
                        }
                    }
                }
                if observed {
                    reporter.usage_message_bytes += record.native_message_id.len();
                    reporter
                        .usage_messages
                        .insert(record.native_message_id.clone());
                }
            }
            if reporter.messages.contains(&record.native_message_id) {
                continue;
            }
            if reporter.messages.len() >= 4096
                || record.native_message_id.len()
                    > 262_144usize.saturating_sub(reporter.message_bytes)
            {
                revoke = true;
                break;
            }
            if !reporter
                .reporting
                .sink()
                .bind_native_root(&record.native_session_id)
            {
                revoke = true;
                break;
            }
            let update = record.update(nexus_common::now());
            let observed = matches!(update.value, ModelEvidenceValue::Observed(_));
            if !reporter.reporting.sink().observe(update) {
                revoke = true;
                break;
            }
            if observed {
                reporter.message_bytes += record.native_message_id.len();
                reporter.messages.insert(record.native_message_id.clone());
            }
        }
        reporter.source = Some(source.checkpoint_continuing(checkpoint));
        if revoke {
            state.model_reporting.take();
        }
    }

    fn observe_hooks(
        &self,
        records: &[AntigravityHookRecord],
        file_len: Option<u64>,
        complete: bool,
    ) {
        let hook_log_path = self.hook_log.lock().unwrap().clone();
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        self.resolve_ready_model_source(&mut state);
        if let Some(len) = file_len {
            if len < state.offset {
                state.revision += 1;
                state.unknown = true;
                state.ambiguous |= state.open.is_some();
                return;
            }
        }
        let mut saw_stop = false;
        let mut notify_idle_waiters = false;
        let mut subagent_actions: Vec<AgySubagentHookAction> = Vec::new();
        let mut hook_activity_events: Vec<&'static str> = Vec::new();
        let mut inputs = self.accepted_inputs.lock().unwrap();
        for (record_idx, record) in records.iter().enumerate() {
            if record.end_offset <= state.offset {
                continue;
            }
            state.revision += 1;
            state.adopted_idle = None;
            state.adopted_foreground_idle = None;
            state.offset = record.end_offset;
            if !record.valid {
                state.unknown = true;
                state.ambiguous = true;
                continue;
            }
            // Late hooks from a root already rotated away (or its subagents) must never rotate the
            // active root back, clear the new root's open turn, or poison it into Unknown.
            let from_retired_root = record
                .conversation_id
                .as_deref()
                .is_some_and(|cid| state.retired_roots.iter().any(|retired| retired == cid))
                || record
                    .root_conversation_id
                    .as_deref()
                    .is_some_and(|rid| state.retired_roots.iter().any(|retired| retired == rid));
            if from_retired_root {
                continue;
            }
            let from_auxiliary_root = record
                .conversation_id
                .as_deref()
                .is_some_and(|cid| state.auxiliary_roots.iter().any(|aux| aux == cid))
                || record
                    .root_conversation_id
                    .as_deref()
                    .is_some_and(|rid| state.auxiliary_roots.iter().any(|aux| aux == rid));
            if from_auxiliary_root {
                continue;
            }
            // Pin the first observed conversation id once. A foreign or missing conversation id
            // must never overwrite the bound session, clear open work, or settle receipts.
            // Any verified root hook (`rootConversationId == conversationId`) rotates the runtime
            // forward to the new root conversation (e.g. account switch, `/new`, fresh conversation
            // after a 429, or recovering past a `SessionStart` already skipped by an older daemon)
            // without letting subagents hijack the root or letting a retired root rotate back.
            // When the current root is actively mid-turn (`state.open.is_some()`) or still has
            // background work running (`state.last_stop_fully_idle == Some(false)`), a foreign
            // `rootConversationId == conversationId` hook comes from a nested/auxiliary `agy`
            // invocation (e.g. a 1-step Hydrogen side call) and MUST NOT hijack or retire the
            // active root (`T-1763`).
            if let Some(conv_id) = record.conversation_id.as_ref() {
                let is_verified_root =
                    record.root_conversation_id.as_deref() == Some(conv_id.as_str());
                if is_verified_root && state.native_session.as_deref() != Some(conv_id.as_str()) {
                    let active_root_busy = state.native_session.as_deref().is_some_and(|active_root| {
                        (state.open.is_some() || state.last_stop_fully_idle == Some(false))
                            && !nexus_harness_antigravity::native::forwarder::root_tears_down_idle_later_in_batch(
                                records,
                                record_idx,
                                active_root,
                                conv_id.as_str(),
                            )
                    });
                    if active_root_busy {
                        if !state.auxiliary_roots.iter().any(|aux| aux == conv_id) {
                            if state.auxiliary_roots.len() >= 64 {
                                state.auxiliary_roots.remove(0);
                            }
                            state.auxiliary_roots.push(conv_id.clone());
                        }
                        continue;
                    }
                    state.first_root_start = (!self.adopting
                        && state.native_session.is_none()
                        && record.event.as_deref() == Some("SessionStart"))
                    .then(|| record.clone());
                    if let Some(prev) = state.native_session.replace(conv_id.clone()) {
                        nexus_harness_antigravity::storage::record_retired_root(
                            &mut state.retired_roots,
                            &prev,
                        );
                    }
                    state.open = None;
                    state.last_stop_fully_idle = None;
                    state.ambiguous = false;
                    state.unknown = false;
                    notify_idle_waiters = true;
                    state.last_invocation_prompt = None;
                    subagent_actions.push(AgySubagentHookAction::ClearAll);
                    let rotated_ok = state.model_reporting.as_mut().map(|reporter| {
                        if reporter.reporting.sink().rotate_native_root(conv_id) {
                            reporter.source = None;
                            reporter.offset = 0;
                            reporter.messages.clear();
                            reporter.message_bytes = 0;
                            reporter.usage_messages.clear();
                            reporter.usage_message_bytes = 0;
                            reporter.pending = hook_log_path.as_ref().map(|hook_path| {
                                AntigravityModelSource::Pending {
                                    hook_path: hook_path.clone(),
                                    after_offset: 0,
                                    root: Some(conv_id.clone()),
                                    stored: None,
                                }
                            });
                            true
                        } else {
                            false
                        }
                    });
                    if rotated_ok == Some(false) {
                        state.model_reporting.take();
                    }
                }
            }
            if state.native_session.is_none() {
                if let Some(conv_id) = record.conversation_id.as_ref() {
                    state.native_session = Some(conv_id.clone());
                } else {
                    record_degraded_once(&mut state, record);
                    state.unknown = true;
                    state.ambiguous = true;
                    continue;
                }
            }
            if state.native_session != record.conversation_id {
                let recognized_subagent = record
                    .conversation_id
                    .as_deref()
                    .and_then(|conv_id| {
                        let belongs_to_this_root = match record.root_conversation_id.as_deref() {
                            Some(root) => state.native_session.as_deref() == Some(root),
                            None => true,
                        };
                        belongs_to_this_root
                            .then(|| subagent_action_for_foreign_hook(conv_id, record))
                            .flatten()
                    });
                if let Some(action) = recognized_subagent {
                    subagent_actions.push(action);
                    // Subagent hooks belong to a child conversation, not the root turn. When a
                    // root turn is open, stay fail-closed (foreign Stop must never settle or
                    // verify the open root turn). When root is already idle (`open.is_none()`),
                    // do not poison the idle root into sticky `TurnState::Unknown`; subagent
                    // liveness is tracked independently via `RuntimeSubagentRegistry`.
                    if state.open.is_some() {
                        state.unknown = true;
                        state.ambiguous = true;
                    }
                } else {
                    if record.conversation_id.is_none() {
                        record_degraded_once(&mut state, record);
                    }
                    state.unknown = true;
                    state.ambiguous |= state.open.is_some();
                }
                continue;
            }
            record_degraded_once(&mut state, record);
            match record.event.as_deref() {
                Some("SessionStart") => {
                    if state.open.is_some() {
                        state.unknown = true;
                        state.ambiguous = true;
                    } else if !state.ambiguous {
                        state.unknown = false;
                        notify_idle_waiters = true;
                    }
                    self.kick_setup_monitor();
                }
                Some("PreInvocation") => {
                    let identity = (
                        record.last_user_input.clone(),
                        record.last_user_input_sha256.clone(),
                    );
                    let changed_input = state
                        .last_invocation_prompt
                        .as_ref()
                        .is_none_or(|previous| previous != &identity);
                    if record.has_prompt_identity() {
                        state.last_invocation_prompt = Some(identity);
                    }
                    let starting = record.is_turn_start();
                    let draining = record.invocation_num.is_some_and(|n| n > 0)
                        && record.has_prompt_identity()
                        && changed_input;
                    if starting {
                        state.ambiguous |= state.open.is_some();
                        state.open = Some(record.clone());
                        state.last_stop_fully_idle = None;
                        state.unknown = state.ambiguous;
                        self.signal_submission();
                    } else if record.invocation_num.is_none() {
                        state.unknown = true;
                        state.ambiguous |= state.open.is_some();
                    }
                    if starting || draining {
                        let ids = record.receipt_ids();
                        for pending in inputs.iter_mut().filter(|p| {
                            p.owner == self.owner
                                && p.after_offset < record.end_offset
                                && p.receipt.is_none()
                                && !p.hook_absorbed
                                && !p.awaits_our_enter()
                        }) {
                            let (entry_is_bus, matched) = match &pending.receipt_kind {
                                InputReceiptKind::BusEnvelope { expected_ids }
                                    if !expected_ids.is_empty() =>
                                {
                                    (true, carries_expected_ids(expected_ids, &ids))
                                }
                                InputReceiptKind::BusEnvelope { .. }
                                | InputReceiptKind::ExactPrompt => {
                                    (false, prompt_matches_hook_record(&pending.text, record))
                                }
                            };
                            if matched {
                                pending.receipt = Some(record.clone());
                                if !entry_is_bus {
                                    break;
                                }
                            }
                        }
                    }
                }
                Some("PreToolUse") => {
                    hook_activity_events.push("PreToolUse");
                }
                Some("PostToolUse") => {
                    hook_activity_events.push("PostToolUse");
                    if let Some(event) = record.subagent_event.as_ref() {
                        match event {
                            nexus_harness_antigravity::native::transcript::AntigravitySubagentToolEvent::Invoked {
                                conversation_id,
                                who,
                                task,
                                model,
                            } => {
                                subagent_actions.push(AgySubagentHookAction::Upsert(
                                    RuntimeSubagentSummary {
                                        id: format!("subagent-{conversation_id}"),
                                        who: who.clone(),
                                        kind: RuntimeSubagentKind::AgySubagent,
                                        task: task.clone(),
                                        started_at: record
                                            .hook_at_ms
                                            .and_then(|ms| i64::try_from(ms).ok())
                                            .unwrap_or_else(nexus_common::now),
                                        model: model.clone(),
                                        live: true,
                                    },
                                ));
                            }
                            nexus_harness_antigravity::native::transcript::AntigravitySubagentToolEvent::Killed {
                                conversation_ids,
                            } => {
                                for cid in conversation_ids {
                                    subagent_actions.push(AgySubagentHookAction::Remove(format!(
                                        "subagent-{cid}"
                                    )));
                                }
                            }
                            nexus_harness_antigravity::native::transcript::AntigravitySubagentToolEvent::KilledAll => {
                                subagent_actions.push(AgySubagentHookAction::ClearAll);
                            }
                        }
                    }
                }
                Some("Stop") => {
                    if record.is_terminal_stop() {
                        // `fullyIdle == true` on the parent conversation certifies that both the
                        // parent turn and all background subagents/tasks are idle, retiring any
                        // stale subagent or background work entry whose own stop was omitted.
                        subagent_actions.push(AgySubagentHookAction::ClearAll);
                    } else if record.fully_idle == Some(false) {
                        // `fullyIdle == false` on the parent conversation means background tasks
                        // (e.g. background commands, workflows, timers, or subagents) are still
                        // running after the foreground turn ended (T-1184).
                        let conv_key = record
                            .conversation_id
                            .as_deref()
                            .unwrap_or("root");
                        subagent_actions.push(AgySubagentHookAction::UpsertBackground(
                            RuntimeSubagentSummary {
                                id: format!("agy-background-{conv_key}"),
                                who: "background".to_string(),
                                kind: RuntimeSubagentKind::BackgroundProcess,
                                task: Some("running background task".to_string()),
                                started_at: record
                                    .hook_at_ms
                                    .and_then(|ms| i64::try_from(ms).ok())
                                    .unwrap_or_else(nexus_common::now),
                                model: record.model_name.clone(),
                                live: true,
                            },
                        ));
                    }
                    if record.is_turn_stop() {
                        state.last_stop_fully_idle = record.fully_idle;
                        let singleton = (!state.ambiguous)
                            .then(|| state.open.as_ref().map(|open| open.end_offset))
                            .flatten();
                        let matches = |submit: &AntigravityHookRecord| {
                            submit.end_offset < record.end_offset
                                && submit.conversation_id == record.conversation_id
                                && singleton == Some(submit.end_offset)
                                && !stop_for_an_earlier_turn(
                                    record,
                                    submit,
                                    state.last_invocation_prompt.as_ref(),
                                )
                        };
                        for pending in inputs.iter_mut() {
                            if pending.receipt.as_ref().is_some_and(matches) {
                                pending.terminal.store(true, Ordering::SeqCst);
                            }
                        }
                        if state.open.as_ref().is_some_and(matches) {
                            state.open = None;
                            // A matched root Stop proves this foreground turn ended even when
                            // fullyIdle=false leaves background children running. VerifiedIdle
                            // describes the main turn only; child/reporting lifecycle semantics
                            // still use is_terminal_stop() and are not cleared by this proof.
                            state.unknown = false;
                            state.ambiguous = false;
                            hook_activity_events.push("Stop");
                            saw_stop = true;
                            tracing::info!(target: "nexus::stop_timing",
                                phase="stop.agy_native_terminal", at_ms=nexus_common::now(),
                                native_at_ms=record.hook_at_ms,
                                observation_owner=%self.owner,
                                fully_idle=record.fully_idle,
                                "matched native foreground Stop; child liveness is independent");
                            self.signal();
                        } else {
                            // An overlap (a submit that started while an earlier turn's Stop
                            // was missing or arrived out of order) or an unmatched Stop: which
                            // turn ended stays unknown, so no receipt is settled by it and the
                            // state stays Unknown. Unless the Stop names an earlier turn than
                            // the currently open one (separate hook processes appending out of
                            // order), no foreground turn is open now: the overlap ends here
                            // instead of lasting forever, and the next turn is tracked cleanly
                            // again.
                            let other_turn = state.open.as_ref().is_some_and(|open| {
                                stop_for_an_earlier_turn(
                                    record,
                                    open,
                                    state.last_invocation_prompt.as_ref(),
                                )
                            });
                            state.unknown = true;
                            if other_turn {
                                state.ambiguous = true;
                            } else {
                                state.open = None;
                                state.ambiguous = false;
                                hook_activity_events.push("Stop");
                                saw_stop = true;
                            }
                        }
                    } else if record.fully_idle.is_none() {
                        state.unknown = true;
                        state.ambiguous |= state.open.is_some();
                    }
                }
                _ => {}
            }
        }
        if !complete {
            state.revision += u64::from(!state.unknown);
            state.unknown = true;
        }
        self.resolve_ready_model_source(&mut state);
        drop(inputs);
        drop(state);
        if notify_idle_waiters {
            self.notify.notify_waiters();
        }
        if !subagent_actions.is_empty() || !hook_activity_events.is_empty() {
            if let Some(tracker) = self.subagents.lock().unwrap().clone() {
                for ev in hook_activity_events {
                    tracker
                        .sink
                        .registry()
                        .record_hook_event(&tracker.runtime_id, ev, None);
                }
                if !subagent_actions.is_empty() {
                    apply_agy_subagent_actions(&tracker, subagent_actions);
                }
            }
        }
        if saw_stop && complete {
            let source = self.hook_log.lock().unwrap().clone();
            if let (Some(path), Some(len)) = (source, file_len) {
                self.capture_adopted_idle(&path, Some(len));
            }
        }
        self.notify.notify_waiters();
    }

    async fn accept_input(&self, record: &AntigravityHookRecord) -> bool {
        self.accept_native_user_input(record).await
    }

    fn observe_transcript_source(&self, path: &Path, file_id: Option<&str>, file_len: u64) {
        *self.transcript_source.lock().unwrap() =
            Some((path.to_path_buf(), file_id.map(str::to_owned), file_len));
    }

    async fn accept_transcript_user_input(&self, prompt: &str, before_stop_offset: Option<u64>) {
        self.accept_transcript_user_input_matching(prompt, before_stop_offset)
            .await;
    }

    async fn finish_transcript_pass(&self) {
        self.accept_drained_inputs().await;
    }

    fn observe_transcript_user_inputs(&self, prompts: &[String]) {
        self.credit_transcript_user_inputs(prompts);
    }

    fn observe_transcript_user_input_rows(&self, rows: &[(String, Option<u64>)]) {
        self.credit_transcript_user_input_rows(rows);
    }

    fn observe_transcript_user_input_rows_with_offsets(&self, rows: &[(String, Option<u64>, u64)]) {
        self.credit_transcript_user_input_rows_with_offsets(rows);
    }

    fn observe_transcript_user_input_entries(&self, rows: &[AntigravityTranscriptUserInputRow]) {
        self.credit_transcript_user_input_entries(rows);
    }

    fn seed_retired_roots(&self, retired_roots: &[String]) {
        if retired_roots.is_empty() {
            return;
        }
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let current = state.native_session.clone();
        for retired in retired_roots {
            if current.as_deref() != Some(retired.as_str()) {
                nexus_harness_antigravity::storage::record_retired_root(
                    &mut state.retired_roots,
                    retired,
                );
            }
        }
    }

    async fn resolve_pending_model_source(&self, brain_root: Option<&Path>) {
        self.resolve_pending_model_source_off_mutex(brain_root)
            .await;
    }

    fn observe_statusline(
        &self,
        snapshot: &nexus_harness_antigravity::native::statusline::AntigravityStatuslineSnapshot,
    ) {
        let mut state = self.activity.lock().unwrap();
        let Some(root) = state.native_session.clone() else {
            return;
        };
        let Some(reporter) = state.model_reporting.as_mut() else {
            return;
        };
        if reporter
            .last_statusline_observed_at
            .is_some_and(|prev| snapshot.observed_at <= prev)
        {
            return;
        }
        let decoded_model =
            nexus_harness_antigravity::native::statusline::decode_model(snapshot, &root)
                .ok()
                .flatten();
        let decoded_context =
            nexus_harness_antigravity::native::statusline::decode_context(snapshot, &root)
                .ok()
                .flatten();
        if decoded_model.is_none() && decoded_context.is_none() {
            return;
        }
        if !reporter.reporting.sink().bind_native_root(&root) {
            state.model_reporting.take();
            return;
        }
        if let Some(model) = decoded_model {
            if reporter.reporting.profile().configured()
                == nexus_contracts::ModelEvidenceCapability::Supported
            {
                if let Ok(source) = nexus_contracts::ModelObservationSource::new(
                    nexus_harness_antigravity::native::statusline::MODEL_SOURCE,
                ) {
                    let obs = nexus_contracts::ModelObservation {
                        model_id: model.model_id,
                        provider_id: None,
                        source,
                        observed_at: snapshot.observed_at,
                        native_session_id: Some(root.clone()),
                        native_turn_id: None,
                        native_message_id: None,
                        native_reported_at: None,
                    };
                    if obs.validate().is_ok() {
                        let update = nexus_contracts::model_report::NativeModelUpdate {
                            native_session_id: root.clone(),
                            field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                            value: nexus_contracts::model_report::ModelEvidenceValue::Observed(obs),
                        };
                        if !reporter.reporting.sink().observe(update) {
                            state.model_reporting.take();
                            return;
                        }
                    }
                }
            }
        }
        if let Some(obs) = decoded_context {
            let update = nexus_contracts::telemetry::NativeTelemetryUpdate::Context {
                native_session_id: root,
                value: nexus_contracts::telemetry::NativeTelemetryValue::Observed(obs),
            };
            if !reporter.reporting.sink().observe_telemetry(update) {
                state.model_reporting.take();
                return;
            }
        }
        reporter.last_statusline_observed_at = Some(snapshot.observed_at);
    }

    fn can_rotate_root(&self) -> bool {
        let state = self.activity.lock().unwrap();
        state.native_session.is_none()
            || (state.open.is_none() && state.last_stop_fully_idle != Some(false))
    }
}

fn agy_row_identity(row: &AntigravityTranscriptUserInputRow, file_id: Option<&str>) -> String {
    if row.step_index.is_some() || row.raw_timestamp.is_some() {
        let step = row.step_index.map(|s| s.to_string()).unwrap_or_default();
        sha256_hex_parts(&[
            "agy-row",
            &step,
            row.raw_timestamp.as_deref().unwrap_or(""),
            normalize_line_endings(&row.prompt).as_ref(),
        ])
    } else {
        sha256_hex_parts(&[
            "agy-pos",
            file_id.unwrap_or("none"),
            &row.end_offset.to_string(),
            normalize_line_endings(&row.prompt).as_ref(),
        ])
    }
}

/// Resolve the bridge paths for a runtime from Antigravity-owned sidecar state, falling back to
/// `<state_root>/antigravity-sessions/<runtime>/bridge`.
pub async fn antigravity_native_paths_for_runtime(
    store: &Store,
    session: &SessionId,
) -> Result<AntigravityNativeBridgePaths, NexusError> {
    let state = AntigravityRuntimeStateRepo::new(store)
        .find_by_runtime_id(session)
        .await?;
    if let Some(bridge_dir) = state.and_then(|row| row.bridge_dir) {
        return Ok(AntigravityNativeBridgePaths::from_bridge_dir(bridge_dir));
    }
    Ok(AntigravityNativeBridgePaths::new(
        &default_nexus_state_dir(),
        session,
    ))
}

/// Spawn a poll loop that forwards Antigravity hook and transcript records into `events`.
#[allow(clippy::too_many_arguments)]
pub fn spawn_antigravity_native_forwarder_with_tool_events(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
    tool_events: Option<Arc<dyn AntigravityToolObservationSink>>,
    completion: Option<Arc<AntigravityTurnCompletion>>,
) -> tokio::task::JoinHandle<()> {
    spawn_antigravity_native_forwarder_with_approval_tracker(
        store,
        session,
        paths,
        events,
        bell,
        poll_ms,
        tool_events,
        completion,
        None,
    )
}

/// Spawn a poll loop that forwards native hook/transcript records and optionally tracks
/// live headed approval prompts via [`crate::daemon::hook_decisions::ScreenApprovalTracker`].
#[allow(clippy::too_many_arguments)]
pub fn spawn_antigravity_native_forwarder_with_approval_tracker(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
    tool_events: Option<Arc<dyn AntigravityToolObservationSink>>,
    completion: Option<Arc<AntigravityTurnCompletion>>,
    approval_tracker: Option<crate::daemon::hook_decisions::ScreenApprovalTracker>,
) -> tokio::task::JoinHandle<()> {
    spawn_native_forwarder_with_shutdown_in_brain_root(
        store,
        session,
        paths,
        events,
        bell,
        poll_ms,
        tool_events,
        completion,
        approval_tracker,
        None,
        tokio_util::sync::CancellationToken::new(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_native_forwarder_with_shutdown(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
    tool_events: Option<Arc<dyn AntigravityToolObservationSink>>,
    completion: Option<Arc<AntigravityTurnCompletion>>,
    approval_tracker: Option<crate::daemon::hook_decisions::ScreenApprovalTracker>,
    shutdown: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    spawn_native_forwarder_with_shutdown_in_brain_root(
        store,
        session,
        paths,
        events,
        bell,
        poll_ms,
        tool_events,
        completion,
        approval_tracker,
        None,
        shutdown,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_native_forwarder_with_shutdown_in_brain_root(
    store: Arc<Store>,
    session: SessionId,
    paths: AntigravityNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
    tool_events: Option<Arc<dyn AntigravityToolObservationSink>>,
    completion: Option<Arc<AntigravityTurnCompletion>>,
    mut approval_tracker: Option<crate::daemon::hook_decisions::ScreenApprovalTracker>,
    brain_root: Option<PathBuf>,
    shutdown: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    struct ModelLifetime(Option<Arc<AntigravityTurnCompletion>>);
    impl Drop for ModelLifetime {
        fn drop(&mut self) {
            if let Some(owner) = &self.0 {
                owner.close_model_reporting();
                owner.clear_tracked_subagents();
            }
        }
    }
    let model_lifetime = ModelLifetime(completion.clone());
    tokio::spawn(async move {
        let _model_lifetime = model_lifetime;
        let delay = Duration::from_millis(poll_ms.max(1));
        loop {
            if shutdown.is_cancelled() || completion.as_ref().is_some_and(|c| !c.is_current()) {
                break;
            }
            let bus_queue_full_before_pass = completion
                .as_ref()
                .is_some_and(|c| c.bus_native_queue_is_full());
            let pass_result = match brain_root.as_deref() {
                Some(root) => {
                    forward_once_with_observations_in_brain_root(
                        store.clone(),
                        session.clone(),
                        paths.clone(),
                        events.clone(),
                        tool_events.clone(),
                        completion
                            .clone()
                            .map(|c| c as Arc<dyn AntigravityHookObservationSink>),
                        Some(root),
                    )
                    .await
                }
                None => {
                    forward_once_with_observations(
                        store.clone(),
                        session.clone(),
                        paths.clone(),
                        events.clone(),
                        tool_events.clone(),
                        completion
                            .clone()
                            .map(|c| c as Arc<dyn AntigravityHookObservationSink>),
                    )
                    .await
                }
            };
            match pass_result {
                Ok(stats) => {
                    if let Some(completion) = completion.as_ref() {
                        let had_full_bus_queue =
                            bus_queue_full_before_pass || completion.bus_native_queue_is_full();
                        completion.accept_drained_inputs().await;
                        if had_full_bus_queue && !completion.bus_native_queue_is_full() {
                            bell.ring(&session);
                        }
                    }
                    spawn_archive_for_lifecycle_stats(store.clone(), session.clone(), stats);
                    if should_ring_delivery_for_stats(stats) {
                        bell.ring(&session);
                    }
                    if let Some(tracker) = approval_tracker.as_mut() {
                        if stats.turn_end_events > 0 || stats.tool_completion_events > 0 {
                            tracker.notify_tui_progress();
                        }
                    }
                    if stats.text_events > 0
                        || stats.tool_call_events > 0
                        || stats.turn_end_events > 0
                    {
                        tracing::debug!(
                            target: "nexus::antigravity_native_forwarder",
                            session = %session,
                            text_events = stats.text_events,
                            tool_call_events = stats.tool_call_events,
                            turn_end_events = stats.turn_end_events,
                            "forwarded Antigravity native bridge records"
                        );
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::antigravity_native_forwarder",
                        session = %session,
                        error = %error,
                        "Antigravity native bridge forward pass failed"
                    );
                }
            }
            if shutdown.is_cancelled() {
                break;
            }
            if let Some(tracker) = approval_tracker.as_mut() {
                tracker.poll_once().await;
            }
            if let Some(owner) = completion.as_ref() {
                owner.publish_native_queue_if_changed(&store, &session).await;
            }
            if shutdown.is_cancelled() {
                break;
            }
            if let Some(owner) = completion.as_ref() {
                if owner.should_poll_fast() {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(delay.min(FAST_RECEIPT_POLL)) => {}
                    }
                } else {
                    let wake = owner.receipt_poll_wake().notified();
                    tokio::pin!(wake);
                    wake.as_mut().enable();
                    if !owner.should_poll_fast() && owner.is_current() {
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => break,
                            _ = tokio::time::timeout(delay, wake) => {}
                        }
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        }
    })
}

/// Gateway-backed, observation-only sink for Antigravity native tool-call phases.
pub(crate) struct GatewayAntigravityToolObservationSink {
    publisher: GatewayStreamPublisher,
    agent_name: String,
}

impl GatewayAntigravityToolObservationSink {
    pub(crate) fn new(publisher: GatewayStreamPublisher, agent_name: String) -> Self {
        Self {
            publisher,
            agent_name,
        }
    }
}

impl AntigravityToolObservationSink for GatewayAntigravityToolObservationSink {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation) {
        self.publisher
            .publish_tool_call_observation(session, &self.agent_name, observation);
    }
}

fn spawn_archive_for_lifecycle_stats(
    store: Arc<Store>,
    session: SessionId,
    stats: AntigravityForwarderStats,
) {
    if store.has_split_authority() {
        return;
    }
    let last_event = if stats.turn_end_events > 0 {
        Some("Stop".to_string())
    } else if stats.session_start_events > 0 {
        Some("SessionStart".to_string())
    } else {
        None
    };
    let Some(last_event) = last_event else {
        return;
    };
    tokio::spawn(async move {
        if let Err(error) = archive_antigravity_once(store, &session, Some(last_event)).await {
            tracing::warn!(
                target: "nexus::transcript_archive",
                session = %session,
                error = %error,
                "Antigravity transcript archive lifecycle pass failed"
            );
        }
    });
}

fn should_ring_delivery_for_stats(stats: AntigravityForwarderStats) -> bool {
    stats.session_start_events > 0 || stats.turn_end_events > 0 || stats.user_input_events > 0
}

fn default_nexus_state_dir() -> PathBuf {
    nexus_common::resolve_nexus_home()
}

enum AgySubagentHookAction {
    Upsert(RuntimeSubagentSummary),
    UpsertBackground(RuntimeSubagentSummary),
    Remove(String),
    ClearAll,
}

fn subagent_action_for_foreign_hook(
    conv_id: &str,
    record: &AntigravityHookRecord,
) -> Option<AgySubagentHookAction> {
    let id = format!("subagent-{conv_id}");
    match record.event.as_deref() {
        Some("SessionStart") => Some(AgySubagentHookAction::Upsert(RuntimeSubagentSummary {
            id,
            who: "subagent".to_string(),
            kind: RuntimeSubagentKind::AgySubagent,
            task: None,
            started_at: record
                .hook_at_ms
                .and_then(|ms| i64::try_from(ms).ok())
                .unwrap_or_else(nexus_common::now),
            model: record.model_name.clone(),
            live: true,
        })),
        Some("PreInvocation") => {
            let task = (!record.truncated)
                .then(|| {
                    record
                        .last_user_input
                        .as_deref()
                        .and_then(bound_subagent_task)
                })
                .flatten();
            Some(AgySubagentHookAction::Upsert(RuntimeSubagentSummary {
                id,
                who: "subagent".to_string(),
                kind: RuntimeSubagentKind::AgySubagent,
                task,
                started_at: record
                    .hook_at_ms
                    .and_then(|ms| i64::try_from(ms).ok())
                    .unwrap_or_else(nexus_common::now),
                model: record.model_name.clone(),
                live: true,
            }))
        }
        Some("Stop") if record.fully_idle != Some(false) => Some(AgySubagentHookAction::Remove(id)),
        _ => None,
    }
}

fn apply_agy_subagent_actions(
    tracker: &AntigravitySubagentTracker,
    actions: Vec<AgySubagentHookAction>,
) {
    for action in actions {
        match action {
            AgySubagentHookAction::Upsert(summary) => {
                tracker.sink.upsert_live(
                    &tracker.runtime_id,
                    tracker.agent_id.as_deref(),
                    summary,
                );
            }
            AgySubagentHookAction::UpsertBackground(summary) => {
                // Only synthesize a generic background-work placeholder when no explicit live
                // AgySubagent is already tracked, avoiding double-counting when
                // Stop(fullyIdle=false) reflects an already-observed subagent (T-666 + T-1184).
                if !tracker
                    .sink
                    .registry()
                    .has_live_for_runtime(&tracker.runtime_id)
                {
                    tracker.sink.registry().upsert_with_source(
                        &tracker.runtime_id,
                        tracker.agent_id.as_deref(),
                        "agy_background",
                        summary,
                    );
                }
            }
            AgySubagentHookAction::Remove(id) => {
                tracker.sink.remove_live(&tracker.runtime_id, &id);
            }
            AgySubagentHookAction::ClearAll => {
                tracker.sink.clear_all(&tracker.runtime_id);
                tracker
                    .sink
                    .registry()
                    .clear_source(&tracker.runtime_id, "agy_background");
            }
        }
    }
}

fn bound_subagent_task(raw: &str) -> Option<String> {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    if collapsed.chars().count() <= 160 {
        return Some(collapsed);
    }
    let mut s: String = collapsed.chars().take(159).collect();
    s.push('…');
    Some(s)
}

fn pending_message_count(pending: &PendingAcceptedInput) -> usize {
    match &pending.receipt_kind {
        InputReceiptKind::BusEnvelope { expected_ids } => expected_ids.len().max(1),
        InputReceiptKind::ExactPrompt => 1,
    }
}

fn single_line_preview(raw: &str, max_chars: usize) -> String {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max_chars {
        return collapsed;
    }
    let mut out: String = collapsed.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Enrich a live TUI [`nexus_contracts::NativeQueueState`] with Nexus's durable overflow queue
/// (waiting bus inbox rows + queued operator commands) and correlate `commandId` /
/// `clientMessageId` onto operator tray entries (T-1095/T-1120).
pub(crate) async fn enrich_native_queue_state(
    store: &Store,
    session: &SessionId,
    mut state: nexus_contracts::NativeQueueState,
    commands: Option<&[nexus_contracts::CommandQueueEntry]>,
) -> nexus_contracts::NativeQueueState {
    use nexus_contracts::{CommandQueueState, NativeQueueItemOrigin, NativeQueueOverflowItem};
    use nexus_harness_antigravity::native::input_queue::{queue_entry_shows, QueueEntry};

    let mut overflow = Vec::new();
    if let Ok(rows) = nexus_store::repos::Inbox::new(store)
        .pending_timed_for(session, "", 100)
        .await
    {
        for row in rows {
            overflow.push(NativeQueueOverflowItem {
                index: 0,
                origin: NativeQueueItemOrigin::Bus,
                id: row.message.id.0,
                from: (!row.message.from.is_empty()).then_some(row.message.from),
                preview: single_line_preview(&row.message.body, 140),
                created_at: row.message.created_at,
                client_message_id: None,
            });
        }
    }

    if let Some(commands) = commands {
        let mut native_queued_cmds: Vec<(&nexus_contracts::CommandQueueEntry, bool)> = commands
            .iter()
            .filter(|cmd| cmd.native_queued == Some(true))
            .map(|cmd| (cmd, false))
            .collect();

        for item in &mut state.tray {
            if item.origin == NativeQueueItemOrigin::Bus || item.command_id.is_some() {
                continue;
            }
            let entry = QueueEntry {
                preview: item.preview.clone(),
                truncated: item.truncated,
                send_now: item.send_now,
            };
            if let Some((cmd, used)) = native_queued_cmds.iter_mut().find(|(cmd, used)| {
                !*used
                    && (queue_entry_shows(&entry, &cmd.text)
                        || queue_preview_prefix(&cmd.text, &item.preview).is_some())
            }) {
                *used = true;
                item.origin = NativeQueueItemOrigin::Operator;
                item.command_id = Some(cmd.command_id.clone());
                item.client_message_id = cmd.client_message_id.clone();
            }
        }

        for cmd in commands
            .iter()
            .filter(|cmd| cmd.state == CommandQueueState::Queued)
        {
            overflow.push(NativeQueueOverflowItem {
                index: 0,
                origin: NativeQueueItemOrigin::Operator,
                id: cmd.command_id.clone(),
                from: None,
                preview: single_line_preview(&cmd.text, 140),
                created_at: cmd.created_at,
                client_message_id: cmd.client_message_id.clone(),
            });
        }
    }

    overflow.sort_by(|a, b| a.created_at.cmp(&b.created_at).then_with(|| a.id.cmp(&b.id)));
    for (idx, item) in overflow.iter_mut().enumerate() {
        item.index = idx as u32;
    }
    state.overflow_count = overflow.len() as u32;
    state.overflow = overflow;
    state
}
