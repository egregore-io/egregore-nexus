//! Daemon-owned live loop for headed Claude native bridge output.
//!
//! The Claude harness crate owns parsing and cursor persistence through
//! `nexus_harness_claude::native::forwarder::forward_once`. The daemon owns lifecycle: after a
//! headed Claude runtime is launched, revived, or adopted on daemon boot, this module repeatedly
//! forwards newly appended hook JSONL into the shared [`EventSink`]. That keeps `/agent/<name>`
//! observe streams live without scraping the full-screen Claude TUI.

use nexus_contracts::{
    codes, headed_models::QueuedModelSwitchParams, ContractError, RuntimeSubagentKind,
    RuntimeSubagentSummary,
};
use nexus_harness_claude::native::model_switch::{
    ModelStageGuard, ModelSwitchNotConfirmed, PostModelSwitchObserved, SwitchControl, MANUAL,
    QUEUED,
};
use nexus_pty::{
    HarnessInput, PendingAutomatedWrite, PtyError, ScreenModelBackend, SlashCommandStep,
    TuiSubmitStrategy,
};
use serde_json::{json, Value};

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_common::input_receipt::{
    carries_expected_ids, normalize_line_endings, queue_carries_expected_ids, queue_preview_prefix,
    record_ids, refresh_transcript_fence_at_enter, row_is_fresh_for_pending,
    row_is_pre_fence_on_same_file, sha256_hex_parts, unique_queue_prefix, InputReceiptKind,
    RowIdentityFence, RowTimestamp,
};
use nexus_common::NexusError;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_dispatch::Bell;
use nexus_harness_claude::native::{
    bridge::ClaudeNativeBridgePaths,
    forwarder::{
        drain_after_teardown, file_identity, forward_once_with_observations, ClaudeForwarderStats,
        ClaudeHookObservationSink, ClaudeToolObservationSink,
    },
    hooks::{hook_log_path, identity_path, message_delta_log_path, statusline_path},
    model_catalog::{ClaudeProbeContext, ModelCatalog},
    model_reporting::{ClaudeResponseModel, ClaudeTranscriptRead},
    receipt::{classify_submitted_prompt, matches_local_command, PromptReceipt},
    statusline::decode as decode_statusline,
    statusline_capture::StatuslineSnapshot,
    transcript::{
        ClaudeHookRecord, ClaudeTranscriptQueueState, TranscriptQueueOperation,
        TranscriptQueueOperationKind, TranscriptUserInput, TranscriptUserInputRow,
    },
    transcript_watch::TranscriptFileWatcher,
    turn_observation::ClaudeNativeTurnRecordKind,
};
use nexus_harness_claude::storage::ClaudeRuntimeStateRepo;
use nexus_pty::TurnAcceptanceObserver;
use nexus_store::Store;
use nexus_transcript::ToolCallObservation;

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

use super::adopted_idle::{
    claude_transcript_confirms_prompt_ended, AdoptedIdleProof, AdoptedTurnTail, Boundary,
};

use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use crate::daemon::subagents::{HarnessSubagentSink, RuntimeSubagentRegistry, SubagentSourceSink};
use crate::daemon::transcript_archive::archive_claude_once;

/// Default polling cadence for launch-local Claude hook JSONL files.
pub const DEFAULT_CLAUDE_NATIVE_FORWARDER_POLL_MS: u64 = 250;
/// Fast polling cadence while an active prompt delivery awaits its receipt confirmation.
const FAST_RECEIPT_POLL: Duration = Duration::from_millis(25);
const FAST_STOP_OBSERVATION_WINDOW: Duration = Duration::from_secs(2);
/// Minimum cooldown between off-hot-path full-prefix transcript scrubs when the transcript changed.
const DEFAULT_FULL_PREFIX_VERIFY_INTERVAL: Duration = Duration::from_secs(30);
/// Cooldown between full-prefix scrubs when the transcript file's metadata `(len, mtime, ctime)`
/// has not changed since the last passing full scrub.
const FULL_PREFIX_VERIFY_UNCHANGED_INTERVAL: Duration = Duration::from_secs(600);
/// Duty-cycle multiplier applied to the previous scrub's wall time so huge transcripts never keep
/// background verification running nearly back-to-back (caps steady-state duty cycle at <= 10%).
const FULL_PREFIX_VERIFY_DUTY_FACTOR: u32 = 10;
/// Per-step read chunk size for rate-limited background full-prefix verification.
const FULL_PREFIX_VERIFY_STEP_BYTES: usize = 256 * 1024;
/// Pause between background verification chunks to keep I/O and CPU bounded.
const FULL_PREFIX_VERIFY_STEP_PAUSE: Duration = Duration::from_millis(10);

type FullPrefixVerifyFingerprint = (u64, Option<std::time::SystemTime>, Option<i128>);

#[derive(Debug, Clone)]
struct FullPrefixVerifySchedule {
    last_completed_at: std::time::Instant,
    last_scrub_duration: Duration,
    last_verified_fingerprint: Option<FullPrefixVerifyFingerprint>,
    last_verified_generation: Option<u64>,
}

/// Compute the cooldown after a completed full-prefix scrub so large or idle transcripts never
/// spin continuously in background SHA-256 verification.
pub(crate) fn next_full_prefix_verify_cooldown(
    last_scrub_duration: Duration,
    file_unchanged: bool,
) -> Duration {
    let base = if file_unchanged {
        FULL_PREFIX_VERIFY_UNCHANGED_INTERVAL
    } else {
        DEFAULT_FULL_PREFIX_VERIFY_INTERVAL
    };
    base.max(last_scrub_duration.saturating_mul(FULL_PREFIX_VERIFY_DUTY_FACTOR))
}

/// Operator prompts Claude has queued natively and whose hook is still owed, per binding.
/// Beyond this a new queued admission is refused before any write; admitted ones are never
/// evicted to make room.
pub(crate) const MAX_RETAINED_NATIVE_QUEUE_INPUTS: usize = 16;
pub(crate) const CLAUDE_NATIVE_QUEUE_FULL: &str =
    "Claude native queue receipt capacity reached; input was not submitted";
const QUEUED_INPUT_ORPHAN_ERROR: &str =
    "the queued input left Claude's native queue without a submit record; delivery outcome unknown";
/// A transcript-accepted input stays registered this long so the same submit's late hook is
/// absorbed instead of echoed a second time.
const TRANSCRIPT_ACCEPTED_RETENTION: Duration = Duration::from_secs(60);
/// A retained queue receipt whose input no longer shows in Claude's native queue while no turn
/// is open is an orphan once this long has passed: Claude takes a queued input at the turn
/// boundary and its submit hook can take several seconds, so a shorter grace could drop a live
/// one. Orphans come from the operator editing the queue (Up, Esc), Claude merging queued
/// inputs into one submit, or a hook that never arrives.
#[cfg(not(test))]
const RETAINED_QUEUE_ORPHAN_GRACE: Duration = Duration::from_secs(30);

/// While Claude's turn state is not known idle (a turn open, adopted, or hooks unread), a retained
/// queue receipt whose input has shown in no native queue row for this long is an orphan too:
/// a queued input shows its row until it is taken, so this long without one means it was taken
/// (and its record missed) or removed. Resolved as outcome unknown, never replayed, so the row
/// never stays in limbo.
#[cfg(not(test))]
const RETAINED_QUEUE_UNKNOWN_TURN_GRACE: Duration = Duration::from_secs(30 * 60);

/// A model switch request waits at most this long for the input lane (a held delivery can keep
/// it with no deadline); the request is then refused for retry, and the worker rechecks.
#[cfg(not(test))]
const MODEL_QUEUE_LANE_WAIT: Duration = Duration::from_secs(5);

/// How often a queued-input settlement rechecks for orphans between notifications.
#[cfg(not(test))]
const QUEUED_SETTLEMENT_RECHECK: Duration = Duration::from_secs(5);
#[cfg(all(test))]
use tests::{
    MODEL_QUEUE_LANE_WAIT, QUEUED_SETTLEMENT_RECHECK, RETAINED_QUEUE_ORPHAN_GRACE,
    RETAINED_QUEUE_UNKNOWN_TURN_GRACE,
};

use crate::daemon::interrupted_prompt::{
    DeliveredPromptOrigin, InterruptedPromptTracker, OperatorAcceptance,
};
use crate::daemon::unsubmitted_paste::UnsubmittedPasteTracker;
use super::native_model_state::{
    observe_native_turn_records, ClaudeModelReporter, ClaudeTurnAncestry, ModelCatalogCache,
    ModelSourceState, TurnAncestryView,
};
pub(crate) use super::native_model_state::{ClaudeModelSource, StatuslineActiveModel};

/// Binding-owned native activity and receipt facts, ingested before presentation awaits.
/// Compatibility waiters retain terminal counters; observed inputs instead await their own
/// record-provenance receipt, callback completion, and matching terminal fact.
pub struct ClaudeTurnCompletion {
    pub(super) owner: uuid::Uuid,
    /// Held through one input's write and receipt; owned so a delivery that holds after its
    /// paste can keep it while it settles in the background.
    input_lane: Arc<tokio::sync::Mutex<()>>,
    pub(super) raw_write_lane: Mutex<()>,
    adopting: bool,
    resume_root: Option<String>,
    pub(super) hook_log: Mutex<Option<PathBuf>>,
    /// Live transcript `.jsonl` `(path, file_id, file_len)` updated on every forwarder pass.
    pub(super) transcript_source: Mutex<Option<(PathBuf, Option<String>, u64)>>,
    /// Authoritative native queue state from Claude's JSONL `queue-operation` stream (T-1165 2A).
    transcript_queue: Mutex<ClaudeTranscriptQueueState>,
    transcript_row_fence: Mutex<RowIdentityFence>,
    pub(super) activity: Arc<Mutex<ClaudeActivity>>,
    generation: AtomicU64,
    pub(super) notify: tokio::sync::Notify,
    submission_generation: AtomicU64,
    pub(super) submission_notify: tokio::sync::Notify,
    pub(super) receipt_poll_wake: tokio::sync::Notify,
    model_source_notify: tokio::sync::Notify,
    pub(super) next_accepted_input_id: AtomicU64,
    pub(super) accepted_inputs: Mutex<VecDeque<PendingAcceptedInput>>,
    /// Operator prompts waiting for the input lane. Bus input that has not pasted yet yields.
    operator_waiting: std::sync::atomic::AtomicUsize,
    operator_notify: tokio::sync::Notify,
    /// Open native question or permission request for this session (hook-decision broker).
    question_probe: Mutex<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
    /// Whether Claude's native queue shows any entry above its composer (`None`: the screen
    /// cannot be read).
    queue_probe: Mutex<Option<Arc<dyn Fn() -> Option<Vec<String>> + Send + Sync>>>,
    /// Whether Claude's composer shows a given text (or a collapsed paste placeholder that may
    /// stand for it): a retained queue receipt whose text is back in the composer is not gone.
    composer_probe: Mutex<Option<Arc<dyn Fn(&str) -> bool + Send + Sync>>>,
    /// Current `HumanInputTracker::key_seq()` on the bound terminal (for post-Stop verification).
    key_seq_probe: Mutex<Option<Arc<dyn Fn() -> u64 + Send + Sync>>>,
    /// Until this instant a Lens prompt that is being retried keeps its place ahead of bus input
    /// (its earlier attempt ended with nothing submitted and its command is backing off).
    operator_retry_until: Mutex<Option<std::time::Instant>>,
    #[cfg(test)]
    last_operator_report_by: Mutex<Option<std::time::Instant>>,
    /// Counts held bus deliveries that ended with their paste taken back and released the input
    /// lane after their batch was put back for retry. A bus input that waited for the lane across
    /// one defers, so the put-back batch keeps its place.
    bus_lane_putbacks: Arc<AtomicU64>,
    /// Optional daemon setup-screen monitor kick triggered on `SessionStart`.
    setup_kick: Mutex<Option<Arc<tokio::sync::Notify>>>,
    subagents: Mutex<Option<ClaudeSubagentTracker>>,
    /// Per-binding discovered Claude CLI model + effort catalog (cached on success; transient
    /// failures use serialized exponential backoff).
    pub(super) model_catalog: tokio::sync::Mutex<ModelCatalogCache>,
    /// Synchronized snapshot of cached catalog so sync observers can publish live model state.
    pub(super) cached_catalog_snapshot: Mutex<Option<ModelCatalog>>,
    /// Deduplicates asynchronous background model catalog probes started by read-only `acp_state`.
    pub(super) catalog_discovery_in_flight: AtomicBool,
    /// Shared daemon-wide version- and account-keyed Claude model catalog cache.
    pub(super) shared_catalog_cache:
        Mutex<Option<Arc<nexus_harness_claude::native::catalog_cache::ClaudeCatalogCache>>>,
    /// Account key (`acc_*` or `"host"`) for shared catalog cache lookups.
    pub(super) catalog_account_key: Mutex<String>,
    /// Claude binary version recorded at session launch so older sessions stay pinned after upgrades.
    pub(super) launch_claude_version: Mutex<Option<String>>,
    /// Launch context (`cwd` + `env`) used to probe the installed Claude CLI.
    pub(super) probe_context: Mutex<ClaudeProbeContext>,
    /// Optional persistence callback invoked once when a model/effort switch is confirmed.
    persist_model_effort: Mutex<Option<Arc<dyn Fn(String, Option<String>) + Send + Sync>>>,
    /// Optional live publisher for Gateway `session.model` push frames (`T-1161`).
    pub(super) model_state_publisher: Mutex<Option<Arc<dyn Fn(Value) + Send + Sync>>>,
    pub(super) last_published_model_state: Mutex<Option<Value>>,
    pub(super) unsubmitted_paste: Mutex<UnsubmittedPasteTracker>,
    /// The one delivery confirmation, asked before anything is typed or submitted again.
    pub(super) typed_inputs: crate::daemon::delivery_confirmation::TypedInputs,
}

#[derive(Clone)]
struct ClaudeSubagentTracker {
    runtime_id: String,
    agent_id: Option<String>,
    sink: HarnessSubagentSink,
}

const MAX_CLOSED_PROMPT_IDS: usize = 64;

fn record_closed_prompt_id(ids: &mut VecDeque<String>, prompt_id: Option<&str>) {
    let Some(prompt_id) = prompt_id.map(str::trim).filter(|id| !id.is_empty()) else {
        return;
    };
    if let Some(pos) = ids.iter().position(|existing| existing == prompt_id) {
        ids.remove(pos);
    }
    ids.push_back(prompt_id.to_owned());
    while ids.len() > MAX_CLOSED_PROMPT_IDS {
        ids.pop_front();
    }
}

fn is_verbatim_slash_compact(text: &str) -> bool {
    text.trim().split_whitespace().next() == Some("/compact")
}

/// A manual `PreCompact` is a receipt only for the `/compact` it describes: its
/// `custom_instructions` must equal that command's arguments exactly, ignoring only surrounding
/// whitespace (both empty for a bare `/compact`).
fn slash_compact_matches_instructions(text: &str, custom_instructions: Option<&str>) -> bool {
    let Some(args) = text.trim().strip_prefix("/compact") else {
        return false;
    };
    if !(args.is_empty() || args.starts_with(char::is_whitespace)) {
        return false;
    }
    args.trim() == custom_instructions.unwrap_or("").trim()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ClaudeOpenTurnStopSnapshot {
    pub(crate) end_offset: u64,
    pub(crate) session_id: Option<String>,
    pub(crate) prompt_id: Option<String>,
    pub(crate) prompt: Option<String>,
    /// Native-input fence: monotonic count of native root inputs seen at Stop. A newer native
    /// input (even in the same millisecond) invalidates the snapshot unless it positively matched
    /// this open prompt's own `prompt_id` without poisoning or marking state unknown.
    transcript_input_seq: u64,
}

struct ManualCompactFence {
    open_end_offset: Option<u64>,
    transcript_input_seq: u64,
    transcript_input_at_ms: Option<u64>,
}

pub(super) struct ClaudeActivity {
    model_switch: SwitchControl,
    model_switch_worker: bool,
    next_model_screen_check: Option<std::time::Instant>,
    revision: u64,
    pub(super) valid_owner: bool,
    pub(super) native_session: Option<String>,
    resume_seed_unconfirmed: bool,
    pub(super) offset: u64,
    /// Pre-respawn `hooks.jsonl` byte floor preserved until model reporting first resolves
    /// `Ready`, so deferred online activation still observes a fresh `SessionStart` emitted
    /// during the startup readiness window (same-ID or rotated) and preserves conflict checks
    /// (T-1130).
    hook_source_floor: u64,
    unknown: bool,
    hook_read_incomplete: bool,
    transcript_read_incomplete: bool,
    ambiguous: bool,
    pub(super) open: Option<ClaudeHookRecord>,
    open_turn_id: Option<String>,
    open_turn_origin: Option<nexus_contracts::TurnOrigin>,
    /// Bounded recent closed `prompt_id`s for the current native session so a queued
    /// `UserPromptSubmit` reusing a prior turn's `prompt_id` closes cleanly on its fresh `Stop`,
    /// while a stale/duplicate `Stop` for an already-closed `prompt_id` never closes a newer turn.
    closed_prompt_ids: VecDeque<String>,
    // Late Stop snapshots must not resurrect a task whose completion arrived first.
    finished_commands: VecDeque<String>,
    /// Bounded recent prompt ids named by a main `UserPromptSubmit` of the current native session.
    /// Claude may give the turn a new id after its submit hook ran; its `Stop` then names an id
    /// no submit ever carried.
    submitted_prompt_ids: VecDeque<String>,
    open_reused_closed_prompt_id: bool,
    /// Monotonic generation bumped on hook log rotation/truncation or native session switch so
    /// reused byte `end_offset` values never match decisions from an earlier file generation.
    hook_generation: u64,
    /// Bounded recent `UserPromptSubmit` opaque turn keys keyed by `(hook_generation, end_offset)`.
    hook_submit_turn_keys: VecDeque<(u64, u64, String)>,
    /// Bounded recent `Stop`/`StopFailure` owner decisions keyed by `(hook_generation, end_offset)`.
    hook_stop_decisions: VecDeque<(
        u64,
        u64,
        nexus_harness_claude::native::forwarder::ClaudeStopHookDecision,
    )>,
    /// Bounded recent `(prompt_id, turn_key)` pairs for closed/superseded turns so delayed
    /// transcript `Interrupted` rows can be attributed or suppressed accurately.
    closed_prompt_turn_keys: VecDeque<(String, String)>,
    /// Set by a manual `PreCompact` (an operator `/compact`, which Claude only runs between
    /// turns) and consumed by its `SessionStart(source=compact)`. Fences both the open hook
    /// submit offset and native root input state at `PreCompact`: if any newer hook submit or
    /// native input arrives before the completion, the completion must not close it. An automatic
    /// compaction runs inside a foreground turn and never ends it.
    manual_compact_pending: Option<ManualCompactFence>,
    transcript_turn: ClaudeTurnAncestry,
    /// Bounded pre-hook ancestry for a native `Input` written ~20-30 ms before `UserPromptSubmit`
    /// arrives in `hooks.jsonl`, promoted on hook match so Stop never loses the turn root (T-1781).
    pending_transcript_turn: ClaudeTurnAncestry,
    /// Root native input time never moves backward within the captured source lifetime. This
    /// survives per-prompt ancestry resets so an old copied root cannot reanchor a newer input.
    transcript_input_at_ms: Option<u64>,
    /// Monotonic count of accepted native root inputs within the captured source lifetime.
    transcript_input_seq: u64,
    fast_observation_until: Option<tokio::time::Instant>,
    adopted_idle: Option<AdoptedIdleProof>,
    model_reporting_attached: bool,
    model_source_generation: u64,
    model_reporting: Option<ClaudeModelReporter>,
    model_source_state: ModelSourceState,
    statusline_active: Option<StatuslineActiveModel>,
    last_persisted_switch_id: Option<u64>,
    compaction_seq: u64,
    last_compaction_signal: Option<ClaudeCompactionSignal>,
    pub(super) interrupted: InterruptedPromptTracker,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ModelSensitiveCaller {
    Operator,
    Bus,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ClaudeCompactionSignal {
    Started,
    Ended,
    Refused(String),
}

pub(crate) struct ClaudeModelSourceGuard<'a> {
    owner: &'a ClaudeTurnCompletion,
    armed: bool,
}
impl ClaudeModelSourceGuard<'_> {
    pub(crate) fn disarm(mut self) {
        self.armed = false;
    }
}
impl Drop for ClaudeModelSourceGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.owner
                .fail_pending_model_source("native response source wait/setup was canceled");
        }
    }
}

impl Default for ClaudeTurnCompletion {
    fn default() -> Self {
        Self::new(None, None)
    }
}

pub(super) struct PendingAcceptedInput {
    pub(super) id: u64,
    pub(super) text: String,
    pub(super) receipt_kind: InputReceiptKind,
    pub(super) observer: Arc<dyn TurnAcceptanceObserver>,
    pub(super) accepted: Arc<AtomicBool>,
    pub(super) receipt_bound: Arc<AtomicBool>,
    /// True once native evidence proves this prompt was queued into an already-running Claude
    /// turn (either `UserPromptSubmit` bound while an active foreground turn was already open, or
    /// a fresh transcript `queue-operation: enqueue` matched this registration).
    pub(super) queued_in_active_turn: Arc<AtomicBool>,
    pub(super) owner: uuid::Uuid,
    pub(super) native_session: Option<String>,
    pub(super) after_offset: u64,
    pub(super) transcript_after_offset: u64,
    pub(super) transcript_file_id: Option<String>,
    pub(super) receipt: Option<ClaudeHookRecord>,
    pub(super) accepting: bool,
    pub(super) retained_after_queue_admission: bool,
    pub(super) terminal: Arc<AtomicBool>,
    /// Wall-clock registration time (Unix nanoseconds), the baseline for transcript receipts.
    pub(super) registered_at_ns: i128,
    /// A transcript row of one native submit was credited to this input.
    pub(super) transcript_credited: bool,
    /// The hook of the submit already credited from the transcript was absorbed.
    pub(super) hook_absorbed: bool,
    /// Caller dropped its registration after transcript acceptance while the matching hook
    /// has not yet been absorbed; kept until hook absorption or `TRANSCRIPT_ACCEPTED_RETENTION`.
    pub(super) registration_dropped: bool,
    pub(super) accepted_at: Option<std::time::Instant>,
    /// First time a retained, unaccepted queue receipt was seen with no native queue row and
    /// no open turn.
    pub(super) orphan_since: Option<std::time::Instant>,
    /// Our paste is in the composer and our own Enter has not submitted it yet: no receipt may
    /// bind (an identical submit under way, such as a human-queued copy dequeued, is foreign),
    /// unless a human key landed after the paste. `Some` (with a probe of whether a human key landed after the paste) while it waits.
    pub(super) awaiting_enter: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    /// Retained as a bus input's queue receipt: bus backlog has its own capacity and never
    /// takes an operator prompt's.
    pub(super) bus_queue: bool,
    /// True while an interrupted queued bus entry is actively being re-delivered ahead of an
    /// incoming delivery.
    pub(super) redelivering: bool,
    /// Original queue receipt was superseded by a fresh bus recovery obligation and must not
    /// match new receipts or orphan independently while recovery is pending.
    pub(super) superseded_by_redelivery: bool,
    /// Optional explicit settlement outcome when a retained entry is cleanly dropped (interrupted
    /// operator prompt) or deferred back to `'notified'` (aborted bus redelivery).
    pub(super) settlement_override: Arc<Mutex<Option<Result<(), String>>>>,
    /// Original un-accepted queue receipt linked to this redelivery attempt so its settlement
    /// resolves when this redelivery reaches acceptance or fails uncertainly.
    pub(super) linked_orig: Option<(u64, Arc<Mutex<Option<Result<(), String>>>>)>,
    /// A Stop continuation gets one native key attempt, retaining the original receipt.
    pub(super) stop_release_attempted: bool,
    /// Preserve the paste-time key fence after Enter; an identical human replacement must not
    /// borrow this still-retained receipt at a later Stop.
    pub(super) stop_queue_keyed: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    pub(super) stop_queue_entered: bool,
    pub(super) stop_queue_row: Option<String>,
}

/// Immutable identity of one retained native queue input and the foreground turn stopped.
pub(crate) struct ClaudeStopQueueInput {
    id: u64,
    owner: uuid::Uuid,
    native_session: String,
    revision: u64,
    terminal_generation: u64,
    submission_generation: u64,
    pub(crate) text: String,
    pub(crate) queue_row: String,
}

// Only these two classifications identify a whole prompt. TextDelivered cannot
// distinguish different attachments, and a rewritten echo must never steal an
// exact match from another pending registration.
const RECEIPT_PASSES: [PromptReceipt; 2] = [PromptReceipt::Exact, PromptReceipt::Normalized];

impl PendingAcceptedInput {
    fn log_receipt(&self, stage: &'static str, pass: PromptReceipt) {
        // The native registration is scoped to this observation owner. The
        // acceptance observer owns the client message ID and its trace.
        tracing::debug!(
            target: "nexus::claude_receipt",
            observation_owner = %self.owner,
            pending_id = self.id,
            native_session_id = self.native_session.as_deref(),
            stage,
            normalized = pass == PromptReceipt::Normalized,
            "matched native input registration"
        );
    }

    /// Our paste waits for our own Enter and no human key landed after it: no receipt binds.
    fn awaits_our_enter(&self) -> bool {
        self.awaiting_enter.as_ref().is_some_and(|keyed| !keyed())
    }
}

/// RAII ownership for one programmatic input awaiting its native `UserPromptSubmit` fact.
/// Dropping a cancelled/failed send removes only that registration, so a later manual prompt is
/// never mistaken for the abandoned caller-bound input.
pub struct ClaudeAcceptedInputRegistration {
    pub(super) completion: Arc<ClaudeTurnCompletion>,
    pub(crate) id: u64,
    pub(super) accepted: Arc<AtomicBool>,
    receipt_bound: Arc<AtomicBool>,
    pub(super) queued_in_active_turn: Arc<AtomicBool>,
    terminal: Arc<AtomicBool>,
    settlement_override: Arc<Mutex<Option<Result<(), String>>>>,
    pub(super) remove_on_drop: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClaudeReceiptWaitOutcome {
    Accepted,
    Queued,
}

impl ClaudeAcceptedInputRegistration {
    /// Exact caller-bound native receipt, visible before its asynchronous acceptance callback.
    /// A different input's submission generation cannot satisfy this probe.
    pub(crate) fn receipt_probe(&self) -> Arc<dyn Fn() -> bool + Send + Sync> {
        let accepted = self.accepted.clone();
        let receipt_bound = self.receipt_bound.clone();
        Arc::new(move || {
            accepted.load(Ordering::SeqCst) || receipt_bound.load(Ordering::SeqCst)
        })
    }

    pub fn was_accepted(&self) -> bool {
        self.accepted.load(Ordering::SeqCst)
    }

    pub(crate) fn has_bound_receipt(&self) -> bool {
        self.receipt_bound.load(Ordering::SeqCst)
    }

    pub(crate) fn is_queued_in_active_turn(&self) -> bool {
        self.queued_in_active_turn.load(Ordering::SeqCst)
    }

    /// Mark the prompt tracked by this registration as having been written/submitted to the
    /// TUI so a subsequent Stop before reply recognizes it even after the registration drops.
    pub(crate) fn mark_delivered_to_tui(&self, was_native_queued: bool) {
        self.completion
            .mark_prompt_delivered_to_tui(self.id, was_native_queued);
    }

    /// See [`ClaudeTurnCompletion::abandon_prompt_write`].
    pub(crate) fn abandon_prompt_write(&self, marked: std::time::Instant) {
        self.completion.abandon_prompt_write(marked);
    }

    /// See [`ClaudeTurnCompletion::reserve_operator_retry`].
    pub(crate) fn reserve_operator_retry(&self, hold: Duration) {
        self.completion.reserve_operator_retry(hold);
    }

    /// Settlement for a natively queued input: resolves once its own submit record accepted it,
    /// or with outcome unknown once that can no longer happen (binding replaced, or the input
    /// left Claude's queue without a record). Take it before
    /// [`retain_after_queue_admission`](Self::retain_after_queue_admission).
    pub(crate) fn queued_settlement(&self) -> nexus_contracts::NativeQueueSettlement {
        let completion = self.completion.clone();
        let accepted = self.accepted.clone();
        let settlement_override = self.settlement_override.clone();
        let id = self.id;
        Box::pin(async move {
            loop {
                let changed = completion.notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if let Some(outcome) = settlement_override.lock().unwrap().take() {
                    return outcome;
                }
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
                    if let Some(outcome) = settlement_override.lock().unwrap().take() {
                        return outcome;
                    }
                    return if accepted.load(Ordering::SeqCst) {
                        Ok(())
                    } else {
                        Err(nexus_pty::headed_delivery_uncertain_error(
                            QUEUED_INPUT_ORPHAN_ERROR,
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

    /// Keep the registration bound to the eventual hook after a native queue receipt (an
    /// operator prompt's; see [`retain_bus_after_queue_admission`](Self::retain_bus_after_queue_admission)).
    pub(crate) fn retain_after_queue_admission(
        self,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        self.retain_queued(false)
    }

    /// [`retain_after_queue_admission`](Self::retain_after_queue_admission) for bus input: it
    /// counts against the bus capacity, never the operator's.
    pub(crate) fn retain_bus_after_queue_admission(
        self,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        self.retain_queued(true)
    }

    fn retain_queued(
        mut self,
        bus: bool,
    ) -> Result<nexus_contracts::OperatorPromptAdmission, String> {
        use nexus_contracts::OperatorPromptAdmission;
        let queue_row = self.completion.stop_queue_admission_row(self.id);
        let mut state = self.completion.activity.lock().unwrap();
        let mut inputs = self.completion.accepted_inputs.lock().unwrap();
        let pending = inputs.iter_mut().find(|pending| {
            pending.id == self.id
                && pending.native_session == state.native_session
                && !pending.superseded_by_redelivery
        });
        let Some(pending) = pending.filter(|_| state.valid_owner) else {
            return Err("native binding was replaced".into());
        };
        if self.was_accepted() || pending.transcript_credited || pending.accepting {
            state.interrupted.mark_delivered_to_tui(self.id, false);
            return Ok(OperatorPromptAdmission::Submitted);
        }
        pending.retained_after_queue_admission = true;
        pending.bus_queue = bus;
        pending.redelivering = false;
        pending.stop_queue_row = queue_row;
        state.interrupted.mark_delivered_to_tui(self.id, true);
        self.remove_on_drop = false;
        Ok(OperatorPromptAdmission::NativeQueued)
    }

    /// Operator input settles at the exact native submit callback.
    /// This neither closes an earlier turn nor claims that the queued work has finished.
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

    /// Wait up to `timeout` for native `.jsonl` acceptance, returning early with
    /// [`ClaudeReceiptWaitOutcome::Queued`] if fresh native evidence proves the prompt entered
    /// Claude's mid-turn queue while waiting.
    pub(crate) async fn wait_accepted_or_queued(
        &self,
        timeout: Duration,
    ) -> Result<ClaudeReceiptWaitOutcome, String> {
        tokio::time::timeout(timeout, async {
            loop {
                let changed = self.completion.notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if !self.completion.is_current() {
                    return Err("native binding was replaced".into());
                }
                if self.was_accepted() {
                    return Ok(ClaudeReceiptWaitOutcome::Accepted);
                }
                if self.is_queued_in_active_turn() {
                    return Ok(ClaudeReceiptWaitOutcome::Queued);
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| "native input receipt timed out; submission outcome is unknown".to_string())?
    }

    pub(crate) async fn wait_operator_accepted(
        &self,
        timeout: Duration,
        interrupt_grace: Duration,
    ) -> Result<OperatorAcceptance, String> {
        self.completion
            .wait_pending_operator_accepted(
                self.id,
                &self.accepted,
                &self.queued_in_active_turn,
                timeout,
                interrupt_grace,
            )
            .await
    }

    pub(crate) fn settle_in_flight_interrupted(
        mut self,
        reason: &str,
        composer_cleared: bool,
    ) -> Option<tokio::task::JoinHandle<()>> {
        self.remove_on_drop = false;
        self.completion
            .settle_in_flight_interrupted_operator(self.id, reason, composer_cleared)
    }

    /// Completion remains bound to this input, including when Stop and another Submit were
    /// ingested together while the caller's acceptance callback was still blocked.
    pub async fn wait(&self, timeout: Duration) -> Result<(), String> {
        tokio::time::timeout(timeout, async {
            loop {
                let changed = self.completion.notify.notified();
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

impl Drop for ClaudeAcceptedInputRegistration {
    fn drop(&mut self) {
        if self.remove_on_drop {
            self.completion.remove_accepted_input(self.id);
        }
    }
}

fn classify_adopted_hook(value: &Value, root: &str) -> Boundary {
    let record = nexus_harness_claude::native::transcript::parse_hook_record(value, 0);
    if !record.valid || record.session_id.as_deref() != Some(root) {
        return Boundary::Uncertain;
    }
    match record.kind.as_deref() {
        Some("UserPromptSubmit") => Boundary::Start(record.prompt_id),
        Some("Stop" | "StopFailure") => Boundary::Stop(record.prompt_id),
        Some("SessionStart")
            if matches!(
                value["payload"]["source"].as_str(),
                Some("resume" | "startup")
            ) =>
        {
            Boundary::Resume
        }
        Some("SessionStart") if value["payload"]["source"].as_str() == Some("compact") => {
            Boundary::CompactEnd
        }
        Some("PreCompact") => Boundary::CompactStart,
        Some("PostCompact") => Boundary::CompactEnd,
        Some("SubagentStop") => Boundary::SubagentStop,
        Some(
            "PreToolUse" | "PostToolUse" | "PostToolUseFailure" | "PermissionRequest"
            | "Notification" | "SubagentStart" | "PostModelSwitch",
        ) => Boundary::Activity,
        _ => Boundary::Uncertain,
    }
}

impl ClaudeTurnCompletion {
    #[cfg(test)]
    pub(crate) fn record_test_operator_report_by(&self, at: std::time::Instant) {
        *self.last_operator_report_by.lock().unwrap() = Some(at);
    }

    #[cfg(test)]
    pub(crate) fn test_operator_report_by(&self) -> Option<std::time::Instant> {
        *self.last_operator_report_by.lock().unwrap()
    }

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
            transcript_queue: Mutex::new(ClaudeTranscriptQueueState::default()),
            transcript_row_fence: Mutex::new(RowIdentityFence::default()),
            activity: Arc::new(Mutex::new(ClaudeActivity {
                model_switch: Default::default(),
                model_switch_worker: false,
                next_model_screen_check: None,
                revision: 0,
                valid_owner: true,
                native_session,
                resume_seed_unconfirmed: false,
                offset,
                hook_source_floor: offset,
                unknown: true,
                hook_read_incomplete: false,
                transcript_read_incomplete: false,
                ambiguous: false,
                open: None,
                open_turn_id: None,
                open_turn_origin: None,
                closed_prompt_ids: VecDeque::new(),
                finished_commands: VecDeque::new(),
                submitted_prompt_ids: VecDeque::new(),
                open_reused_closed_prompt_id: false,
                hook_generation: 0,
                hook_submit_turn_keys: VecDeque::new(),
                hook_stop_decisions: VecDeque::new(),
                closed_prompt_turn_keys: VecDeque::new(),
                manual_compact_pending: None,
                transcript_turn: ClaudeTurnAncestry::default(),
                pending_transcript_turn: ClaudeTurnAncestry::default(),
                transcript_input_at_ms: None,
                transcript_input_seq: 0,
                fast_observation_until: None,
                adopted_idle: None,
                model_reporting_attached: false,
                model_source_generation: 0,
                model_reporting: None,
                model_source_state: ModelSourceState::Legacy,
                statusline_active: None,
                last_persisted_switch_id: None,
                compaction_seq: 0,
                last_compaction_signal: None,
                interrupted: InterruptedPromptTracker::new(),
            })),
            generation: AtomicU64::new(0),
            notify: tokio::sync::Notify::new(),
            submission_generation: AtomicU64::new(0),
            submission_notify: tokio::sync::Notify::new(),
            receipt_poll_wake: tokio::sync::Notify::new(),
            model_source_notify: tokio::sync::Notify::new(),
            next_accepted_input_id: AtomicU64::new(0),
            accepted_inputs: Mutex::new(VecDeque::new()),
            operator_waiting: std::sync::atomic::AtomicUsize::new(0),
            operator_notify: tokio::sync::Notify::new(),
            question_probe: Mutex::new(None),
            queue_probe: Mutex::new(None),
            composer_probe: Mutex::new(None),
            key_seq_probe: Mutex::new(None),
            operator_retry_until: Mutex::new(None),
            #[cfg(test)]
            last_operator_report_by: Mutex::new(None),
            bus_lane_putbacks: Arc::new(AtomicU64::new(0)),
            setup_kick: Mutex::new(None),
            subagents: Mutex::new(None),
            model_catalog: tokio::sync::Mutex::new(ModelCatalogCache::default()),
            cached_catalog_snapshot: Mutex::new(None),
            catalog_discovery_in_flight: AtomicBool::new(false),
            shared_catalog_cache: Mutex::new(None),
            catalog_account_key: Mutex::new(
                nexus_harness_claude::native::catalog_cache::HOST_ACCOUNT_KEY.to_owned(),
            ),
            launch_claude_version: Mutex::new(None),
            probe_context: Mutex::new(ClaudeProbeContext::default()),
            persist_model_effort: Mutex::new(None),
            model_state_publisher: Mutex::new(None),
            last_published_model_state: Mutex::new(None),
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

    /// Construct a respawn owner seeded with the `--resume <id>` argument. Until the fresh
    /// `SessionStart` after the pre-respawn hook offset confirms the active session ID, a single
    /// unambiguous fresh `SessionStart` may supersede the seed (for example on resume rotation).
    pub(crate) fn for_resume(resume_seed: Option<String>, hook_log: Option<PathBuf>) -> Self {
        let instance = Self {
            resume_root: resume_seed.clone(),
            ..Self::new(resume_seed, hook_log)
        };
        {
            let mut state = instance.activity.lock().unwrap();
            state.resume_seed_unconfirmed = state.native_session.is_some();
        }
        instance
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
    /// has not pasted yet. The returned ticket is held until the operator owns the lane. A
    /// retried Lens prompt's reserved place is kept: only a Lens prompt ends it
    /// ([`lock_operator_prompt_input`](Self::lock_operator_prompt_input)).
    pub(crate) async fn lock_operator_input(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_operator_lane(false).await
    }

    /// Explicit Stop never waits behind a delivery. If the lane is held, its caller may use
    /// the existing raw-key fence after separately proving the model-switch state is quiet.
    /// This does not consume a retried prompt's reserved place or enqueue another waiter.
    pub(crate) fn try_lock_operator_input(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.input_lane.clone().try_lock_owned().ok()
    }

    /// A Lens prompt takes the input lane as [`lock_operator_input`](Self::lock_operator_input);
    /// a retried prompt has its lane again, so the reserved place ends.
    pub(crate) async fn lock_operator_prompt_input(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_operator_lane(true).await
    }

    async fn lock_operator_lane(&self, prompt: bool) -> tokio::sync::OwnedMutexGuard<()> {
        struct Ticket<'a>(&'a ClaudeTurnCompletion);
        impl Drop for Ticket<'_> {
            fn drop(&mut self) {
                self.0.operator_waiting.fetch_sub(1, Ordering::SeqCst);
                self.0.operator_notify.notify_waiters();
            }
        }
        self.operator_waiting.fetch_add(1, Ordering::SeqCst);
        let ticket = Ticket(self);
        let lane = self.input_lane.clone().lock_owned().await;
        if prompt {
            // A Lens prompt being retried has its lane again: its reserved place ends.
            self.operator_retry_until.lock().unwrap().take();
        }
        drop(ticket);
        lane
    }

    /// Keep the next operator prompt's place ahead of bus input for `hold`: a Lens prompt whose
    /// held delivery ended with nothing submitted is put back to pending with a backoff, and
    /// bus input must not take the lane first meanwhile. Ends when a Lens prompt takes the
    /// lane; a shorter hold never cuts a longer one short.
    pub(crate) fn reserve_operator_retry(&self, hold: Duration) {
        extend_reserve(&self.operator_retry_until, hold);
        self.operator_notify.notify_waiters();
    }

    /// How long a retried Lens prompt's reserved place still lasts.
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

    /// Bus input lane: yields to every operator prompt that is waiting (or keeps its place for a
    /// retry), before and after it acquires the lane. Never held while waiting for the harness
    /// to become idle.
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

    /// The harness UI is asking a question or permission for this session.
    pub(crate) fn question_open(&self) -> bool {
        let probe = self.question_probe.lock().unwrap().clone();
        probe.is_some_and(|probe| probe())
    }

    /// An operator prompt is waiting for the input lane and has not been written yet (or a
    /// retried one keeps its place: [`reserve_operator_retry`](Self::reserve_operator_retry)).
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

    pub(crate) fn transcript_native_queue_entries(&self) -> Option<Vec<String>> {
        self.transcript_queue.lock().unwrap().entries()
    }

    fn native_queue_rows(&self) -> Option<Vec<String>> {
        if let Some(entries) = self.transcript_native_queue_entries() {
            return Some(entries);
        }
        let probe = self.queue_probe.lock().unwrap().clone();
        probe.and_then(|probe| probe())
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

    /// Bind the native admission's single queue row to its original owned paste/Enter. The
    /// driver already proved queue growth for this input; this additional witness never grants
    /// authority to a merely visible row. Read screen/key probes outside the registry lock.
    fn stop_queue_admission_row(&self, id: u64) -> Option<String> {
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
        let rows = self.native_queue_rows()?;
        let [row] = rows.as_slice() else {
            return None;
        };
        (nexus_harness_claude::native::input_recovery::queue_entry_shows_with_kind(
            row, &text, &kind,
        ) || queue_preview_prefix(&text, row).is_some())
        .then(|| row.clone())
    }

    /// Stop captures an unchanged receipt-bound native admission, including an opaque paste
    /// row. Opaque rows authorize only the native chord; returned composer Enter stays literal.
    pub(crate) fn capture_stop_queue_input(&self, row: &str) -> Option<ClaudeStopQueueInput> {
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
            || pending.native_session.as_deref() != Some(native_session.as_str())
            || !pending.retained_after_queue_admission
            || pending.stop_release_attempted
            || !pending
                .stop_queue_keyed
                .as_ref()
                .is_some_and(|keyed| !keyed())
            || pending.stop_queue_row.as_deref() != Some(row)
        {
            return None;
        }
        Some(ClaudeStopQueueInput {
            id: pending.id,
            owner: self.owner,
            native_session,
            revision: state.revision,
            terminal_generation: self.snapshot(),
            submission_generation: self.submission_snapshot(),
            text: pending.text.clone(),
            queue_row: row.to_owned(),
        })
    }

    pub(crate) fn stop_queue_input_pending(&self, captured: &ClaudeStopQueueInput) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner
            && !state.unknown
            && !state.ambiguous
            && captured.owner == self.owner
            && state.native_session.as_deref() == Some(captured.native_session.as_str())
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

    /// Called under the raw/key/input-generation fences. Native fact ingestion cannot move
    /// this owner to a successor between the terminal check and enqueueing the one allowed key.
    /// `generation` advances only on a matched native terminal, while every successor submit
    /// advances `submission_generation`; a later unrelated idle fact cannot authorize this key.
    pub(crate) fn with_stopped_queue_input<T>(
        &self,
        captured: &ClaudeStopQueueInput,
        write: impl FnOnce() -> Option<T>,
    ) -> Option<T> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner
            || state.unknown
            || state.ambiguous
            || state.open.is_some()
            || captured.owner != self.owner
            || state.native_session.as_deref() != Some(captured.native_session.as_str())
            || state.revision <= captured.revision
            || self.snapshot() <= captured.terminal_generation
            || self.submission_snapshot() != captured.submission_generation
            || state.model_switch.blocks_prompt()
            || state.model_switch.blocked_by_old_command()
            || state.model_switch.composer_check_active(std::time::Instant::now())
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

    pub(crate) fn set_composer_probe(&self, probe: Arc<dyn Fn(&str) -> bool + Send + Sync>) {
        *self.composer_probe.lock().unwrap() = Some(probe);
    }

    pub(crate) fn set_key_seq_probe(&self, probe: Arc<dyn Fn() -> u64 + Send + Sync>) {
        *self.key_seq_probe.lock().unwrap() = Some(probe);
    }

    pub(super) fn current_key_seq(&self) -> Option<u64> {
        let probe = self.key_seq_probe.lock().unwrap().clone();
        probe.map(|probe| probe())
    }

    pub(super) fn snapshot_transcript_tail_for_registration(&self) -> (u64, Option<String>) {
        let source = self.transcript_source.lock().unwrap().clone();
        match source {
            Some((path, cached_id, cached_len)) => match std::fs::symlink_metadata(&path) {
                Ok(meta) if meta.file_type().is_file() => (meta.len(), Some(file_identity(&meta))),
                Ok(_) => (cached_len, cached_id),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (0, None),
                Err(_) => (cached_len, cached_id),
            },
            None => (0, None),
        }
    }

    pub(super) fn current_hook_offset(&self, state: &ClaudeActivity) -> u64 {
        self.hook_log
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(state.offset, |m| m.len().max(state.offset))
    }

    /// Claude's composer shows `text` (or a paste placeholder that may stand for it).
    pub(super) fn composer_shows(&self, text: &str) -> bool {
        let probe = self.composer_probe.lock().unwrap().clone();
        probe.is_some_and(|probe| probe(text))
    }

    /// Drop retained queue receipts whose input can no longer be in Claude's native queue: no
    /// queue row is visible above a readable composer, for [`RETAINED_QUEUE_ORPHAN_GRACE`] (known
    /// idle) or [`RETAINED_QUEUE_UNKNOWN_TURN_GRACE`]. No time counts while a question or
    /// permission is open, while the composer or its queue cannot be read (a dialog in its place,
    /// an unreadable frame), or while the composer shows the input's text again (Claude's Esc or
    /// the operator's Up can move queued input back into it): the input may still be delivered.
    /// Their settlements resolve as outcome unknown. Returns whether any was dropped.
    pub(crate) fn sweep_retained_queue_receipts(&self) -> bool {
        // Known idle: the short grace. An unknown or adopted turn may still hold the queue.
        // Unknown or busy, the grace is far longer: see [`RETAINED_QUEUE_UNKNOWN_TURN_GRACE`].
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
        // Read before the registry lock: the probe reads the screen.
        let back_in_composer: Vec<u64> = if rows.is_some() {
            self.accepted_inputs
                .lock()
                .unwrap()
                .iter()
                .filter(|pending| {
                    pending.owner == self.owner
                        && pending.retained_after_queue_admission
                        && !pending.superseded_by_redelivery
                })
                .map(|pending| {
                    (
                        pending.id,
                        pending.receipt_kind.clone(),
                        pending.text.clone(),
                    )
                })
                .collect::<Vec<_>>()
                .into_iter()
                .filter(|(_, kind, text)| !queue_keeps(kind, text) && self.composer_shows(text))
                .map(|(id, _, _)| id)
                .collect()
        } else {
            Vec::new()
        };
        if !back_in_composer.is_empty() {
            let key_mark = self.current_key_seq();
            let mut state = self.activity.lock().unwrap();
            state
                .interrupted
                .mark_back_in_composer(&back_in_composer, key_mark);
        }
        let grace = if self.bus_idle() {
            RETAINED_QUEUE_ORPHAN_GRACE
        } else {
            RETAINED_QUEUE_UNKNOWN_TURN_GRACE
        };
        let now = std::time::Instant::now();
        let removed = {
            let mut inputs = self.accepted_inputs.lock().unwrap();
            let before = inputs.len();
            let mut orphan_links = Vec::new();
            inputs.retain_mut(|pending| {
                if pending.owner != self.owner
                    || !pending.retained_after_queue_admission
                    || pending.superseded_by_redelivery
                    || pending.accepting
                    || pending.accepted.load(Ordering::SeqCst)
                    // Its own record arrived; only the acceptance callback is pending.
                    || pending.receipt.is_some()
                {
                    return true;
                }
                if queue_keeps(&pending.receipt_kind, &pending.text)
                    || back_in_composer.contains(&pending.id)
                {
                    pending.orphan_since = None;
                    return true;
                }
                let since = *pending.orphan_since.get_or_insert(now);
                let keep = now.duration_since(since) < grace;
                if !keep {
                    if let Some(link) = pending.linked_orig.take() {
                        orphan_links.push(link);
                    }
                }
                keep
            });
            for (orig_id, orig_override) in orphan_links {
                *orig_override.lock().unwrap() = Some(Err(nexus_pty::headed_delivery_uncertain_error(
                    QUEUED_INPUT_ORPHAN_ERROR,
                )));
                inputs.retain(|pending| pending.id != orig_id);
            }
            inputs.len() < before
        };
        if removed {
            self.notify.notify_waiters();
        }
        removed
    }

    /// Check before any native write while holding the input lane used for queue admission.
    /// The cap counts only while Claude shows a native queue row (or the screen is unknown):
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

    pub(crate) fn begin_model_source(&self) -> ClaudeModelSourceGuard<'_> {
        let mut state = self.activity.lock().unwrap();
        if matches!(state.model_source_state, ModelSourceState::Legacy) {
            state.model_source_state = ModelSourceState::Pending;
        }
        ClaudeModelSourceGuard {
            owner: self,
            armed: true,
        }
    }

    fn fail_pending_model_source(&self, cause: &str) {
        let mut state = self.activity.lock().unwrap();
        if matches!(state.model_source_state, ModelSourceState::Pending) {
            state.model_reporting.take();
            state.model_source_state = ModelSourceState::Unavailable(cause.into());
        }
        drop(state);
        self.model_source_notify.notify_waiters();
    }

    /// Initial source readiness only, not prompt delivery or model evidence. Legacy owners do
    /// not wait. Cancellation/timeout revokes the captured pending claim, never a replacement.
    #[allow(dead_code)]
    pub(crate) async fn wait_for_model_source(&self, budget: Duration) -> Result<(), String> {
        self.wait_for_model_source_with_setup_probe(budget, || None)
            .await
    }

    /// Initial source readiness with setup/sign-in screen awareness.
    ///
    /// If `setup_probe` observes an interactive setup/sign-in/onboarding screen before or while
    /// waiting on `ModelSourceState::Pending` (a fresh headed launch does not emit
    /// `SessionStart` until onboarding completes), this defers immediately with
    /// `headed_operator_action_deferred_error(action)` and disarms the guard WITHOUT calling
    /// `fail_pending_model_source`, keeping `ModelSourceState::Pending` intact so `SessionStart`
    /// resolves it to `Ready` once setup completes.
    pub(crate) async fn wait_for_model_source_with_setup_probe<F>(
        &self,
        budget: Duration,
        mut setup_probe: F,
    ) -> Result<(), String>
    where
        F: FnMut() -> Option<&'static str>,
    {
        if let Some(action) = setup_probe() {
            return Err(nexus_pty::headed_operator_action_deferred_error(action));
        }
        let guard = ClaudeModelSourceGuard {
            owner: self,
            armed: true,
        };
        let deadline = tokio::time::Instant::now() + budget;
        let poll_slice = Duration::from_millis(DEFAULT_CLAUDE_NATIVE_FORWARDER_POLL_MS.min(200));
        loop {
            if let Some(action) = setup_probe() {
                guard.disarm();
                return Err(nexus_pty::headed_operator_action_deferred_error(action));
            }
            let changed = self.model_source_notify.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return Err("native binding was replaced".into());
                }
                match &state.model_source_state {
                    ModelSourceState::Legacy | ModelSourceState::Ready => {
                        guard.disarm();
                        return Ok(());
                    }
                    ModelSourceState::Unavailable(cause) => return Err(cause.clone()),
                    ModelSourceState::Pending => {
                        if state.model_reporting.as_ref().is_some_and(|reporter| {
                            !reporter
                                .reporting
                                .sink()
                                .accepts_profile(reporter.reporting.profile().identity())
                        }) {
                            return Err("captured native model claim is unavailable".into());
                        }
                    }
                }
            }
            if tokio::time::Instant::now() >= deadline {
                if let Some(action) = setup_probe() {
                    guard.disarm();
                    return Err(nexus_pty::headed_operator_action_deferred_error(action));
                }
                self.fail_pending_model_source("native response source readiness timed out");
                return Err("native response source readiness timed out".into());
            }
            // Coordinator close has no native notification subscription. Bound that detection
            // by the existing forwarder cadence (capped at 200ms so newly painted setup screens
            // defer promptly), without resampling source authority here.
            tokio::select! {
                _ = &mut changed => {},
                _ = tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + poll_slice)) => {},
            }
        }
    }

    #[doc(hidden)]
    pub fn set_model_source_pending_for_test(&self) {
        let mut state = self.activity.lock().unwrap();
        state.model_source_state = ModelSourceState::Pending;
    }

    #[doc(hidden)]
    pub fn resolve_model_source_ready_for_test(&self) {
        let mut state = self.activity.lock().unwrap();
        state.model_source_state = ModelSourceState::Ready;
        drop(state);
        self.model_source_notify.notify_waiters();
    }

    #[doc(hidden)]
    pub fn is_model_source_pending_for_test(&self) -> bool {
        matches!(
            self.activity.lock().unwrap().model_source_state,
            ModelSourceState::Pending
        )
    }

    pub(crate) fn attach_model_reporting(
        &self,
        reporting: nexus_agent::adapter::NativeModelReporting,
        source: ClaudeModelSource,
    ) -> bool {
        let (attached, resolved) = self.attach_model_reporting_deferred(reporting, source);
        if resolved {
            self.notify_model_state();
        }
        attached
    }

    /// Attach model reporting while caller holds external supervisor exclusion, returning
    /// `(attached, should_notify_model_state)` so the caller can publish outside all locks.
    pub(crate) fn attach_model_reporting_deferred(
        &self,
        reporting: nexus_agent::adapter::NativeModelReporting,
        source: ClaudeModelSource,
    ) -> (bool, bool) {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner
            || state.model_reporting_attached
            || matches!(state.model_source_state, ModelSourceState::Unavailable(_))
            || !reporting
                .sink()
                .accepts_profile(reporting.profile().identity())
        {
            return (false, false);
        }
        state.transcript_turn = ClaudeTurnAncestry::default();
        state.pending_transcript_turn = ClaudeTurnAncestry::default();
        state.transcript_input_at_ms = None;
        state.transcript_input_seq = 0;
        state.model_reporting_attached = true;
        state.model_source_generation = state.model_source_generation.wrapping_add(1);
        state.model_source_state = ModelSourceState::Pending;
        state.model_reporting = Some(ClaudeModelReporter {
            reporting,
            offset: 0,
            source: None,
            pending: Some(source),
            messages: HashSet::new(),
            message_bytes: 0,
            usage_messages: HashSet::new(),
            usage_message_bytes: 0,
            last_statusline: None,
        });
        let resolved = self.resolve_model_source(&mut state);
        let attached = !matches!(state.model_source_state, ModelSourceState::Unavailable(_));
        (attached, resolved)
    }

    pub(crate) fn capture_model_source(
        &self,
        paths: &ClaudeNativeBridgePaths,
        stored_source: Option<(&str, &std::path::Path)>,
    ) -> std::io::Result<ClaudeModelSource> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return Err(std::io::Error::other("captured native owner was replaced"));
        }
        let (root, offset, allow_resume_rotation) = (
            state.native_session.clone(),
            if state.model_reporting_attached {
                state.offset
            } else {
                state.hook_source_floor
            },
            state.resume_seed_unconfirmed,
        );
        drop(state);
        let selected = if allow_resume_rotation {
            nexus_harness_claude::native::model_reporting::capture_response_source_for_resume(
                &paths.hook_log_path,
                offset,
                root.as_deref(),
                stored_source,
            )?
        } else {
            nexus_harness_claude::native::model_reporting::capture_response_source(
                &paths.hook_log_path,
                offset,
                root.as_deref(),
                stored_source,
            )?
        };
        Ok(match selected {
            Some(source) => ClaudeModelSource::Ready(source),
            None => ClaudeModelSource::Pending {
                hook_path: paths.hook_log_path.clone(),
                after_offset: offset,
                root,
                stored: stored_source.map(|(root, path)| (root.into(), path.to_owned())),
                allow_resume_rotation,
            },
        })
    }

    /// Keep sidecar schema knowledge with the native source owner, outside shared app assembly.
    pub(crate) async fn capture_stored_model_source(
        &self,
        store: &Store,
        runtime: &SessionId,
        paths: &ClaudeNativeBridgePaths,
    ) -> Result<ClaudeModelSource, NexusError> {
        let native = ClaudeRuntimeStateRepo::new(store)
            .find_by_runtime_id(runtime)
            .await?;
        let stored = native.as_ref().and_then(|state| {
            state
                .claude_session_id
                .as_deref()
                .zip(state.transcript_path.as_deref())
        });
        self.capture_model_source(paths, stored).map_err(|error| {
            NexusError::Internal(format!("capture native response source: {error}"))
        })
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
        *self.subagents.lock().unwrap() = Some(ClaudeSubagentTracker {
            runtime_id,
            agent_id,
            sink: HarnessSubagentSink::claude(registry),
        });
    }

    pub fn clear_tracked_subagents(&self) {
        if let Some(tracker) = self.subagents.lock().unwrap().clone() {
            tracker.sink.clear_all(&tracker.runtime_id);
        }
    }

    pub(crate) fn close_model_reporting(&self) {
        let mut state = self.activity.lock().unwrap();
        state.model_reporting.take();
        if matches!(state.model_source_state, ModelSourceState::Pending) {
            state.model_source_state = ModelSourceState::Unavailable(
                "native response source was closed before readiness".into(),
            );
        }
        drop(state);
        self.model_source_notify.notify_waiters();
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

    fn snapshot_model_checkpoint(
        &self,
    ) -> Option<(
        u64,
        nexus_harness_claude::native::model_reporting::ClaudeTranscriptCheckpoint,
    )> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return None;
        }
        let checkpoint = state
            .model_reporting
            .as_ref()
            .and_then(|reporter| reporter.source.as_ref())
            .filter(|cp| !cp.is_missing() && cp.byte_floor() > 0)?
            .clone();
        Some((state.model_source_generation, checkpoint))
    }

    fn revoke_model_reporting_if_generation(&self, generation: u64) {
        let mut state = self.activity.lock().unwrap();
        if state.model_source_generation == generation {
            state.model_reporting.take();
        }
    }

    /// Run a full-prefix continuity check against the currently active transcript checkpoint and
    /// revoke model reporting fail-closed if it disagrees. Returns `true` if verified (or no
    /// active checkpoint), `false` if a mismatch caused revocation.
    pub fn verify_model_source_full_prefix(&self) -> bool {
        let Some((generation, checkpoint)) = self.snapshot_model_checkpoint() else {
            return true;
        };
        if checkpoint.verify_full_prefix() {
            return true;
        }
        self.revoke_model_reporting_if_generation(generation);
        false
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
        if matches!(state.model_source_state, ModelSourceState::Unavailable(_)) {
            state.model_source_state = ModelSourceState::Legacy;
        }
        true
    }

    // Called only under captured activity exclusion. Never resolves another completion owner,
    // and never invokes `notify_model_state()` while `self.activity` is locked; returns whether
    // model source state transitioned so the caller notifies after dropping the mutex guard.
    fn resolve_model_source(&self, state: &mut ClaudeActivity) -> bool {
        let Some(reporter) = state.model_reporting.as_mut() else {
            return false;
        };
        let Some(pending) = reporter.pending.take() else {
            return false;
        };
        let selected = if !reporter
            .reporting
            .sink()
            .accepts_profile(reporter.reporting.profile().identity())
        {
            Err(std::io::Error::other(
                "captured native model claim is unavailable",
            ))
        } else {
            match pending {
                ClaudeModelSource::Ready(source) => Ok(Some(source)),
                ClaudeModelSource::Pending {
                    ref hook_path,
                    after_offset,
                    ref root,
                    ref stored,
                    allow_resume_rotation,
                } => {
                    let stored_ref = stored
                        .as_ref()
                        .map(|(root, path)| (root.as_str(), path.as_path()));
                    let result = if allow_resume_rotation {
                        nexus_harness_claude::native::model_reporting::capture_response_source_for_resume(
                            hook_path,
                            after_offset,
                            root.as_deref(),
                            stored_ref,
                        )
                    } else {
                        nexus_harness_claude::native::model_reporting::capture_response_source(
                            hook_path,
                            after_offset,
                            root.as_deref(),
                            stored_ref,
                        )
                    };
                    if matches!(result, Ok(None)) {
                        reporter.pending = Some(pending);
                    }
                    result
                }
            }
        };
        match selected {
            Ok(None) => return false,
            Ok(Some(source))
                if (state.resume_seed_unconfirmed
                    || state
                        .native_session
                        .as_deref()
                        .is_none_or(|root| root == source.root()))
                    && reporter.reporting.sink().bind_native_root(source.root()) =>
            {
                if state.native_session.as_deref() != Some(source.root()) {
                    state.native_session = Some(source.root().into());
                    state.revision += 1;
                }
                state.resume_seed_unconfirmed = false;
                state.hook_source_floor = state.offset;
                let source = source.into_checkpoint();
                reporter.offset = source.byte_floor();
                reporter.source = Some(source);
                state.model_source_state = ModelSourceState::Ready;
            }
            result => {
                let cause = result.err().map_or_else(
                    || "captured native source owner mismatch".into(),
                    |e| e.to_string(),
                );
                state.model_reporting.take();
                state.model_source_state = ModelSourceState::Unavailable(cause);
            }
        }
        self.model_source_notify.notify_waiters();
        true
    }

    /// One atomic, binding-owned snapshot. Ambiguous/truncated facts remain unknown even when
    /// an older open record is retained for conservative existing completion waits.
    pub fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        use nexus_contracts::{TurnObservation, TurnObservationStamp, TurnState};
        let state = self.activity.lock().unwrap();
        let adopted_proof_stale = state
            .adopted_idle
            .as_ref()
            .is_some_and(|proof| !proof.is_current());
        let has_open =
            state.valid_owner && !state.unknown && !adopted_proof_stale && state.open.is_some();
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
            turn_id: if has_open {
                state.open_turn_id.clone()
            } else {
                None
            },
            turn_origin: if has_open {
                state.open_turn_origin
            } else {
                None
            },
            ..Default::default()
        }
    }
    pub(crate) fn for_adoption(hook_log: Option<PathBuf>) -> Self {
        Self {
            adopting: true,
            ..Self::new(None, hook_log)
        }
    }
    pub fn owner_id(&self) -> uuid::Uuid {
        self.owner
    }
    pub fn has_open_turn(&self) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner && state.open.is_some()
    }

    /// Wait for Claude's own hooks/transcript to confirm the turn is idle, waking directly on
    /// `self.notify` with no polling loop.
    pub(crate) async fn wait_for_stop_idle(&self, window: Duration) -> Result<bool, String> {
        let deadline = tokio::time::Instant::now() + window;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return Err("native binding was replaced".into());
                }
                if !state.unknown
                    && state.open.is_none()
                    && state
                        .adopted_idle
                        .as_ref()
                        .is_none_or(AdoptedIdleProof::is_current)
                {
                    return Ok(true);
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return Err("native binding was replaced".into());
                }
                return Ok(!state.unknown
                    && state.open.is_none()
                    && state
                        .adopted_idle
                        .as_ref()
                        .is_none_or(AdoptedIdleProof::is_current));
            }
        }
    }

    pub(crate) fn compaction_seq(&self) -> u64 {
        self.activity.lock().unwrap().compaction_seq
    }

    #[cfg(test)]
    pub(crate) fn expire_model_switch_at(&self, now: std::time::Instant) -> bool {
        let mut state = self.activity.lock().unwrap();
        let expired = state.model_switch.expire_holding_state_if_due(now);
        if expired {
            state.revision += 1;
        }
        expired
    }

    /// Wait for Claude's own compaction hook or transcript refusal after `after_seq`, waking
    /// directly on `self.notify` with no polling loop.
    pub(crate) async fn wait_for_compaction_sign(
        &self,
        after_seq: u64,
        window: Duration,
    ) -> Result<Option<ClaudeCompactionSignal>, String> {
        let deadline = tokio::time::Instant::now() + window;
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return Err("native binding was replaced".into());
                }
                if state.compaction_seq > after_seq {
                    return Ok(state.last_compaction_signal.clone());
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return Err("native binding was replaced".into());
                }
                if state.compaction_seq > after_seq {
                    return Ok(state.last_compaction_signal.clone());
                }
                return Ok(None);
            }
        }
    }
    pub(crate) fn open_turn_snapshot_for_stop(&self) -> Option<ClaudeOpenTurnStopSnapshot> {
        let state = self.activity.lock().unwrap();
        if !state.valid_owner
            || state.ambiguous
            || state.resume_seed_unconfirmed
            || state.unknown
            || state.transcript_turn.exhausted
        {
            return None;
        }
        let open = state.open.as_ref()?;
        Some(ClaudeOpenTurnStopSnapshot {
            end_offset: open.end_offset,
            session_id: open.session_id.clone(),
            prompt_id: open.prompt_id.clone(),
            prompt: open.prompt.clone(),
            transcript_input_seq: state.transcript_input_seq,
        })
    }
    pub(crate) fn has_open_turn_at(&self, end_offset: u64) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner
            && !state.ambiguous
            && !state.resume_seed_unconfirmed
            && !state.unknown
            && !state.transcript_turn.exhausted
            && state
                .open
                .as_ref()
                .is_some_and(|open| open.end_offset == end_offset)
    }
    /// Close an exact open foreground turn after an explicit Stop (`Esc`) aborted a pre-assistant
    /// Claude turn (where Claude emits neither a `Stop` hook nor an `Interrupted` transcript row,
    /// clears `esc to interrupt`, and returns the open turn's own prompt into the composer under
    /// unchanged human keystrokes).
    pub(crate) fn close_interrupted_open_turn_returned_to_composer(
        &self,
        snapshot: &ClaudeOpenTurnStopSnapshot,
    ) -> bool {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner
            || state.ambiguous
            || state.resume_seed_unconfirmed
            || state.unknown
            || state.transcript_turn.exhausted
        {
            return false;
        }
        let matches_open = state.open.as_ref().is_some_and(|open| {
            open.end_offset == snapshot.end_offset
                && open.session_id == snapshot.session_id
                && open.prompt_id == snapshot.prompt_id
        });
        if !matches_open {
            return false;
        }
        // If a native input reached the transcript after the Stop snapshot was taken, it is
        // compatible with closing this turn only when it positively matched the captured open
        // prompt's own `prompt_id` (a delayed first native root for the same prompt). Any other
        // or unidentifiable native input fails closed.
        if state.transcript_input_seq != snapshot.transcript_input_seq {
            let matched_open_root = snapshot.prompt_id.is_some()
                && state.transcript_turn.prompt_id == snapshot.prompt_id
                && !state.transcript_turn.nodes.is_empty();
            if !matched_open_root {
                return false;
            }
        }
        let Some(open) = state.open.take() else {
            return false;
        };
        state.open_turn_id = None;
        state.open_turn_origin = None;
        state.unknown = false;
        state.ambiguous = false;
        state.transcript_turn = ClaudeTurnAncestry::default();
        state.revision = state.revision.saturating_add(1);
        let inputs = self.accepted_inputs.lock().unwrap();
        for pending in inputs.iter() {
            if pending.receipt.as_ref().is_some_and(|receipt| {
                receipt.session_id == open.session_id
                    && receipt.prompt_id == open.prompt_id
                    && receipt.end_offset <= open.end_offset
            }) {
                pending.terminal.store(true, Ordering::SeqCst);
            }
        }
        drop(inputs);
        drop(state);
        self.signal();
        self.submission_notify.notify_waiters();
        true
    }
    pub fn is_unknown(&self) -> bool {
        self.activity.lock().unwrap().unknown
    }
    pub fn invalidate(&self) {
        let raw_write = self.raw_write_lane.lock().unwrap();
        let mut state = self.activity.lock().unwrap();
        if state.valid_owner {
            state.valid_owner = false;
            state.revision += 1;
        }
        // Revoke under the same activity exclusion as native model dispatch. No late current
        // owner lookup, async wait, or change to the native input/terminal policy.
        state.model_reporting.take();
        state.interrupted.retire_settled_operator_prompts();
        self.accepted_inputs
            .lock()
            .unwrap()
            .retain(|pending| !pending.retained_after_queue_admission);
        drop(state);
        drop(raw_write);
        self.clear_tracked_subagents();
        self.notify.notify_waiters();
        self.submission_notify.notify_waiters();
        self.receipt_poll_wake.notify_waiters();
        self.model_source_notify.notify_waiters();
        self.notify_model_state();
    }
    pub(crate) fn attach_resume_identity(&self, native_session: Option<String>) {
        let mut changed = false;
        {
            let mut state = self.activity.lock().unwrap();
            if self.adopting && state.valid_owner && state.native_session.is_none() {
                changed = native_session.is_some();
                state.revision += u64::from(changed);
                state.native_session = native_session;
            }
        }
        if changed {
            self.notify_model_state();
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
                let mut state = self.activity.lock().unwrap();
                if state.valid_owner
                    && state.revision == revision
                    && self.hook_log.lock().unwrap().as_deref() == Some(path)
                    && proof.is_current()
                {
                    state.adopted_idle = Some(proof);
                    state.open = None;
                    state.open_turn_id = None;
                    state.open_turn_origin = None;
                    state.unknown = false;
                    state.ambiguous = false;
                }
            }
            AdoptedTurnTail::ForegroundIdle(_) => {}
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
                let parsed = nexus_harness_claude::native::transcript::parse_hook_record(
                    &record, end_offset,
                );
                if !parsed.valid
                    || parsed.kind.as_deref() != Some("UserPromptSubmit")
                    || parsed.session_id.as_deref() != Some(root.as_str())
                {
                    return;
                }
                let transcript_path = record
                    .pointer("/payload/transcript_path")
                    .or_else(|| record.get("transcript_path"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .map(PathBuf::from)
                    .or_else(|| {
                        self.transcript_source
                            .lock()
                            .unwrap()
                            .as_ref()
                            .map(|(p, _, _)| p.clone())
                    });
                let confirmed_ended_in_transcript = transcript_path.as_deref().is_some_and(|tp| {
                    claude_transcript_confirms_prompt_ended(tp, &root, parsed.prompt_id.as_deref())
                });
                let mut state = self.activity.lock().unwrap();
                if !state.valid_owner
                    || state.revision != revision
                    || self.hook_log.lock().unwrap().as_deref() != Some(path)
                    || !proof.is_current()
                {
                    return;
                }
                if confirmed_ended_in_transcript {
                    state.adopted_idle = Some(proof);
                    state.open = None;
                    state.open_turn_id = None;
                    state.open_turn_origin = None;
                    state.unknown = false;
                    state.ambiguous = false;
                } else {
                    let is_task_notification = parsed
                        .prompt
                        .as_deref()
                        .is_some_and(is_task_notification_prompt);
                    record_closed_prompt_id(
                        &mut state.submitted_prompt_ids,
                        parsed.prompt_id.as_deref(),
                    );
                    state.adopted_idle = None;
                    state.open = Some(parsed);
                    state.open_turn_id = Some(if is_task_notification {
                        format!("turn-self-{}", uuid::Uuid::new_v4())
                    } else {
                        format!("turn-{}", uuid::Uuid::new_v4())
                    });
                    state.open_turn_origin = Some(if is_task_notification {
                        nexus_contracts::TurnOrigin::ByItself
                    } else {
                        nexus_contracts::TurnOrigin::Prompt
                    });
                    state.unknown = false;
                    state.ambiguous = false;
                }
            }
        }
    }

    pub(super) fn bus_idle(&self) -> bool {
        let state = self.activity.lock().unwrap();
        let adopted_proof_stale = state
            .adopted_idle
            .as_ref()
            .is_some_and(|proof| !proof.is_current());
        state.valid_owner
            && state.open.is_none()
            && !state.ambiguous
            && !adopted_proof_stale
            && (!state.unknown
                || state
                    .adopted_idle
                    .as_ref()
                    .is_some_and(AdoptedIdleProof::is_current))
    }

    pub(crate) fn attach_hook_source(&self, path: PathBuf) {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let mut source = self.hook_log.lock().unwrap();
        if source.as_ref() != Some(&path) {
            state.adopted_idle = None;
            state.revision += 1;
            // Adoption can resolve a non-default sidecar path only after an awaited store read.
            // Historical bytes at that newly attached source cannot establish fresh activity.
            state.offset =
                std::fs::metadata(&path).map_or(state.offset, |m| m.len().max(state.offset));
            state.hook_source_floor = state.offset;
            state.hook_generation = state.hook_generation.wrapping_add(1);
            state.hook_submit_turn_keys.clear();
            state.hook_stop_decisions.clear();
            state.unknown = true;
            *source = Some(path);
        }
    }
    pub async fn wait_for_idle(&self) {
        loop {
            let changed = self.notify.notified();
            if !self.has_open_turn() {
                return;
            }
            changed.await;
        }
    }
    pub fn snapshot(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// Promptly reread native facts after an explicit Stop without asserting that the native
    /// turn ended. The finite window only changes poll cadence and never manufactures idle.
    pub(crate) fn request_fast_observation_poll(&self) {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        state.fast_observation_until =
            Some(tokio::time::Instant::now() + FAST_STOP_OBSERVATION_WINDOW);
        drop(state);
        self.receipt_poll_wake.notify_one();
    }

    fn fast_poll_active(&self) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner
            && state
                .fast_observation_until
                .is_some_and(|until| tokio::time::Instant::now() < until)
    }

    pub fn signal(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub async fn wait_after(&self, observed: u64, timeout: Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            if !self.is_current() {
                return Err("native binding was replaced".into());
            }
            if self.snapshot() > observed {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err("Claude native turn completion timed out".to_string());
            }
            tokio::time::timeout(remaining, notified)
                .await
                .map_err(|_| "Claude native turn completion timed out".to_string())?;
        }
    }

    /// Snapshot the number of structured `UserPromptSubmit` boundaries seen for this runtime.
    /// Claude can keep an accepted prompt visible as a queued-command preview while a tool loop
    /// is active, so terminal geometry alone cannot prove whether Enter was accepted.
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

    fn receipt_poll_wake(&self) -> &tokio::sync::Notify {
        &self.receipt_poll_wake
    }

    pub async fn wait_for_submission_after(
        &self,
        observed: u64,
        timeout: Duration,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.submission_notify.notified();
            if self.submission_snapshot() > observed {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err("Claude native prompt submission timed out".to_string());
            }
            tokio::time::timeout(remaining, notified)
                .await
                .map_err(|_| "Claude native prompt submission timed out".to_string())?;
        }
    }

    /// Register the exact programmatic input whose native echo must be replaced by the
    /// caller-bound accepted event carried by `observer`.
    /// The pre-write file offset excludes old records. Native session, owner and record identity
    /// survive the asynchronous callback; identical concurrent manual text remains ambiguous
    /// without a native caller token. Dropping registration never retracts a terminal write.
    pub fn register_accepted_input(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> ClaudeAcceptedInputRegistration {
        self.register_accepted_input_with_origin(
            text,
            observer,
            InputReceiptKind::exact_prompt(),
            DeliveredPromptOrigin::Operator,
        )
    }

    pub fn register_bus_accepted_input(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> ClaudeAcceptedInputRegistration {
        let text = text.into();
        let kind = InputReceiptKind::bus_from_envelope(&text);
        self.register_accepted_input_with_origin(
            text,
            observer,
            kind,
            DeliveredPromptOrigin::Bus,
        )
    }

    pub fn register_accepted_input_with_kind(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
        receipt_kind: InputReceiptKind,
    ) -> ClaudeAcceptedInputRegistration {
        let origin = match &receipt_kind {
            InputReceiptKind::BusEnvelope { .. } => DeliveredPromptOrigin::Bus,
            InputReceiptKind::ExactPrompt => DeliveredPromptOrigin::Operator,
        };
        self.register_accepted_input_with_origin(text, observer, receipt_kind, origin)
    }

    pub(crate) fn register_accepted_input_with_origin(
        self: &Arc<Self>,
        text: impl Into<String>,
        observer: Arc<dyn TurnAcceptanceObserver>,
        receipt_kind: InputReceiptKind,
        origin: DeliveredPromptOrigin,
    ) -> ClaudeAcceptedInputRegistration {
        let id = self.next_accepted_input_id.fetch_add(1, Ordering::SeqCst);
        let text = text.into();
        let raw_text = text.trim_end_matches(['\r', '\n']).to_owned();
        let accepted = Arc::new(AtomicBool::new(false));
        let receipt_bound = Arc::new(AtomicBool::new(false));
        let queued_in_active_turn = Arc::new(AtomicBool::new(false));
        let terminal = Arc::new(AtomicBool::new(false));
        let settlement_override = Arc::new(Mutex::new(None));
        let registered_at_ns = nexus_common::time::now_ns();
        let (transcript_after_offset, transcript_file_id) =
            self.snapshot_transcript_tail_for_registration();
        let mut state = self.activity.lock().unwrap();
        let after_offset = self.current_hook_offset(&state);
        let mut inputs = self.accepted_inputs.lock().unwrap();
        prune_transcript_accepted(&mut inputs);
        inputs.push_back(PendingAcceptedInput {
            id,
            text,
            receipt_kind,
            observer: observer.clone(),
            accepted: accepted.clone(),
            receipt_bound: receipt_bound.clone(),
            queued_in_active_turn: queued_in_active_turn.clone(),
            owner: self.owner,
            native_session: state.native_session.clone(),
            after_offset,
            transcript_after_offset,
            transcript_file_id,
            receipt: None,
            accepting: false,
            retained_after_queue_admission: false,
            terminal: terminal.clone(),
            registered_at_ns,
            transcript_credited: false,
            hook_absorbed: false,
            registration_dropped: false,
            accepted_at: None,
            orphan_since: None,
            awaiting_enter: None,
            bus_queue: false,
            redelivering: false,
            superseded_by_redelivery: false,
            settlement_override: settlement_override.clone(),
            linked_orig: None,
            stop_release_attempted: false,
            stop_queue_keyed: None,
            stop_queue_entered: false,
            stop_queue_row: None,
        });
        let native_session = state.native_session.clone();
        state.interrupted.push_tracked(
            id,
            origin,
            raw_text,
            native_session,
            false,
            Some(observer),
        );
        drop(inputs);
        drop(state);
        self.receipt_poll_wake.notify_waiters();
        ClaudeAcceptedInputRegistration {
            completion: self.clone(),
            id,
            accepted,
            receipt_bound,
            queued_in_active_turn,
            terminal,
            settlement_override,
            remove_on_drop: true,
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
    /// receipt may bind, but only one recorded after this moment (hook log offset, transcript
    /// file identity/EOF, and wall-clock time move up to now), never an identical submit that was
    /// already under way or appended during paste before Enter.
    pub(crate) fn release_receipts_after_enter(&self, written: &str) {
        let (transcript_after_offset, transcript_file_id) =
            self.snapshot_transcript_tail_for_registration();
        let state = self.activity.lock().unwrap();
        let offset = self.current_hook_offset(&state);
        let now_ns = nexus_common::time::now_ns();
        drop(state);
        let mut driven_id = None;
        self.with_driven_input(written, |pending| {
            driven_id = Some(pending.id);
            if pending.awaiting_enter.take().is_some() {
                pending.stop_queue_entered = true;
                pending.after_offset = pending.after_offset.max(offset);
                pending.registered_at_ns = pending.registered_at_ns.max(now_ns);
                refresh_transcript_fence_at_enter(
                    &mut pending.transcript_file_id,
                    &mut pending.transcript_after_offset,
                    transcript_file_id.as_deref(),
                    transcript_after_offset,
                );
            }
        });
        if let Some(id) = driven_id {
            self.mark_prompt_delivered_to_tui(id, false);
        }
        self.receipt_poll_wake.notify_waiters();
    }

    /// The newest pending registration the composer driver is delivering as `written` (not yet
    /// receipted, not a retained queue receipt). Prefers an actively re-delivering bus entry.
    pub(super) fn with_driven_input(
        &self,
        written: &str,
        change: impl FnOnce(&mut PendingAcceptedInput),
    ) {
        let mut inputs = self.accepted_inputs.lock().unwrap();
        let matches_candidate = |pending: &PendingAcceptedInput, pass: PromptReceipt| {
            pending.owner == self.owner
                && pending.receipt.is_none()
                && !pending.accepting
                && !pending.transcript_credited
                && !pending.retained_after_queue_admission
                && !pending.superseded_by_redelivery
                && !pending.accepted.load(Ordering::SeqCst)
                && classify_submitted_prompt(&pending.text, written) == pass
        };
        for pass in RECEIPT_PASSES {
            let idx = inputs
                .iter()
                .rposition(|p| p.redelivering && matches_candidate(p, pass))
                .or_else(|| inputs.iter().rposition(|p| matches_candidate(p, pass)));
            if let Some(idx) = idx {
                inputs[idx].log_receipt("driver", pass);
                change(&mut inputs[idx]);
                break;
            }
        }
    }

    fn remove_accepted_input(&self, id: u64) {
        let mut state = self.activity.lock().unwrap();
        let mut inputs = self.accepted_inputs.lock().unwrap();
        // T-141: an input already accepted from the transcript before its matching
        // `UserPromptSubmit` hook was absorbed must stay briefly so `emit_hook_prefix`
        // absorbs the hook instead of echoing a duplicate `claude_user:*` prompt.
        inputs.retain_mut(|pending| {
            if pending.id != id {
                return true;
            }
            if pending.transcript_credited && !pending.hook_absorbed {
                pending.registration_dropped = true;
                return true;
            }
            false
        });
        prune_transcript_accepted(&mut inputs);
        state.interrupted.remove_undelivered_for_pending(id);
    }

    pub async fn accept_native_user_input(&self, record: &ClaudeHookRecord) -> bool {
        self.accept_native_user_input_with_client_message_id(record)
            .await
            .is_some()
    }

    pub async fn accept_native_user_input_with_client_message_id(
        &self,
        record: &ClaudeHookRecord,
    ) -> Option<Option<String>> {
        // Hooks confirm turn lifecycle and suppress duplicate UserInput display echoes, but never
        // confirm prompt delivery; only the session `.jsonl` entry confirms delivery.
        let state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return None;
        }
        let mut inputs = self.accepted_inputs.lock().unwrap();
        let mut matched_cmsg_id: Option<Option<String>> = None;
        let mut index = 0;
        while index < inputs.len() {
            let pending = &mut inputs[index];
            if pending.owner == self.owner
                && pending.receipt.as_ref() == Some(record)
                && !pending.hook_absorbed
            {
                pending.hook_absorbed = true;
                let cmsg_id = pending.observer.client_message_id();
                match &mut matched_cmsg_id {
                    None => matched_cmsg_id = Some(cmsg_id),
                    Some(existing) if existing.is_none() => *existing = cmsg_id,
                    _ => {}
                }
                if pending.transcript_credited
                    && (pending.retained_after_queue_admission || pending.registration_dropped)
                {
                    inputs.remove(index);
                    continue;
                }
            }
            index += 1;
        }
        matched_cmsg_id
    }

    /// Confirm registered inputs ONLY from Claude's session `.jsonl` (`user` and `queued_command`
    /// prompt entries) written strictly after the pre-paste transcript snapshot.
    pub async fn accept_transcript_inputs(&self, rows: &[TranscriptUserInput]) {
        let converted: Vec<TranscriptUserInputRow> = rows
            .iter()
            .cloned()
            .map(|input| {
                let raw_timestamp = input
                    .at_ms
                    .and_then(|ms| i128::try_from(ms).ok())
                    .map(|ms| nexus_common::time::format_rfc3339_ns(ms * 1_000_000));
                let timestamp = input.at_ms.map(RowTimestamp::from_millis);
                TranscriptUserInputRow {
                    input,
                    uuid: None,
                    raw_timestamp,
                    timestamp,
                }
            })
            .collect();
        self.accept_transcript_input_rows(&converted).await;
    }

    /// Confirm registered inputs from the native session `.jsonl` with `uuid` and sub-second
    /// timestamp provenance across same-file appends, file rotations, and persistent replay fences.
    pub async fn accept_transcript_input_rows(&self, rows: &[TranscriptUserInputRow]) {
        let current_file_id = self
            .transcript_source
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|(_, fid, _)| fid.clone());
        for row in rows {
            self.transcript_queue
                .lock()
                .unwrap()
                .reconcile_user_input(&row.input.text);
            let ids = record_ids(&row.input.text);
            let row_identity = claude_row_identity(row, current_file_id.as_deref());
            let claims = {
                let mut state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return;
                }
                let (exact_consumed_before, bus_consumed_before) = {
                    let fence = self.transcript_row_fence.lock().unwrap();
                    (
                        fence.is_exact_consumed(&row_identity),
                        fence.is_bus_consumed(&row_identity),
                    )
                };
                let mut inputs = self.accepted_inputs.lock().unwrap();
                prune_transcript_accepted(&mut inputs);
                let mut claims = Vec::new();
                let mut exact_claimed = false;
                let mut bus_claimed = false;
                // A hook only breaks ties within one match class. A normalized
                // hook must never steal an exact transcript row from another input.
                for (pass, has_hook) in RECEIPT_PASSES
                    .into_iter()
                    .flat_map(|pass| [true, false].map(|hook| (pass, hook)))
                {
                    if pass == PromptReceipt::Normalized && (exact_consumed_before || exact_claimed)
                    {
                        continue;
                    }
                    for pending in inputs.iter_mut() {
                        if pending.owner != self.owner
                            || pending.superseded_by_redelivery
                            || pending.transcript_credited
                            || pending.accepting
                            || pending.receipt.is_some() != has_hook
                            || pending.awaits_our_enter()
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
                            bus_consumed_before || pass != PromptReceipt::Exact
                        } else {
                            exact_consumed_before || exact_claimed
                        };
                        if blocked_by_fence {
                            continue;
                        }
                        // A slash command such as /clear can rotate the native session.
                        let local =
                            !entry_is_bus && matches_local_command(&pending.text, &row.input.text);
                        if !local
                            && pending.native_session.is_some()
                            && row.input.session_id.is_some()
                            && pending.native_session != row.input.session_id
                        {
                            continue;
                        }
                        let matched = if let Some(expected_ids) = expected_ids {
                            carries_expected_ids(expected_ids, &ids)
                        } else {
                            local
                                || classify_submitted_prompt(&pending.text, &row.input.text) == pass
                        };
                        if !matched {
                            continue;
                        }
                        if row_is_pre_fence_on_same_file(
                            pending.transcript_file_id.as_deref(),
                            pending.transcript_after_offset,
                            current_file_id.as_deref(),
                            row.input.end_offset,
                        ) {
                            continue;
                        }
                        // Continuity is proven by either (a) unique embedded message IDs carried
                        // by the row (safe even across file rotation, fenced by RowIdentityFence)
                        // or (b) same-file identity + monotonic append offset strictly past Enter.
                        // Never use clocks to admit rotated plain text or reject post-fence rows.
                        let has_continuity = expected_ids.is_some()
                            || row_is_fresh_for_pending(
                                pending.transcript_file_id.as_deref(),
                                pending.transcript_after_offset,
                                pending.registered_at_ns,
                                current_file_id.as_deref(),
                                row.input.end_offset,
                                row.timestamp,
                            );
                        if !has_continuity {
                            continue;
                        }
                        if entry_is_bus {
                            bus_claimed = true;
                        } else {
                            exact_claimed = true;
                        }
                        pending.log_receipt("transcript", pass);
                        pending.transcript_credited = true;
                        pending.accepting = true;
                        pending.queued_in_active_turn.store(false, Ordering::SeqCst);
                        if local {
                            pending.hook_absorbed = true;
                        }
                        state
                            .interrupted
                            .stamp_native_receipt(pending.id, row.input.at_ms);
                        state.interrupted.mark_transcript_credited(pending.id);
                        claims.push((
                            pending.id,
                            pending.observer.clone(),
                            pending.accepted.clone(),
                        ));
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
                claims
            };
            for (id, observer, accepted) in claims {
                observer.accepted().await;
                if !self.is_current() {
                    return;
                }
                {
                    let mut inputs = self.accepted_inputs.lock().unwrap();
                    accepted.store(true, Ordering::SeqCst);
                    let mut resolved_orig = None;
                    let mut remove_completed = false;
                    if let Some(pending) = inputs.iter_mut().find(|pending| pending.id == id) {
                        pending.accepted_at = Some(std::time::Instant::now());
                        if let Some(link) = pending.linked_orig.take() {
                            resolved_orig = Some(link);
                        }
                        if pending.hook_absorbed && pending.retained_after_queue_admission {
                            remove_completed = true;
                        }
                    }
                    if remove_completed {
                        inputs.retain(|pending| pending.id != id);
                    }
                    if let Some((orig_id, orig_override)) = resolved_orig {
                        *orig_override.lock().unwrap() = Some(Ok(()));
                        inputs.retain(|pending| pending.id != orig_id);
                    }
                }
                self.signal_submission();
                self.notify.notify_waiters();
            }
        }
    }

    /// Mark pending registrations as mid-turn natively queued when Claude appends a fresh
    /// transcript `queue-operation: enqueue` record matching them.
    pub(crate) fn bind_enqueued_queue_operations(&self, ops: &[TranscriptQueueOperation]) -> bool {
        let current_file_id = self
            .transcript_source
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|(_, fid, _)| fid.clone());
        let mut bound_any = false;
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return false;
        }
        let mut inputs = self.accepted_inputs.lock().unwrap();
        for op in ops {
            if op.kind != TranscriptQueueOperationKind::Enqueue {
                continue;
            }
            let Some(content) = op.content.as_deref() else {
                continue;
            };
            let ids = record_ids(content);
            let op_timestamp = op.at_ms.map(RowTimestamp::from_millis);
            'match_enqueue: for pass in RECEIPT_PASSES {
                for pending in inputs.iter_mut() {
                    if pending.owner != self.owner
                        || pending.superseded_by_redelivery
                        || pending.transcript_credited
                        || pending.accepting
                        || pending.accepted.load(Ordering::SeqCst)
                        || pending.awaits_our_enter()
                        || pending.queued_in_active_turn.load(Ordering::SeqCst)
                    {
                        continue;
                    }
                    if pending.native_session.is_some()
                        && op.session_id.is_some()
                        && pending.native_session != op.session_id
                    {
                        continue;
                    }
                    let (entry_is_bus, has_embedded_ids, matched) = match &pending.receipt_kind {
                        InputReceiptKind::BusEnvelope { expected_ids }
                            if !expected_ids.is_empty() =>
                        {
                            (
                                true,
                                true,
                                pass == PromptReceipt::Exact
                                    && carries_expected_ids(expected_ids, &ids),
                            )
                        }
                        InputReceiptKind::BusEnvelope { .. } | InputReceiptKind::ExactPrompt => (
                            false,
                            false,
                            classify_submitted_prompt(&pending.text, content) == pass
                                || matches_local_command(&pending.text, content),
                        ),
                    };
                    if !matched {
                        continue;
                    }
                    if row_is_pre_fence_on_same_file(
                        pending.transcript_file_id.as_deref(),
                        pending.transcript_after_offset,
                        current_file_id.as_deref(),
                        op.end_offset,
                    ) {
                        continue;
                    }
                    let has_continuity = has_embedded_ids
                        || row_is_fresh_for_pending(
                            pending.transcript_file_id.as_deref(),
                            pending.transcript_after_offset,
                            pending.registered_at_ns,
                            current_file_id.as_deref(),
                            op.end_offset,
                            op_timestamp,
                        );
                    if !has_continuity {
                        continue;
                    }
                    pending.queued_in_active_turn.store(true, Ordering::SeqCst);
                    if let Some(tracked) = state
                        .interrupted
                        .prompts
                        .iter_mut()
                        .rev()
                        .find(|tracked| tracked.pending_id == pending.id)
                    {
                        if !tracked.replied && !tracked.settled && !tracked.transcript_credited {
                            tracked.was_native_queued = true;
                        }
                    }
                    bound_any = true;
                    if !entry_is_bus {
                        break 'match_enqueue;
                    }
                }
            }
        }
        bound_any
    }
}

fn claude_row_identity(row: &TranscriptUserInputRow, file_id: Option<&str>) -> String {
    if let Some(uuid) = row.uuid.as_deref().filter(|s| !s.is_empty()) {
        sha256_hex_parts(&[
            "claude-row",
            uuid,
            row.input.session_id.as_deref().unwrap_or(""),
            normalize_line_endings(&row.input.text).as_ref(),
        ])
    } else {
        sha256_hex_parts(&[
            "claude-pos",
            file_id.unwrap_or("none"),
            &row.input.end_offset.to_string(),
            row.input.session_id.as_deref().unwrap_or(""),
            normalize_line_endings(&row.input.text).as_ref(),
        ])
    }
}

/// Drop accepted queue receipts once their other record (hook or transcript row) is no longer
/// expected.
pub(super) fn prune_transcript_accepted(inputs: &mut VecDeque<PendingAcceptedInput>) {
    inputs.retain(|pending| {
        if pending.registration_dropped && pending.hook_absorbed {
            return false;
        }
        !((pending.retained_after_queue_admission || pending.registration_dropped)
            && pending
                .accepted_at
                .is_some_and(|at| at.elapsed() >= TRANSCRIPT_ACCEPTED_RETENTION))
    });
}

#[async_trait]
impl ClaudeHookObservationSink for ClaudeTurnCompletion {
    fn typed_message_id(&self, prompt: &str) -> Option<String> {
        self.typed_inputs.claim_native_row(prompt)
    }
    fn model_byte_floor(&self, path: &std::path::Path) -> Option<u64> {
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
        path: &std::path::Path,
        records: &[(ClaudeResponseModel, u64)],
        source: Option<&ClaudeTranscriptRead>,
        complete: bool,
    ) {
        use nexus_contracts::model_report::ModelEvidenceValue;
        let key_mark = self.current_key_seq();
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let root = state.native_session.clone();
        let model_offset = state
            .model_reporting
            .as_ref()
            .map_or(0, |reporter| reporter.offset);
        let fallback_turn_records = if state.model_reporting.is_none() {
            source.map(|src| src.native_turn_records_after(model_offset))
        } else {
            None
        };
        if let Some((turn_records, _)) = fallback_turn_records.as_ref() {
            self.observe_turn_records_and_notify(
                &mut state,
                records,
                turn_records,
                root.as_deref(),
                key_mark,
            );
        }
        let Some(reporter) = state.model_reporting.as_mut() else {
            return;
        };
        let Some(checkpoint) = reporter.source.as_ref() else {
            return;
        };
        // Explicitly absent at admission may await the first file. Once any source has been
        // observed, disappearance is loss, not permission to restart at a later EOF.
        if source.is_none() && checkpoint.is_missing() && checkpoint.matches_path(path) {
            return;
        }
        // Hot-path continuity check: for new candidates beyond `reporter.offset`, `continues()`
        // verifies OS file handle + O(1) 4 KiB head/tail edge samples before admitting, while
        // `verify_full_prefix_rate_limited` performs the periodic off-hot-path full-prefix scrub.
        // Non-model appends check handle/path/bounds metadata via `continues_metadata()`.
        let (turn_records, native_turn_tail_complete) = source.map_or_else(
            || (Vec::new(), false),
            |source| source.native_turn_records_after(reporter.offset),
        );
        // Ordinary ancestry links require only existing metadata continuity. A NEW terminal
        // candidate uses the same full-prefix barrier as model evidence, once, before admission.
        // No rate-limited scrub pauses or historical rescans are added to empty fast polls.
        let has_new_candidates = records.iter().any(|(_, offset)| *offset > reporter.offset)
            || turn_records.iter().any(|(record, _)| {
                matches!(record.kind, ClaudeNativeTurnRecordKind::Interrupted { .. })
            });
        let Some(source) = source.filter(|source| {
            if has_new_candidates {
                source.continues(checkpoint)
            } else {
                source.continues_metadata(checkpoint)
            }
        }) else {
            state.model_reporting.take();
            return;
        };
        let mut revoke = false;
        let mut observed_models = Vec::new();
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
            // Same API response may span multiple content-block rows. Model selection can arrive
            // before usage settles, so its replay set cannot suppress an eligible usage sample.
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
                let update = usage.update(&record.native_session_id, nexus_common::now());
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
            // Bound replay state for this exact source lifetime. Exhaustion is loss of
            // reporting, never eviction that could relabel an OLD replay as a NEW response.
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
                if let Ok(Some(model)) = &record.model {
                    observed_models.push((
                        model.as_str(),
                        record.transcript_start,
                        record.native_reported_at,
                    ));
                }
                reporter.message_bytes += record.native_message_id.len();
                reporter.messages.insert(record.native_message_id.clone());
            }
        }
        if !revoke {
            if source.start_offset() <= reporter.offset {
                let scanned_end = source.scanned_end().min(source.len());
                if scanned_end > reporter.offset {
                    reporter.offset = scanned_end;
                }
            }
            reporter.source = Some(source.checkpoint_continuing(checkpoint));
        }
        let native_turn_authority = !revoke
            && !turn_records.is_empty()
            && root
                .as_deref()
                .is_some_and(|root| reporter.reporting.sink().bind_native_root(root));
        // A capped/partial read cannot prove that a newer user input is absent from the tail.
        // It may retain ancestry, but never turns the current owner idle.
        let terminal_tail_complete =
            native_turn_tail_complete && complete && source.scanned_end() >= source.len();
        if !revoke && !terminal_tail_complete {
            // A corrupt FIRST record yields no typed candidates while the model watermark can
            // still advance over a hidden input. Retain uncertainty even without native authority.
            state.transcript_turn.exhausted = true;
            state.pending_transcript_turn.exhausted = true;
            state.transcript_read_incomplete = true;
            if !state.unknown {
                state.unknown = true;
                state.revision = state.revision.saturating_add(1);
            }
        } else if !revoke && terminal_tail_complete && state.transcript_read_incomplete {
            state.transcript_read_incomplete = false;
            if !state.hook_read_incomplete
                && state.open.is_none()
                && !state.ambiguous
                && state.unknown
            {
                state.unknown = false;
                state.revision = state.revision.saturating_add(1);
            }
        }
        if native_turn_authority {
            let state = &mut *state;
            self.observe_turn_records_and_notify(
                state,
                records,
                &turn_records,
                root.as_deref(),
                key_mark,
            );
            let ended = observe_native_turn_records(
                TurnAncestryView {
                    valid_owner: state.valid_owner,
                    resume_seed_unconfirmed: state.resume_seed_unconfirmed,
                    native_session: root.as_deref(),
                    open: &mut state.open,
                    open_turn_origin: state.open_turn_origin,
                    unknown: &mut state.unknown,
                    ambiguous: &mut state.ambiguous,
                    revision: &mut state.revision,
                    transcript_turn: &mut state.transcript_turn,
                    pending_transcript_turn: &mut state.pending_transcript_turn,
                    transcript_input_at_ms: &mut state.transcript_input_at_ms,
                    transcript_input_seq: &mut state.transcript_input_seq,
                },
                &turn_records,
                terminal_tail_complete,
                self.owner,
            );
            if !ended.is_empty() {
                let ended_key = if state.open.is_none() {
                    state.open_turn_origin = None;
                    state.open_turn_id.take()
                } else {
                    None
                };
                for open in &ended {
                    record_closed_prompt_id(&mut state.closed_prompt_ids, open.prompt_id.as_deref());
                    if let (Some(pid), Some(key)) =
                        (open.prompt_id.as_deref(), ended_key.as_deref())
                    {
                        state
                            .closed_prompt_turn_keys
                            .push_back((pid.to_string(), key.to_string()));
                        while state.closed_prompt_turn_keys.len() > 64 {
                            state.closed_prompt_turn_keys.pop_front();
                        }
                    }
                }
                let inputs = self.accepted_inputs.lock().unwrap();
                for pending in inputs.iter() {
                    if pending.receipt.as_ref().is_some_and(|receipt| {
                        ended.iter().any(|open| {
                            receipt.session_id == open.session_id
                                && receipt.prompt_id == open.prompt_id
                                && receipt.end_offset <= open.end_offset
                        })
                    }) {
                        pending.terminal.store(true, Ordering::SeqCst);
                    }
                }
                self.signal();
            }
        }
        let mut persist = None;
        if let Some(root) = &root {
            for (model, offset, at) in observed_models {
                if state.model_switch.observe_response(root, model, offset, at) {
                    state.revision += 1;
                    self.notify.notify_waiters();
                    persist = Self::take_confirmed_for_persist(&mut state).or(persist);
                }
            }
        }
        if revoke {
            state.model_reporting.take();
        }
        drop(state);
        if let Some((model, effort)) = persist {
            self.notify_model_effort_persisted(model, effort);
        }
        self.notify_model_state();
    }

    fn submit_turn_key(&self, end_offset: u64) -> Option<String> {
        let state = self.activity.lock().unwrap();
        let gen = state.hook_generation;
        state
            .hook_submit_turn_keys
            .iter()
            .rev()
            .find(|(g, off, _)| *g == gen && *off == end_offset)
            .map(|(_, _, key)| key.clone())
    }

    fn stop_hook_decision(
        &self,
        end_offset: u64,
    ) -> nexus_harness_claude::native::forwarder::ClaudeStopHookDecision {
        let state = self.activity.lock().unwrap();
        let gen = state.hook_generation;
        state
            .hook_stop_decisions
            .iter()
            .rev()
            .find(|(g, off, _)| *g == gen && *off == end_offset)
            .map(|(_, _, d)| d.clone())
            .unwrap_or(nexus_harness_claude::native::forwarder::ClaudeStopHookDecision::PassThrough)
    }

    fn interrupted_turn_decision(
        &self,
        prompt_id: Option<&str>,
    ) -> nexus_harness_claude::native::forwarder::ClaudeStopHookDecision {
        use nexus_harness_claude::native::forwarder::ClaudeStopHookDecision;
        let state = self.activity.lock().unwrap();
        if let Some(pid) = prompt_id {
            if let Some(open) = state.open.as_ref() {
                if open.prompt_id.as_deref() == Some(pid) {
                    return state
                        .open_turn_id
                        .clone()
                        .map(|turn_key| ClaudeStopHookDecision::EndsTurn { turn_key })
                        .unwrap_or(ClaudeStopHookDecision::PassThrough);
                }
            }
            if let Some((_, turn_key)) = state
                .closed_prompt_turn_keys
                .iter()
                .rev()
                .find(|(p, _)| p == pid)
            {
                return ClaudeStopHookDecision::EndsTurn {
                    turn_key: turn_key.clone(),
                };
            }
            if let Some(open) = state.open.as_ref() {
                if state.closed_prompt_ids.iter().any(|old| old == pid)
                    || open
                        .prompt_id
                        .as_deref()
                        .is_some_and(|open_pid| open_pid != pid)
                {
                    return ClaudeStopHookDecision::SuppressStale;
                }
            }
            return ClaudeStopHookDecision::PassThrough;
        }
        if !state.ambiguous && state.open.is_some() {
            return state
                .open_turn_id
                .clone()
                .map(|turn_key| ClaudeStopHookDecision::EndsTurn { turn_key })
                .unwrap_or(ClaudeStopHookDecision::PassThrough);
        }
        ClaudeStopHookDecision::PassThrough
    }

    fn observe_hooks(&self, records: &[ClaudeHookRecord], file_len: Option<u64>, complete: bool) {
        let hook_key_mark = self.current_key_seq();
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner {
            return;
        }
        let resolved = self.resolve_model_source(&mut state);
        state.model_switch.hook_len = file_len.filter(|len| complete && *len >= state.offset);
        if file_len.is_none_or(|len| len < state.offset) {
            state.revision +=
                u64::from(!state.unknown || (!state.ambiguous && state.open.is_some()));
            state.hook_generation = state.hook_generation.wrapping_add(1);
            state.hook_submit_turn_keys.clear();
            state.hook_stop_decisions.clear();
            state.unknown = true;
            state.ambiguous |= state.open.is_some();
            drop(state);
            if resolved {
                self.notify_model_state();
            }
            // A truncated source cannot close established work, even after cursor rewind.
            return;
        }
        let mut resumed = false;
        let mut saw_session_start = false;
        let mut saw_subagent_stop = false;
        let mut saw_stop_interrupt = false;
        let mut saw_compact_end = false;
        let mut pre_compact_accepted: Vec<Arc<dyn TurnAcceptanceObserver>> = Vec::new();
        let mut subagent_actions: Vec<SubagentHookAction> = Vec::new();
        let mut hook_activity_events: Vec<&'static str> = Vec::new();
        let mut inputs = self.accepted_inputs.lock().unwrap();
        for record in records {
            if record.end_offset <= state.offset {
                continue;
            }
            state.revision += 1;
            resumed = false;
            state.adopted_idle = None;
            state.offset = record.end_offset;
            if matches!(state.model_source_state, ModelSourceState::Ready) {
                state.hook_source_floor = state.offset;
            }
            if !record.valid {
                state.unknown = true;
                state.ambiguous = true;
                continue;
            }
            // The bridge belongs to the runtime; Claude's session id is a field. A
            // `SessionStart` naming a new id (resume, fork, `/clear`) moves the tracker to that
            // session, and any turn of the superseded session is over. A fresh post-respawn
            // `SessionStart` naming the already-seeded id also confirms `--resume` (T-1130).
            if record.kind.as_deref() == Some("SessionStart") && record.session_id.is_some() {
                if state.native_session != record.session_id {
                    state.native_session = record.session_id.clone();
                    state.transcript_input_at_ms = None;
                    state.transcript_input_seq = 0;
                    state.transcript_turn = ClaudeTurnAncestry::default();
                    state.pending_transcript_turn = ClaudeTurnAncestry::default();
                    state.resume_seed_unconfirmed = false;
                    state.statusline_active = None;
                    state.last_persisted_switch_id = None;
                    state.last_compaction_signal = None;
                    state.open = None;
                    state.open_turn_id = None;
                    state.open_turn_origin = None;
                    state.closed_prompt_ids.clear();
                    state.finished_commands.clear();
                    state.closed_prompt_turn_keys.clear();
                    state.hook_generation = state.hook_generation.wrapping_add(1);
                    state.hook_submit_turn_keys.clear();
                    state.hook_stop_decisions.clear();
                    state.submitted_prompt_ids.clear();
                    state.open_reused_closed_prompt_id = false;
                    state.manual_compact_pending = None;
                    state.ambiguous = false;
                    let dropped_links = state
                        .interrupted
                        .retain_for_session(record.session_id.as_deref());
                    for link in dropped_links {
                        *link.settlement_override.lock().unwrap() =
                            Some(Err(nexus_pty::headed_delivery_uncertain_error(
                                "native session rotated before interrupted bus redelivery completed",
                            )));
                        inputs.retain(|p| p.id != link.pending_id);
                    }
                    subagent_actions.push(SubagentHookAction::ClearAll);
                    inputs.retain(|pending| {
                        (!pending.retained_after_queue_admission
                            && !pending.superseded_by_redelivery)
                            || pending.native_session == record.session_id
                    });
                    for pending in inputs.iter_mut() {
                        if pending.owner == self.owner && pending.native_session.is_none() {
                            pending.native_session = record.session_id.clone();
                        }
                    }
                } else if state.resume_seed_unconfirmed {
                    state.resume_seed_unconfirmed = false;
                }
            }
            if state.native_session.is_none() || state.native_session != record.session_id {
                state.unknown = true;
                state.ambiguous = true;
                continue;
            }
            state.model_switch.observe_hook(record);
            // A helper's hooks carry its `agent_id`. They never open, hold or end the main turn.
            let from_helper = record
                .agent_id
                .as_deref()
                .is_some_and(|id| !id.trim().is_empty());
            match record.kind.as_deref() {
                Some("UserPromptSubmit" | "Stop" | "StopFailure") if from_helper => {}
                Some("UserPromptSubmit") => {
                    record_closed_prompt_id(
                        &mut state.submitted_prompt_ids,
                        record.prompt_id.as_deref(),
                    );
                    // Ancestry can be empty precisely because a malformed native gap poisoned
                    // it. Only a genuinely new hook prompt, not a duplicate of the current hook,
                    // may replace that poisoned turn with a fresh admission context.
                    let ancestry_prompt_changes =
                        state.transcript_turn.prompt_id.as_ref() != record.prompt_id.as_ref();
                    let current_hook_changes =
                        state.open.as_ref().and_then(|open| open.prompt_id.as_ref())
                            != record.prompt_id.as_ref();
                    if ancestry_prompt_changes
                        && (!state.transcript_turn.exhausted || current_hook_changes)
                    {
                        if record.prompt_id.is_some()
                            && state.pending_transcript_turn.prompt_id == record.prompt_id
                        {
                            state.transcript_turn =
                                std::mem::take(&mut state.pending_transcript_turn);
                        } else {
                            state.transcript_turn = ClaudeTurnAncestry::default();
                            state.pending_transcript_turn = ClaudeTurnAncestry::default();
                        }
                    }
                    let reused_closed_prompt_id = record.prompt_id.as_deref().is_some_and(|id| {
                        state.closed_prompt_ids.iter().any(|old| old == id)
                    });
                    let is_task_notification = record
                        .prompt
                        .as_deref()
                        .is_some_and(is_task_notification_prompt);
                    if let Some(task_id) = record
                        .prompt
                        .as_deref()
                        .and_then(completed_task_notification_id)
                    {
                        record_finished_command(&mut state.finished_commands, &task_id);
                        subagent_actions
                            .push(SubagentHookAction::Remove(background_command_key(&task_id)));
                        subagent_actions.push(SubagentHookAction::Remove(format!(
                            "claude-subagent-{task_id}"
                        )));
                    }
                    let replacing_self_started = state.open_turn_origin
                        == Some(nexus_contracts::TurnOrigin::ByItself)
                        && state
                            .open
                            .as_ref()
                            .is_some_and(|open| open.kind.as_deref() != Some("UserPromptSubmit"));
                    let is_mid_turn_steer = state.open.is_some()
                        && !replacing_self_started
                        && record.prompt_id.is_some()
                        && state
                            .open
                            .as_ref()
                            .and_then(|open| open.prompt_id.as_deref())
                            == record.prompt_id.as_deref();
                    let active_turn_before_hook = state.open.is_some() && !replacing_self_started;
                    if is_mid_turn_steer {
                        let existing_key = state
                            .open_turn_id
                            .clone()
                            .unwrap_or_else(|| format!("turn-{}", uuid::Uuid::new_v4()));
                        state.open_turn_id = Some(existing_key.clone());
                        let hook_gen = state.hook_generation;
                        state
                            .hook_submit_turn_keys
                            .push_back((hook_gen, record.end_offset, existing_key));
                        while state.hook_submit_turn_keys.len() > 128 {
                            state.hook_submit_turn_keys.pop_front();
                        }
                    } else {
                        if let Some(prev_open) = state.open.take() {
                            let prev_key = state.open_turn_id.take();
                            if let (Some(prev_pid), Some(prev_key)) =
                                (prev_open.prompt_id.as_deref(), prev_key)
                            {
                                state
                                    .closed_prompt_turn_keys
                                    .push_back((prev_pid.to_string(), prev_key));
                                while state.closed_prompt_turn_keys.len() > 64 {
                                    state.closed_prompt_turn_keys.pop_front();
                                }
                            }
                            record_closed_prompt_id(
                                &mut state.closed_prompt_ids,
                                prev_open.prompt_id.as_deref(),
                            );
                            if !replacing_self_started {
                                state.ambiguous = true;
                            }
                        }
                        state.open = Some(record.clone());
                        let turn_key = if is_task_notification {
                            state.open_turn_origin = Some(nexus_contracts::TurnOrigin::ByItself);
                            format!("turn-self-{}", uuid::Uuid::new_v4())
                        } else {
                            state.open_turn_origin = Some(nexus_contracts::TurnOrigin::Prompt);
                            format!("turn-{}", uuid::Uuid::new_v4())
                        };
                        state.open_turn_id = Some(turn_key.clone());
                        let hook_gen = state.hook_generation;
                        state
                            .hook_submit_turn_keys
                            .push_back((hook_gen, record.end_offset, turn_key));
                        while state.hook_submit_turn_keys.len() > 128 {
                            state.hook_submit_turn_keys.pop_front();
                        }
                    }
                    state.manual_compact_pending = None;
                    if !is_mid_turn_steer {
                        state.open_reused_closed_prompt_id = reused_closed_prompt_id;
                    }
                    state.unknown = state.ambiguous;
                    self.signal_submission();
                    if is_task_notification {
                        // Internal `<task-notification>` submits never confirm a pending operator
                        // or bus prompt receipt.
                    } else if let Some(prompt) = record.prompt.as_deref() {
                        let ids = record_ids(prompt);
                        'match_hook: for pass in RECEIPT_PASSES {
                            for pending in inputs.iter_mut().filter(|pending| {
                                pending.owner == self.owner
                                    && pending.native_session == record.session_id
                                    && pending.after_offset < record.end_offset
                                    && pending.receipt.is_none()
                                    && !pending.hook_absorbed
                                    && !pending.superseded_by_redelivery
                                    && !pending.awaits_our_enter()
                            }) {
                                let (entry_is_bus, matched) = match &pending.receipt_kind {
                                    InputReceiptKind::BusEnvelope { expected_ids }
                                        if !expected_ids.is_empty() =>
                                    {
                                        (
                                            true,
                                            pass == PromptReceipt::Exact
                                                && carries_expected_ids(expected_ids, &ids),
                                        )
                                    }
                                    InputReceiptKind::BusEnvelope { .. }
                                    | InputReceiptKind::ExactPrompt => (
                                        false,
                                        classify_submitted_prompt(&pending.text, prompt) == pass
                                            || matches_local_command(&pending.text, prompt),
                                    ),
                                };
                                if matched {
                                    pending.log_receipt("hook", pass);
                                    pending.receipt = Some(record.clone());
                                    pending.receipt_bound.store(true, Ordering::SeqCst);
                                    let is_credited = pending.transcript_credited
                                        || pending.accepting
                                        || pending.accepted.load(Ordering::SeqCst);
                                    let preserve_queued = !is_credited
                                        && (active_turn_before_hook
                                            || pending
                                                .queued_in_active_turn
                                                .load(Ordering::SeqCst));
                                    if is_credited {
                                        pending
                                            .queued_in_active_turn
                                            .store(false, Ordering::SeqCst);
                                    } else if preserve_queued {
                                        pending
                                            .queued_in_active_turn
                                            .store(true, Ordering::SeqCst);
                                    }
                                    if let Some(tracked) = state
                                        .interrupted
                                        .prompts
                                        .iter_mut()
                                        .rev()
                                        .find(|tracked| tracked.pending_id == pending.id)
                                    {
                                        tracked.prompt_id = record.prompt_id.clone();
                                        tracked.delivered_to_tui = true;
                                        if tracked.transcript_credited || is_credited {
                                            tracked.was_native_queued = false;
                                        } else if preserve_queued {
                                            tracked.was_native_queued = true;
                                        }
                                        if tracked.native_session.is_none() {
                                            tracked.native_session = record.session_id.clone();
                                        }
                                    }
                                    state
                                        .interrupted
                                        .stamp_native_receipt(pending.id, record.hook_at_ms);
                                    if !entry_is_bus {
                                        break 'match_hook;
                                    }
                                }
                            }
                        }
                    } else if let Some(pid) = record.prompt_id.as_ref() {
                        if let Some(tracked) =
                            state.interrupted.prompts.iter_mut().rev().find(|t| {
                                t.delivered_to_tui
                                    && !t.was_native_queued
                                    && !t.settled
                                    && t.prompt_id.is_none()
                            })
                        {
                            tracked.prompt_id = Some(pid.clone());
                        }
                    }
                }
                Some("Stop" | "StopFailure") => {
                    let is_failure = record.kind.as_deref() == Some("StopFailure");
                    // Claude runs one main turn at a time. A `Stop` recorded after the open submit
                    // and naming an id that no submit and no earlier `Stop` carried is therefore
                    // the end of that turn, whose id Claude changed after its submit hook.
                    let ends_renamed_turn = state.open.as_ref().is_some_and(|open| {
                        open.end_offset < record.end_offset
                            && open.session_id == record.session_id
                            && matches!((open.hook_at_ms, record.hook_at_ms),
                                (Some(submit_at), Some(stop_at)) if stop_at >= submit_at)
                            && record.prompt_id.as_ref().is_some_and(|id| {
                                !state.submitted_prompt_ids.contains(id)
                                    && !state.closed_prompt_ids.contains(id)
                            })
                    });
                    let open_prompt_id =
                        state.open.as_ref().and_then(|open| open.prompt_id.clone());
                    let stop_prompt_id = record
                        .prompt_id
                        .clone()
                        .filter(|_| !(ends_renamed_turn && open_prompt_id.is_some()))
                        .or_else(|| state.open.as_ref().and_then(|open| open.prompt_id.clone()));
                    let singleton = (!state.ambiguous)
                        .then(|| state.open.as_ref().map(|open| open.end_offset))
                        .flatten();
                    let reused_open = state.open_reused_closed_prompt_id;
                    // A turn opened by a submit that reused an already-closed prompt id needs
                    // current-turn evidence: its Stop must be recorded no earlier than that submit.
                    // A delayed duplicate Stop of the retired turn is not proof this turn ended.
                    let stop_after_submit = |submit: &ClaudeHookRecord| {
                        matches!((submit.hook_at_ms, record.hook_at_ms),
                            (Some(submit_at), Some(stop_at)) if stop_at >= submit_at)
                    };
                    let ends_self_started_turn = state.open_turn_origin
                        == Some(nexus_contracts::TurnOrigin::ByItself)
                        && state.open.as_ref().is_some_and(|open| {
                            open.kind.as_deref() != Some("UserPromptSubmit")
                                && open.end_offset <= record.end_offset
                                && open.session_id == record.session_id
                                && !record.prompt_id.as_ref().is_some_and(|id| {
                                    state.closed_prompt_ids.contains(id)
                                        && matches!((open.hook_at_ms, record.hook_at_ms),
                                            (Some(open_at), Some(stop_at)) if stop_at < open_at)
                                })
                        });
                    let matches = |submit: &ClaudeHookRecord| {
                        (ends_self_started_turn
                            && submit.end_offset <= record.end_offset
                            && submit.session_id == record.session_id)
                            || (submit.end_offset < record.end_offset
                                && submit.session_id == record.session_id
                                && (ends_renamed_turn && submit.prompt_id == open_prompt_id
                                    || match (&submit.prompt_id, &record.prompt_id) {
                                        (Some(submit_id), Some(stop_id)) if reused_open => {
                                            stop_after_submit(submit)
                                                && (submit_id == stop_id
                                                    || (singleton == Some(submit.end_offset)
                                                        && !state
                                                            .closed_prompt_ids
                                                            .iter()
                                                            .any(|old| old == stop_id)))
                                        }
                                        (Some(submit_id), Some(stop_id)) => submit_id == stop_id,
                                        // Existing hooks may omit either id. Append order can match only
                                        // the sole observed, nonconflicting open submit; never an overlap.
                                        _ => singleton == Some(submit.end_offset),
                                    }))
                    };
                    for pending in inputs.iter_mut() {
                        if pending.receipt.as_ref().is_some_and(matches) {
                            pending.terminal.store(true, Ordering::SeqCst);
                        }
                    }
                    if state.open.as_ref().is_some_and(matches) {
                        let closed_prompt_id = if let Some(closed) = state.open.take() {
                            record_closed_prompt_id(
                                &mut state.closed_prompt_ids,
                                closed.prompt_id.as_deref(),
                            );
                            closed.prompt_id
                        } else {
                            None
                        };
                        let turn_key = state
                            .open_turn_id
                            .take()
                            .unwrap_or_else(|| format!("turn-{}", uuid::Uuid::new_v4()));
                        if let Some(pid) = closed_prompt_id.as_deref() {
                            state
                                .closed_prompt_turn_keys
                                .push_back((pid.to_string(), turn_key.clone()));
                        }
                        if let Some(pid) = record.prompt_id.as_deref() {
                            if closed_prompt_id.as_deref() != Some(pid) {
                                state
                                    .closed_prompt_turn_keys
                                    .push_back((pid.to_string(), turn_key.clone()));
                            }
                        }
                        while state.closed_prompt_turn_keys.len() > 64 {
                            state.closed_prompt_turn_keys.pop_front();
                        }
                        let decision =
                            nexus_harness_claude::native::forwarder::ClaudeStopHookDecision::EndsTurn {
                                turn_key,
                            };
                        let hook_gen = state.hook_generation;
                        state
                            .hook_stop_decisions
                            .push_back((hook_gen, record.end_offset, decision));
                        while state.hook_stop_decisions.len() > 128 {
                            state.hook_stop_decisions.pop_front();
                        }
                        state.open_turn_origin = None;
                        record_closed_prompt_id(
                            &mut state.closed_prompt_ids,
                            record.prompt_id.as_deref(),
                        );
                        state.open_reused_closed_prompt_id = false;
                        state.unknown = false;
                        state.ambiguous = false;
                        self.signal();
                    } else {
                        let provably_stale = record
                            .prompt_id
                            .as_deref()
                            .is_some_and(|id| state.closed_prompt_ids.iter().any(|old| old == id))
                            || state.open.as_ref().is_some_and(|open| {
                                matches!(
                                    (open.hook_at_ms, record.hook_at_ms),
                                    (Some(submit_at), Some(stop_at)) if stop_at < submit_at
                                ) || matches!(
                                    (open.prompt_id.as_deref(), record.prompt_id.as_deref()),
                                    (Some(open_pid), Some(stop_pid)) if open_pid != stop_pid
                                )
                            });
                        if provably_stale {
                            // A Stop/StopFailure that is provably stale (retired prompt_id,
                            // timestamp earlier than the open submit, or explicit prompt_id
                            // mismatch against the open turn): suppress it so it never reaches
                            // WsSink. Unproven keyless Stops stay PassThrough.
                            let hook_gen = state.hook_generation;
                            state.hook_stop_decisions.push_back((
                                hook_gen,
                                record.end_offset,
                                nexus_harness_claude::native::forwarder::ClaudeStopHookDecision::SuppressStale,
                            ));
                            while state.hook_stop_decisions.len() > 128 {
                                state.hook_stop_decisions.pop_front();
                            }
                        }
                        if state.open.as_ref().is_some_and(|open| {
                            // A delayed duplicate Stop of an already-retired turn, recorded before
                            // the current submit, is provably not about the current turn: ignore it
                            // rather than poisoning the current turn as ambiguous.
                            record.session_id == open.session_id
                                && record.prompt_id.as_deref().is_some_and(|id| {
                                    state.closed_prompt_ids.iter().any(|old| old == id)
                                })
                                && matches!((open.hook_at_ms, record.hook_at_ms),
                                    (Some(submit_at), Some(stop_at)) if stop_at < submit_at)
                        }) {
                            // Skip the rest of Stop handling too: its prompt id equals the reused
                            // id, so applying it would mark the current turn's prompt as stopped.
                            continue;
                        } else {
                            state.unknown = true;
                            state.ambiguous |= state.open.is_some();
                        }
                    }
                    hook_activity_events.push(if is_failure { "StopFailure" } else { "Stop" });
                    saw_stop_interrupt = true;
                    let session = state.native_session.clone();
                    if is_failure {
                        state.interrupted.mark_prompts_interrupted(
                            session.as_deref(),
                            stop_prompt_id.as_deref(),
                            hook_key_mark,
                            None,
                        );
                    } else {
                        state.interrupted.update_prompts_on_stop(
                            session.as_deref(),
                            stop_prompt_id.as_deref(),
                            hook_key_mark,
                        );
                    }
                    // Claude Code includes the authoritative `background_tasks` array on every
                    // `Stop` hook. Reconcile running subagents into `claude_hook` AND running
                    // non-subagent background tasks (background Bash shells, Monitors, etc.) into
                    // `claude_bg` so background processes keep the runtime non-idle (T-1184).
                    if let Some(bg_tasks) = record.background_tasks.as_ref() {
                        let fallback_started = record
                            .hook_at_ms
                            .and_then(|ms| i64::try_from(ms).ok())
                            .unwrap_or_else(nexus_common::now);
                        let mut subagent_summaries = Vec::new();
                        let mut background_summaries = Vec::new();
                        for bg in bg_tasks {
                            if bg.is_subagent() {
                                subagent_summaries.push(RuntimeSubagentSummary {
                                    id: format!("claude-subagent-{}", bg.id),
                                    who: bg
                                        .agent_type
                                        .clone()
                                        .unwrap_or_else(|| "subagent".to_string()),
                                    kind: RuntimeSubagentKind::ClaudeSubagent,
                                    task: bg.description.clone(),
                                    started_at: fallback_started,
                                    model: None,
                                    live: true,
                                });
                            } else if !state.finished_commands.contains(&bg.id) {
                                background_summaries.push(RuntimeSubagentSummary {
                                    id: background_command_key(&bg.id),
                                    who: bg
                                        .agent_type
                                        .clone()
                                        .unwrap_or_else(|| bg.task_type.clone()),
                                    kind: RuntimeSubagentKind::BackgroundProcess,
                                    task: bg.description.clone(),
                                    started_at: fallback_started,
                                    model: None,
                                    live: true,
                                });
                            }
                        }
                        subagent_actions.push(SubagentHookAction::Reconcile(subagent_summaries));
                        subagent_actions
                            .push(SubagentHookAction::ReconcileBackground(background_summaries));
                    }
                }
                Some("SessionStart") if record.source.as_deref() == Some("compact") => {
                    let manual = state.manual_compact_pending.take();
                    // Only an operator `/compact` (manual trigger) proves Claude was between
                    // turns, so any still-open turn is stale. An automatic compaction replaces
                    // context inside the foreground turn, which stays owned until its own Stop.
                    // Any newer hook submit or native input since that PreCompact belongs to a
                    // later prompt: the completion must not erase it.
                    if manual.is_some_and(|fence| {
                        state.open.as_ref().map(|o| o.end_offset) == fence.open_end_offset
                            && state.transcript_input_seq == fence.transcript_input_seq
                            && state.transcript_input_at_ms == fence.transcript_input_at_ms
                    }) {
                        if let Some(open) = state.open.take() {
                            state.open_turn_id = None;
                            state.open_turn_origin = None;
                            record_closed_prompt_id(
                                &mut state.closed_prompt_ids,
                                open.prompt_id.as_deref(),
                            );
                            for pending in inputs.iter_mut() {
                                if pending.receipt.as_ref().is_some_and(|receipt| {
                                    receipt.session_id == open.session_id
                                        && receipt.prompt_id == open.prompt_id
                                        && receipt.end_offset <= open.end_offset
                                }) {
                                    pending.terminal.store(true, Ordering::SeqCst);
                                }
                            }
                            self.signal();
                        }
                        state.open_reused_closed_prompt_id = false;
                        state.unknown = false;
                        state.ambiguous = false;
                        state.transcript_turn = ClaudeTurnAncestry::default();
                        state.pending_transcript_turn = ClaudeTurnAncestry::default();
                    }
                    saw_compact_end = state.open.is_none();
                    state.compaction_seq = state.compaction_seq.saturating_add(1);
                    state.last_compaction_signal = Some(ClaudeCompactionSignal::Ended);
                    saw_session_start = true;
                }
                Some("SessionStart") if state.open.is_some() => {
                    state.unknown = true;
                    state.ambiguous = true;
                    saw_session_start = true;
                }
                Some("SessionStart") => {
                    resumed = self.resume_root.as_ref() == state.native_session.as_ref()
                        && self.resume_root.is_some();
                    saw_session_start = true;
                }
                Some("PreCompact") => {
                    state.compaction_seq = state.compaction_seq.saturating_add(1);
                    state.last_compaction_signal = Some(ClaudeCompactionSignal::Started);
                    let manual = record.trigger.as_deref() == Some("manual");
                    state.manual_compact_pending = manual.then_some(ManualCompactFence {
                        open_end_offset: state.open.as_ref().map(|o| o.end_offset),
                        transcript_input_seq: state.transcript_input_seq,
                        transcript_input_at_ms: state.transcript_input_at_ms,
                    });
                    for pending in inputs.iter_mut().filter(|pending| {
                        manual
                            && pending.owner == self.owner
                            && pending.native_session == record.session_id
                            && pending.after_offset < record.end_offset
                            && pending.receipt.is_none()
                            && !pending.hook_absorbed
                            && !pending.superseded_by_redelivery
                            && !pending.awaits_our_enter()
                            && matches!(pending.receipt_kind, InputReceiptKind::ExactPrompt)
                            && is_verbatim_slash_compact(&pending.text)
                            && slash_compact_matches_instructions(
                                &pending.text,
                                record.custom_instructions.as_deref(),
                            )
                    }) {
                        pending.receipt = Some(record.clone());
                        pending.receipt_bound.store(true, Ordering::SeqCst);
                        pending.transcript_credited = true;
                        pending.hook_absorbed = true;
                        pending.accepted_at = Some(std::time::Instant::now());
                        pending.accepted.store(true, Ordering::SeqCst);
                        state.interrupted.mark_transcript_credited(pending.id);
                        pre_compact_accepted.push(pending.observer.clone());
                        break;
                    }
                }
                Some("PostCompact") => {
                    state.compaction_seq = state.compaction_seq.saturating_add(1);
                    state.last_compaction_signal = Some(ClaudeCompactionSignal::Ended);
                    if state.open.is_none() {
                        saw_compact_end = true;
                    }
                }
                Some(
                    ev @ ("PreToolUse"
                    | "PostToolUse"
                    | "PostToolUseFailure"
                    | "PermissionRequest"),
                ) => {
                    match ev {
                        "PreToolUse" => hook_activity_events.push("PreToolUse"),
                        "PostToolUse" => hook_activity_events.push("PostToolUse"),
                        "PostToolUseFailure" => hook_activity_events.push("PostToolUseFailure"),
                        _ => hook_activity_events.push("PermissionRequest"),
                    }
                    if from_helper {
                        continue;
                    }
                    // A main-agent tool-start hook (`PreToolUse` / `PermissionRequest`) with no
                    // open submit means Claude started a turn by itself (for example after a
                    // background command or helper finished). Never open on `PostToolUse` or
                    // `PostToolUseFailure`, which can land asynchronously after `Stop` or
                    // `Interrupted` has already closed the turn.
                    // Fail closed when resume_seed_unconfirmed or unknown: in doubt, do not open.
                    if matches!(ev, "PreToolUse" | "PermissionRequest")
                        && state.open.is_none()
                        && !state.ambiguous
                        && !state.resume_seed_unconfirmed
                        && !state.unknown
                        && state.valid_owner
                    {
                        let mut self_open = record.clone();
                        if self_open.session_id.is_none() {
                            self_open.session_id = state.native_session.clone();
                        }
                        if self_open.hook_at_ms.is_none() {
                            self_open.hook_at_ms = u64::try_from(nexus_common::now()).ok();
                        }
                        state.open = Some(self_open);
                        state.open_turn_id = Some(format!("turn-self-{}", uuid::Uuid::new_v4()));
                        state.open_turn_origin = Some(nexus_contracts::TurnOrigin::ByItself);
                        state.manual_compact_pending = None;
                        state.open_reused_closed_prompt_id = false;
                        state.revision = state.revision.saturating_add(1);
                    }
                    let pid = record
                        .prompt_id
                        .clone()
                        .or_else(|| state.open.as_ref().and_then(|open| open.prompt_id.clone()));
                    let session = state.native_session.clone();
                    state
                        .interrupted
                        .mark_active_prompts_replied(session.as_deref(), pid.as_deref());
                }
                Some("SubagentStart") => {
                    let pid = record
                        .prompt_id
                        .clone()
                        .or_else(|| state.open.as_ref().and_then(|open| open.prompt_id.clone()));
                    let session = state.native_session.clone();
                    state
                        .interrupted
                        .mark_active_prompts_replied(session.as_deref(), pid.as_deref());
                    if let Some(agent_id) = record.agent_id.as_deref().filter(|s| !s.is_empty()) {
                        let id = format!("claude-subagent-{agent_id}");
                        let who = record
                            .agent_type
                            .clone()
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| "subagent".to_string());
                        let started_at = record
                            .hook_at_ms
                            .and_then(|ms| i64::try_from(ms).ok())
                            .unwrap_or_else(nexus_common::now);
                        subagent_actions.push(SubagentHookAction::Upsert {
                            summary: RuntimeSubagentSummary {
                                id,
                                who,
                                kind: RuntimeSubagentKind::ClaudeSubagent,
                                task: record.task.clone(),
                                started_at,
                                model: record.model.clone(),
                                live: true,
                            },
                            transcript_path: record.agent_transcript_path.clone(),
                        });
                    }
                }
                Some("SubagentStop") => {
                    saw_subagent_stop = true;
                    let stopping_id = record
                        .agent_id
                        .as_deref()
                        .filter(|s| !s.is_empty());
                    if let Some(agent_id) = stopping_id {
                        subagent_actions.push(SubagentHookAction::Remove(format!(
                            "claude-subagent-{agent_id}"
                        )));
                    }
                    if let Some(bg_subagents) = record.background_tasks.as_ref() {
                        for bg in bg_subagents {
                            if Some(bg.id.as_str()) == stopping_id {
                                continue;
                            }
                            if let Some(desc) = bg.description.clone() {
                                subagent_actions.push(SubagentHookAction::Enrich {
                                    id: format!("claude-subagent-{}", bg.id),
                                    task: Some(desc),
                                    model: None,
                                });
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        if !complete {
            state.hook_read_incomplete = true;
            state.revision += u64::from(!state.unknown);
            state.unknown = true;
        } else if state.hook_read_incomplete {
            state.hook_read_incomplete = false;
            if !state.transcript_read_incomplete
                && state.open.is_none()
                && !state.ambiguous
                && state.unknown
            {
                state.unknown = false;
                state.revision = state.revision.saturating_add(1);
            }
        }
        let persist = Self::take_confirmed_for_persist(&mut state);
        drop(inputs);
        drop(state);
        if !pre_compact_accepted.is_empty() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                for observer in pre_compact_accepted {
                    handle.spawn(async move {
                        observer.accepted().await;
                    });
                }
            }
        }
        if let Some((model, effort)) = persist {
            self.notify_model_effort_persisted(model, effort);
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
                    apply_subagent_hook_actions(&tracker, subagent_actions);
                }
            }
        }
        if saw_session_start {
            self.kick_setup_monitor();
        }
        if (resumed
            || saw_session_start
            || saw_subagent_stop
            || saw_stop_interrupt
            || saw_compact_end)
            && complete
        {
            let source = self.hook_log.lock().unwrap().clone();
            if let (Some(path), Some(len)) = (source, file_len) {
                self.capture_adopted_idle(&path, Some(len));
            }
        }
        self.notify.notify_waiters();
        self.notify_model_state();
        if saw_stop_interrupt {
            self.submission_notify.notify_waiters();
        }
    }
    async fn accept_input(&self, record: &ClaudeHookRecord) -> bool {
        self.accept_native_user_input(record).await
    }
    async fn accept_input_client_message_id(
        &self,
        record: &ClaudeHookRecord,
    ) -> Option<Option<String>> {
        self.accept_native_user_input_with_client_message_id(record)
            .await
    }
    fn observe_transcript_source(&self, path: &Path, file_id: Option<&str>, file_len: u64) {
        *self.transcript_source.lock().unwrap() =
            Some((path.to_path_buf(), file_id.map(str::to_owned), file_len));
        let mut finished = Vec::new();
        let seeded_visible = self
            .transcript_queue
            .lock()
            .unwrap()
            .bind_source_with_queue_observer(path, file_id, file_len, |op| {
                if let Some(task) = queued_completion(op) {
                    finished.push(task);
                }
            });
        self.retire_queued_commands(finished);
        if seeded_visible {
            self.submission_notify.notify_waiters();
            self.notify.notify_waiters();
        }
    }
    fn observe_queue_operations(&self, ops: &[TranscriptQueueOperation]) {
        // A completion can be queued for hours before the next submit or Stop.
        self.retire_queued_commands(ops.iter().filter_map(queued_completion).collect());
        let mut enqueued = false;
        {
            let mut queue = self.transcript_queue.lock().unwrap();
            for op in ops {
                if queue.apply_operation(op) {
                    enqueued = true;
                }
            }
        }
        let bound_queued = self.bind_enqueued_queue_operations(ops);
        if enqueued || bound_queued {
            self.submission_notify.notify_waiters();
            self.notify.notify_waiters();
        }
    }
    async fn observe_transcript_inputs(&self, inputs: &[TranscriptUserInput]) {
        self.accept_transcript_inputs(inputs).await;
    }
    async fn observe_transcript_input_rows(&self, inputs: &[TranscriptUserInputRow]) {
        self.accept_transcript_input_rows(inputs).await;
    }
    fn observe_statusline(&self, snapshot: Option<&StatuslineSnapshot>) {
        let Some(snapshot) = snapshot else {
            return;
        };
        let mut wake = false;
        let mut persist = None;
        {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return;
            }
            let Some(root) = state.native_session.clone() else {
                return;
            };
            let Some(decoded) = decode_statusline(&snapshot.payload, &root, snapshot.observed_at)
            else {
                return;
            };
            // Keep `reportedActive.effort` strictly correlated with this exact snapshot's
            // `model.id`: never carry over an effort from a different snapshot or model.
            if let Some(model) = decoded.model.as_ref() {
                let next_active = StatuslineActiveModel {
                    native_session_id: root.clone(),
                    model_id: model.model_id.clone(),
                    display_name: model.display_name.clone(),
                    effort: model.effort.clone(),
                    observed_at: snapshot.observed_at,
                };
                if state.statusline_active.as_ref() != Some(&next_active) {
                    state.statusline_active = Some(next_active);
                    state.revision += 1;
                }
            }
            if state.model_switch.observe_statusline(
                &root,
                decoded.model.as_ref().map(|m| m.model_id.as_str()),
                decoded.effort.as_deref(),
                snapshot.observed_at,
            ) {
                state.revision += 1;
                wake = true;
                persist = Self::take_confirmed_for_persist(&mut state);
            }
            let mut revoke_reporter = false;
            if let Some(reporter) = state.model_reporting.as_mut() {
                let duplicate = reporter
                    .last_statusline
                    .as_ref()
                    .is_some_and(|(at, payload)| {
                        *at == snapshot.observed_at && *payload == snapshot.payload
                    });
                if !duplicate {
                    let supports_configured = reporter.reporting.profile().configured()
                        == nexus_contracts::ModelEvidenceCapability::Supported;
                    let telemetry_profile = reporter.reporting.profile().telemetry();
                    let supports_context = telemetry_profile.is_some_and(|p| {
                        p.context().capability()
                            == nexus_contracts::ModelEvidenceCapability::Supported
                    });
                    let supports_quota = telemetry_profile.is_some_and(|p| {
                        p.quota().capability()
                            == nexus_contracts::ModelEvidenceCapability::Supported
                    });
                    let has_model = supports_configured && decoded.model.is_some();
                    if has_model || supports_context || supports_quota {
                        if !reporter.reporting.sink().bind_native_root(&root) {
                            revoke_reporter = true;
                        } else {
                            if let Some(model) = decoded.model.as_ref().filter(|_| supports_configured)
                            {
                                if let Ok(source) = nexus_contracts::ModelObservationSource::new(
                                    nexus_harness_claude::native::statusline::SOURCE,
                                ) {
                                    let obs = nexus_contracts::ModelObservation {
                                        model_id: model.model_id.clone(),
                                        provider_id: None,
                                        source,
                                        observed_at: snapshot.observed_at,
                                        native_session_id: Some(root.clone()),
                                        native_turn_id: None,
                                        native_message_id: None,
                                        native_reported_at: None,
                                    };
                                    if obs.validate().is_ok() {
                                        let update =
                                            nexus_contracts::model_report::NativeModelUpdate {
                                                native_session_id: root.clone(),
                                                field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                                                value: nexus_contracts::model_report::ModelEvidenceValue::Observed(obs),
                                            };
                                        if !reporter.reporting.sink().observe(update) {
                                            revoke_reporter = true;
                                        }
                                    }
                                }
                            }
                            if !revoke_reporter && (supports_context || supports_quota) {
                                for update in decoded.updates {
                                    let allowed = match &update {
                                        nexus_contracts::telemetry::NativeTelemetryUpdate::Context { .. } => {
                                            supports_context
                                        }
                                        nexus_contracts::telemetry::NativeTelemetryUpdate::Quota { .. } => {
                                            supports_quota
                                        }
                                        nexus_contracts::telemetry::NativeTelemetryUpdate::Usage { .. } => {
                                            false
                                        }
                                    };
                                    if !allowed {
                                        continue;
                                    }
                                    if !reporter.reporting.sink().observe_telemetry(update) {
                                        revoke_reporter = true;
                                        break;
                                    }
                                }
                            }
                            if !revoke_reporter {
                                reporter.last_statusline =
                                    Some((snapshot.observed_at, snapshot.payload.clone()));
                            }
                        }
                    }
                }
            }
            if revoke_reporter {
                state.model_reporting.take();
            }
        }
        if let Some((model, effort)) = persist {
            self.notify_model_effort_persisted(model, effort);
        }
        if wake {
            self.notify.notify_waiters();
        }
        self.notify_model_state();
    }

    fn observe_local_command_output(
        &self,
        session_id: &str,
        output: &str,
        at_ms: Option<i64>,
        record_offset: Option<u64>,
    ) {
        let mut wake = false;
        let mut persist = None;
        {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner || state.native_session.as_deref() != Some(session_id) {
                return;
            }
            if state
                .model_switch
                .observe_effort_command_output(session_id, output, at_ms, record_offset)
            {
                state.revision += 1;
                wake = true;
                persist = Self::take_confirmed_for_persist(&mut state);
            }
            if is_claude_compaction_refusal(output) {
                state.compaction_seq = state.compaction_seq.saturating_add(1);
                state.last_compaction_signal =
                    Some(ClaudeCompactionSignal::Refused(output.trim().to_owned()));
                wake = true;
            }
        }
        if let Some((model, effort)) = persist {
            self.notify_model_effort_persisted(model, effort);
        }
        if wake {
            self.notify.notify_waiters();
        }
        self.notify_model_state();
    }

    fn observe_compaction_event(&self, phase: &str, detail: Option<&str>) {
        let signal = match phase {
            "started" => Some(ClaudeCompactionSignal::Started),
            "ended" => Some(ClaudeCompactionSignal::Ended),
            "cleared" => detail
                .map(str::trim)
                .filter(|d| !d.is_empty())
                .map(|d| ClaudeCompactionSignal::Refused(d.to_owned())),
            _ => None,
        };
        let Some(signal) = signal else {
            return;
        };
        let wake = {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                false
            } else {
                state.compaction_seq = state.compaction_seq.saturating_add(1);
                state.last_compaction_signal = Some(signal);
                true
            }
        };
        if wake {
            self.notify.notify_waiters();
        }
    }
}

fn is_claude_compaction_refusal(output: &str) -> bool {
    let lower = output.trim().to_ascii_lowercase();
    !lower.is_empty()
        && (lower.contains("not enough messages to compact")
            || lower.contains("nothing to compact")
            || lower.contains("error during compaction")
            || lower.contains("failed to compact"))
}

/// Resolve the bridge paths for a runtime from Claude-owned sidecar state, falling back to the
/// deterministic `~/.nexus/claude-sessions/<runtime>/bridge` layout used during launch.
pub async fn claude_native_paths_for_runtime(
    store: &Store,
    session: &SessionId,
) -> Result<ClaudeNativeBridgePaths, NexusError> {
    let state = ClaudeRuntimeStateRepo::new(store)
        .find_by_runtime_id(session)
        .await?;
    if let Some(bridge_dir) = state.and_then(|row| row.bridge_dir) {
        return Ok(paths_from_bridge_dir(bridge_dir));
    }
    Ok(ClaudeNativeBridgePaths::new(
        &default_nexus_state_dir(),
        session,
    ))
}

/// Spawn a poll loop that forwards Claude hook records into `events`. `TurnEnd`,
/// `SessionStart`/user-input, and compaction records ring the session bell so pending bus
/// deliveries can be retried after the headed runtime becomes idle or redraws around compaction.
pub fn spawn_claude_native_forwarder(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
) -> tokio::task::JoinHandle<()> {
    spawn_claude_native_forwarder_with_tool_events(
        store, session, paths, events, bell, poll_ms, None, None,
    )
}

/// Spawn a Claude forwarder with an optional ephemeral gateway developer-event publisher.
pub fn spawn_claude_native_forwarder_with_tool_events(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
    tool_events: Option<Arc<dyn ClaudeToolObservationSink>>,
    completion: Option<Arc<ClaudeTurnCompletion>>,
) -> tokio::task::JoinHandle<()> {
    spawn_native_forwarder_with_shutdown(
        store,
        session,
        paths,
        events,
        bell,
        poll_ms,
        tool_events,
        completion,
        tokio_util::sync::CancellationToken::new(),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_native_forwarder_with_shutdown(
    store: Arc<Store>,
    session: SessionId,
    paths: ClaudeNativeBridgePaths,
    events: Arc<dyn EventSink>,
    bell: Bell,
    poll_ms: u64,
    tool_events: Option<Arc<dyn ClaudeToolObservationSink>>,
    completion: Option<Arc<ClaudeTurnCompletion>>,
    shutdown: tokio_util::sync::CancellationToken,
) -> tokio::task::JoinHandle<()> {
    struct ModelLifetime {
        completion: Option<Arc<ClaudeTurnCompletion>>,
        scrub_cancel: Arc<AtomicBool>,
    }
    impl Drop for ModelLifetime {
        fn drop(&mut self) {
            self.scrub_cancel.store(true, Ordering::SeqCst);
            if let Some(owner) = &self.completion {
                owner.close_model_reporting();
                owner.clear_tracked_subagents();
            }
        }
    }
    struct ScrubInFlightGuard(Arc<AtomicBool>);
    impl Drop for ScrubInFlightGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    // Construct outside the future: cancellation before its first poll must close admission too.
    let scrub_cancel = Arc::new(AtomicBool::new(false));
    let model_lifetime = ModelLifetime {
        completion: completion.clone(),
        scrub_cancel: scrub_cancel.clone(),
    };
    tokio::spawn(async move {
        let _model_lifetime = model_lifetime;
        let delay = Duration::from_millis(poll_ms.max(1));
        let scrub_in_flight = Arc::new(AtomicBool::new(false));
        let scrub_schedule = Arc::new(std::sync::Mutex::new(FullPrefixVerifySchedule {
            last_completed_at: std::time::Instant::now(),
            last_scrub_duration: Duration::ZERO,
            last_verified_fingerprint: None,
            last_verified_generation: None,
        }));
        let mut watcher = TranscriptFileWatcher::from_bridge_paths(&paths);
        loop {
            if shutdown.is_cancelled() || completion.as_ref().is_some_and(|c| !c.is_current()) {
                break;
            }
            // Bounded-rate off-hot-path full-prefix verification: runs at most one non-overlapping
            // chunked scrub after a duty-cycle-bounded cooldown (longer when the file has not
            // changed since the last passing full scrub) and fails closed if any byte in
            // `0..checkpoint.byte_floor()` disagrees with the retained checkpoint.
            if let Some(owner) = &completion {
                let maybe_due = {
                    let guard = scrub_schedule
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let min_cooldown = next_full_prefix_verify_cooldown(
                        guard.last_scrub_duration,
                        false,
                    );
                    guard.last_completed_at.elapsed() >= min_cooldown
                };
                if maybe_due && !scrub_in_flight.swap(true, Ordering::SeqCst) {
                    if let Some((generation, checkpoint)) = owner.snapshot_model_checkpoint() {
                        let current_fp = checkpoint.file_stat_fingerprint();
                        let should_run = {
                            let guard = scrub_schedule
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            let unchanged = current_fp.is_some()
                                && guard.last_verified_generation == Some(generation)
                                && guard.last_verified_fingerprint == current_fp;
                            let cooldown = next_full_prefix_verify_cooldown(
                                guard.last_scrub_duration,
                                unchanged,
                            );
                            guard.last_completed_at.elapsed() >= cooldown
                        };
                        if should_run {
                            let (owner, session_for_log, cancel, in_flight, schedule) = (
                                owner.clone(),
                                session.clone(),
                                scrub_cancel.clone(),
                                scrub_in_flight.clone(),
                                scrub_schedule.clone(),
                            );
                            tokio::task::spawn_blocking(move || {
                                let _guard = ScrubInFlightGuard(in_flight);
                                let started = std::time::Instant::now();
                                let outcome = checkpoint.verify_full_prefix_rate_limited(
                                    FULL_PREFIX_VERIFY_STEP_BYTES,
                                    FULL_PREFIX_VERIFY_STEP_PAUSE,
                                    &cancel,
                                );
                                let elapsed = started.elapsed();
                                if outcome == Some(false) {
                                    tracing::warn!(
                                        target: "nexus::claude_native_forwarder",
                                        session = %session_for_log,
                                        "native transcript full-prefix continuity mismatch detected off hot path; revoking model reporting fail-closed"
                                    );
                                    owner.revoke_model_reporting_if_generation(generation);
                                }
                                let mut guard = schedule
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                guard.last_completed_at = std::time::Instant::now();
                                guard.last_scrub_duration = elapsed;
                                if outcome == Some(true) {
                                    guard.last_verified_generation = Some(generation);
                                    guard.last_verified_fingerprint = current_fp;
                                }
                            });
                        } else {
                            scrub_in_flight.store(false, Ordering::SeqCst);
                        }
                    } else {
                        scrub_in_flight.store(false, Ordering::SeqCst);
                    }
                }
            }
            match forward_once_with_observations(
                store.clone(),
                session.clone(),
                paths.clone(),
                events.clone(),
                tool_events.clone(),
                completion
                    .clone()
                    .map(|c| c as Arc<dyn ClaudeHookObservationSink>),
            )
            .await
            {
                Ok(stats) => {
                    if let Some(owner) = &completion {
                        owner.observe_forwarder_stats(&stats);
                        owner.reconcile_interrupted_operator_settlements();
                    }
                    if stats.non_compact_session_start_idle {
                        let open_after_start = completion
                            .as_ref()
                            .is_some_and(|owner| owner.activity.lock().unwrap().open.is_some());
                        if !open_after_start {
                            let store_is_busy = nexus_store::repos::Sessions::new(&store)
                                .find_by_session_id(&session)
                                .await
                                .ok()
                                .flatten()
                                .is_some_and(|row| row.presence.as_deref() == Some("busy"));
                            let replayed_open_turn_without_stop =
                                stats.text_events + stats.tool_call_events > 0
                                    && stats.turn_end_events == 0;
                            if store_is_busy || replayed_open_turn_without_stop {
                                events
                                    .emit(nexus_contracts::events::WsEvent::AgentUpdate {
                                        session_id: session.clone(),
                                        kind: nexus_contracts::AgentUpdateKind::TurnEnd,
                                        data: serde_json::json!({
                                            "status": "interrupted",
                                            "reason": "session_restart",
                                        }),
                                    })
                                    .await;
                            }
                        }
                    }
                    spawn_archive_for_lifecycle_stats(store.clone(), session.clone(), stats);
                    if should_ring_delivery_for_stats(stats) {
                        bell.ring(&session);
                    }
                    if stats.text_events + stats.turn_end_events + stats.compaction_events > 0 {
                        tracing::debug!(
                            target: "nexus::claude_native_forwarder",
                            session = %session,
                            text_events = stats.text_events,
                            turn_end_events = stats.turn_end_events,
                            compaction_events = stats.compaction_events,
                            "forwarded Claude native bridge records"
                        );
                    }
                }
                Err(error) => {
                    // Only true identity ambiguity revokes model reporting fail-closed; transient
                    // SQLite/store errors (e.g. SQLITE_BUSY on cursor updates) must retry on the
                    // next poll without permanently leaving `observerActive: false`.
                    if matches!(error, NexusError::Ambiguous(_)) {
                        if let Some(owner) = &completion {
                            owner.close_model_reporting();
                        }
                    }
                    tracing::warn!(
                        target: "nexus::claude_native_forwarder",
                        session = %session,
                        error = %error,
                        "Claude native bridge forward pass failed"
                    );
                }
            }
            if shutdown.is_cancelled() {
                break;
            }
            if let Some(owner) = completion.as_ref() {
                if let Some((path, _, _)) = owner.transcript_source.lock().unwrap().as_ref() {
                    watcher.set_path(2, path);
                }
                let wake = owner.receipt_poll_wake().notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                if owner.has_in_flight_receipt_wait() || owner.fast_poll_active() {
                    let fast_delay = delay.min(FAST_RECEIPT_POLL);
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = watcher.wait_with_timeout(fast_delay) => {}
                    }
                } else if owner.is_current() {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = watcher.wait_or_future(delay, wake) => {}
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = watcher.wait_with_timeout(delay) => {}
                }
            }
        }
    })
}

/// Gateway-backed, observation-only sink for Claude native tool-call phases.
pub struct GatewayClaudeToolObservationSink {
    publisher: GatewayStreamPublisher,
    agent_name: String,
}

impl GatewayClaudeToolObservationSink {
    pub fn new(publisher: GatewayStreamPublisher, agent_name: String) -> Self {
        Self {
            publisher,
            agent_name,
        }
    }
}

impl ClaudeToolObservationSink for GatewayClaudeToolObservationSink {
    fn publish_tool_call(&self, session: &SessionId, observation: ToolCallObservation) {
        self.publisher.publish_tool_call_observation_retaining_pre(
            session,
            &self.agent_name,
            observation,
        );
    }

    fn reset_tool_call_dedupe(&self, session: &SessionId) {
        self.publisher.reset_tool_call_dedupe(session);
    }
}

fn spawn_archive_for_lifecycle_stats(
    store: Arc<Store>,
    session: SessionId,
    stats: ClaudeForwarderStats,
) {
    if store.has_split_authority() {
        return;
    }
    let Some(last_event) = archive_event_for_stats(stats) else {
        return;
    };
    tokio::spawn(async move {
        if let Err(error) = archive_claude_once(store, &session, Some(last_event)).await {
            tracing::warn!(
                target: "nexus::transcript_archive",
                session = %session,
                error = %error,
                "Claude transcript archive lifecycle pass failed"
            );
        }
    });
}

fn archive_event_for_stats(stats: ClaudeForwarderStats) -> Option<String> {
    if stats.compaction_events > 0 {
        Some("Compact".to_string())
    } else if stats.turn_end_events > 0 {
        Some("Stop".to_string())
    } else if stats.session_start_events > 0 {
        Some("SessionStart".to_string())
    } else {
        None
    }
}

fn should_ring_delivery_for_stats(stats: ClaudeForwarderStats) -> bool {
    stats.session_start_events > 0
        || stats.turn_end_events > 0
        || stats.compaction_events > 0
        || stats.user_input_events > 0
}

fn paths_from_bridge_dir(bridge_dir: PathBuf) -> ClaudeNativeBridgePaths {
    ClaudeNativeBridgePaths {
        settings_path: bridge_dir.join("settings.json"),
        hook_log_path: hook_log_path(&bridge_dir),
        message_delta_log_path: message_delta_log_path(&bridge_dir),
        identity_path: identity_path(&bridge_dir),
        statusline_path: statusline_path(&bridge_dir),
        bridge_dir,
    }
}

fn default_nexus_state_dir() -> PathBuf {
    nexus_common::resolve_nexus_home()
}

enum SubagentHookAction {
    ClearAll,
    Upsert {
        summary: RuntimeSubagentSummary,
        transcript_path: Option<String>,
    },
    Remove(String),
    Reconcile(Vec<RuntimeSubagentSummary>),
    ReconcileBackground(Vec<RuntimeSubagentSummary>),
    Enrich {
        id: String,
        task: Option<String>,
        model: Option<String>,
    },
}

fn is_task_notification_prompt(prompt: &str) -> bool {
    prompt.trim_start().starts_with("<task-notification>")
}

fn extract_xml_tag_value<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let rest = &xml[start..];
    let end = rest.find(&close)?;
    let val = rest[..end].trim();
    (!val.is_empty() && val.len() <= 256 && !val.chars().any(char::is_control)).then_some(val)
}

fn background_command_key(id: &str) -> String {
    format!("claude-bg-{id}")
}

fn record_finished_command(ids: &mut VecDeque<String>, id: &str) {
    if !ids.iter().any(|known| known == id) {
        ids.push_back(id.to_owned());
        if ids.len() > 256 {
            ids.pop_front();
        }
    }
}

fn queued_completion(op: &TranscriptQueueOperation) -> Option<(String, String)> {
    if op.kind != TranscriptQueueOperationKind::Enqueue {
        return None;
    }
    let id = completed_task_notification_id(op.content.as_deref()?)?;
    Some((op.session_id.clone()?, id))
}

impl ClaudeTurnCompletion {
    fn retire_queued_commands(&self, finished: Vec<(String, String)>) {
        if finished.is_empty() {
            return;
        }
        let matching = {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return;
            }
            let mut matching = Vec::new();
            for (session, id) in finished {
                if state.native_session.as_deref() == Some(session.as_str()) {
                    record_finished_command(&mut state.finished_commands, &id);
                    matching.push(id);
                }
            }
            matching
        };
        let Some(tracker) = self.subagents.lock().unwrap().clone() else {
            return;
        };
        for id in matching {
            tracker
                .sink
                .remove_live(&tracker.runtime_id, &background_command_key(&id));
        }
    }
}

/// Extract the finished background task id when a `<task-notification>` prompt reports a terminal
/// status so `claude_bg` does not remain busy if the resulting self-started turn ends by interrupt
/// without a `Stop` hook.
fn completed_task_notification_id(prompt: &str) -> Option<String> {
    if !is_task_notification_prompt(prompt) {
        return None;
    }
    let task_id = extract_xml_tag_value(prompt, "task-id")?;
    if task_id.chars().any(char::is_whitespace) {
        return None;
    }
    let status = extract_xml_tag_value(prompt, "status")?.to_ascii_lowercase();
    matches!(
        status.as_str(),
        "completed"
            | "failed"
            | "error"
            | "killed"
            | "stopped"
            | "cancelled"
            | "canceled"
            | "timed_out"
            | "timeout"
    )
    .then(|| task_id.to_string())
}

fn apply_subagent_hook_actions(tracker: &ClaudeSubagentTracker, actions: Vec<SubagentHookAction>) {
    for action in actions {
        match action {
            SubagentHookAction::ClearAll => {
                tracker.sink.clear_all(&tracker.runtime_id);
                tracker
                    .sink
                    .registry()
                    .clear_source(&tracker.runtime_id, "claude_bg");
            }
            SubagentHookAction::Upsert {
                summary,
                transcript_path,
            } => {
                let id = summary.id.clone();
                let needs_enrichment = summary.task.is_none() || summary.model.is_none();
                tracker.sink.upsert_live(
                    &tracker.runtime_id,
                    tracker.agent_id.as_deref(),
                    summary,
                );
                if needs_enrichment {
                    if let Some(path) = transcript_path {
                        if let Ok(handle) = tokio::runtime::Handle::try_current() {
                            let registry = tracker.sink.registry().clone();
                            let runtime_id = tracker.runtime_id.clone();
                            handle.spawn_blocking(move || {
                                let (task, model) = read_subagent_transcript_head(Path::new(&path));
                                registry.update_metadata_if_present(&runtime_id, &id, task, model);
                            });
                        }
                    }
                }
            }
            SubagentHookAction::Remove(id) => {
                tracker.sink.remove_live(&tracker.runtime_id, &id);
            }
            SubagentHookAction::Reconcile(summaries) => {
                tracker.sink.reconcile_live(
                    &tracker.runtime_id,
                    tracker.agent_id.as_deref(),
                    summaries,
                );
            }
            SubagentHookAction::ReconcileBackground(summaries) => {
                tracker.sink.registry().replace_source(
                    &tracker.runtime_id,
                    tracker.agent_id.as_deref(),
                    "claude_bg",
                    summaries,
                );
            }
            SubagentHookAction::Enrich { id, task, model } => {
                tracker.sink.registry().update_metadata_if_present(
                    &tracker.runtime_id,
                    &id,
                    task,
                    model,
                );
            }
        }
    }
}

fn read_subagent_transcript_head(path: &Path) -> (Option<String>, Option<String>) {
    use std::io::Read as _;
    const MAX_HEAD_BYTES: usize = 16 * 1024;
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return (None, None);
    };
    if !meta.file_type().is_file() {
        return (None, None);
    }
    let Ok(file) = std::fs::File::open(path) else {
        return (None, None);
    };
    let mut buf = Vec::with_capacity(MAX_HEAD_BYTES.min(meta.len() as usize));
    if file
        .take(MAX_HEAD_BYTES as u64)
        .read_to_end(&mut buf)
        .is_err()
    {
        return (None, None);
    }
    let text = String::from_utf8_lossy(&buf);
    let mut task: Option<String> = None;
    let mut model: Option<String> = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if task.is_none() {
            let is_user = value.get("type").and_then(Value::as_str) == Some("user")
                || value.pointer("/message/role").and_then(Value::as_str) == Some("user");
            if is_user {
                let raw = value
                    .pointer("/message/content")
                    .or_else(|| value.get("content"))
                    .and_then(|content| {
                        content.as_str().map(str::to_owned).or_else(|| {
                            content.as_array().and_then(|items| {
                                items.iter().find_map(|item| {
                                    item.get("text").and_then(Value::as_str).map(str::to_owned)
                                })
                            })
                        })
                    });
                if let Some(raw_text) = raw {
                    let cleaned = raw_text.split_whitespace().collect::<Vec<_>>().join(" ");
                    if !cleaned.is_empty() {
                        task = Some(if cleaned.chars().count() > 160 {
                            let mut s: String = cleaned.chars().take(159).collect();
                            s.push('…');
                            s
                        } else {
                            cleaned
                        });
                    }
                }
            }
        }
        if model.is_none() {
            model = value
                .pointer("/message/model")
                .or_else(|| value.get("model"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if task.is_some() && model.is_some() {
            break;
        }
    }
    (task, model)
}

/// Set a reserved place to last at least `hold` from now (never shortened).
pub(crate) fn extend_reserve(reserved: &Mutex<Option<std::time::Instant>>, hold: Duration) {
    let until = std::time::Instant::now() + hold;
    let mut reserved = reserved.lock().unwrap();
    if reserved.is_none_or(|at| at < until) {
        *reserved = Some(until);
    }
}

#[cfg(all(test))]
#[path = "../../tests/unit/claude_native_forwarder.rs"]
mod tests;

impl ClaudeTurnCompletion {
    pub(crate) fn set_model_effort_persister(
        &self,
        persister: Arc<dyn Fn(String, Option<String>) + Send + Sync>,
    ) {
        *self.persist_model_effort.lock().unwrap() = Some(persister);
    }

    fn take_confirmed_for_persist(state: &mut ClaudeActivity) -> Option<(String, Option<String>)> {
        let root = state.native_session.as_deref()?;
        let (request_id, model, effort) = state.model_switch.confirmed_selection(root)?;
        if state.last_persisted_switch_id == Some(request_id) {
            return None;
        }
        state.last_persisted_switch_id = Some(request_id);
        Some((model, effort))
    }

    fn notify_model_effort_persisted(&self, model: String, effort: Option<String>) {
        if let Some(cb) = self.persist_model_effort.lock().unwrap().clone() {
            cb(model, effort);
        }
    }

    pub(crate) fn switch_state(&self) -> (u64, Option<String>, Value) {
        let state = self.activity.lock().unwrap();
        (
            state.revision,
            state.native_session.clone(),
            state.model_switch.json(),
        )
    }

    /// Drain a pending not-confirmed switch outcome once so the daemon can invoke
    /// the proxy fallback (`proxy_control::claude_route`).
    #[allow(dead_code)]
    pub(crate) fn take_model_switch_fallback(&self) -> Option<ModelSwitchNotConfirmed> {
        self.activity
            .lock()
            .unwrap()
            .model_switch
            .take_not_confirmed_fallback()
    }

    /// Drain a native `PostModelSwitch` observation (queued or manual terminal `/model`)
    /// so the daemon can clear any active proxy fallback override.
    #[allow(dead_code)]
    pub(crate) fn take_post_model_switch_observed(&self) -> Option<PostModelSwitchObserved> {
        self.activity
            .lock()
            .unwrap()
            .model_switch
            .take_post_model_switch_observed()
    }

    pub(crate) fn switch_state_with_active(
        &self,
    ) -> (
        u64,
        Option<String>,
        Value,
        Option<StatuslineActiveModel>,
        Option<String>,
    ) {
        let state = self.activity.lock().unwrap();
        let root = state.native_session.clone();
        let confirmed_choice = root
            .as_deref()
            .and_then(|r| state.model_switch.last_confirmed_choice(r))
            .map(str::to_owned);
        (
            state.revision,
            root,
            state.model_switch.json(),
            state.statusline_active.clone(),
            confirmed_choice,
        )
    }

    /// The caller holds the input lane through Escape. Neither a known open
    /// turn nor a now-proven idle boundary lets this path retire the selection.
    pub(super) fn retire_unwritten_model_for_stop(&self) -> bool {
        let mut state = self.activity.lock().unwrap();
        if !state.valid_owner || state.model_switch.reason() != Some(QUEUED) {
            return false;
        }
        // A worker's last diagnostic can outlive the hook update that proves idle.
        let Err(guard) = self.model_native_stage_boundary(&state) else {
            return false;
        };
        if !state.model_switch.retire_unwritten_for_stop(guard) {
            return false;
        }
        state.revision += 1;
        tracing::info!(
            target: "nexus::model_switch",
            observation_owner = %self.owner,
            observation_revision = state.revision,
            "retired unwritten headed model switch for explicit Stop"
        );
        drop(state);
        self.notify.notify_waiters();
        self.notify_model_state();
        true
    }

    pub(crate) fn can_interrupt_before_queued_model(&self) -> bool {
        let state = self.activity.lock().unwrap();
        state.valid_owner
            && !state.unknown
            && !state.ambiguous
            && state.open.is_some()
            && state.model_switch.queued_command().is_some()
            && !state.model_switch.stage_write_unsettled()
            && !state.model_switch.blocked_by_old_command()
            && !state.model_switch.composer_check_active(std::time::Instant::now())
    }

    /// No model switch is queued, staged, waiting on its confirmation or on a composer check: an
    /// interrupt key written without the input lane cannot land inside one.
    pub(crate) fn model_switch_quiet(&self) -> bool {
        let state = self.activity.lock().unwrap();
        !state.model_switch.blocks_prompt()
            && !state.model_switch.blocked_by_old_command()
            && !state.model_switch.composer_check_active(std::time::Instant::now())
    }

    fn transcript_source_snapshot(&self) -> Option<(PathBuf, Option<String>, u64)> {
        self.transcript_source.lock().unwrap().clone()
    }

    fn transcript_floor(state: &ClaudeActivity) -> Option<u64> {
        state
            .model_reporting
            .as_ref()?
            .source
            .as_ref()?
            .current_byte_floor()
    }

    fn transcript_floor_with_source(
        state: &ClaudeActivity,
        source: Option<&(PathBuf, Option<String>, u64)>,
    ) -> Option<u64> {
        if let Some(floor) = Self::transcript_floor(state) {
            return Some(floor);
        }
        let (path, _, cached_len) = source?;
        match std::fs::symlink_metadata(path) {
            Ok(meta) if meta.file_type().is_file() => Some(meta.len()),
            Ok(_) => Some(*cached_len),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(0),
            Err(_) => Some(*cached_len),
        }
    }

    fn hook_length(&self, state: &ClaudeActivity) -> Option<u64> {
        let path = self.hook_log.lock().unwrap();
        match path.as_ref() {
            Some(path) => std::fs::metadata(path).ok().map(|meta| meta.len()),
            None => state.model_switch.hook_len,
        }
    }

    pub(crate) async fn queue_model(
        self: &Arc<Self>,
        input: Arc<dyn HarnessInput>,
        catalog: &ModelCatalog,
        params: QueuedModelSwitchParams,
    ) -> Result<Value, ContractError> {
        let check = super::services::acp_session::capture_configure_check()?;
        // A held delivery can keep the lane with no deadline: never wait it out here; the
        // caller retries.
        let _lane = tokio::time::timeout(MODEL_QUEUE_LANE_WAIT, self.lock_input())
            .await
            .map_err(|_| ContractError {
                code: codes::INTERNAL_ERROR,
                message: nexus_pty::headed_pre_entry_deferred_error(
                    "the input lane is busy with another delivery; the model switch was not queued, retry",
                ),
            })?;
        let invalid = |message: &str| ContractError {
            code: codes::INVALID_PARAMS,
            message: message.into(),
        };
        let transcript_source = self.transcript_source_snapshot();
        {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return Err(invalid("native binding was replaced"));
            }
            let root = state
                .native_session
                .clone()
                .ok_or_else(|| invalid("native session identity is unavailable"))?;
            let after_offset = self
                .hook_length(&state)
                .unwrap_or(state.offset)
                .max(state.offset);
            let transcript_floor =
                Self::transcript_floor_with_source(&state, transcript_source.as_ref());
            let active_model_id = state
                .statusline_active
                .as_ref()
                .filter(|active| active.native_session_id == root)
                .map(|active| active.model_id.clone());
            let explicit_choice = state
                .model_switch
                .last_confirmed_choice(&root)
                .map(str::to_owned);
            let active_choice_id = active_model_id
                .as_deref()
                .and_then(|active| catalog.resolve_choice_id(active, explicit_choice.as_deref()));
            state.revision += 1;
            if !state.model_switch.queue(
                root,
                params,
                catalog,
                active_model_id.as_deref(),
                active_choice_id.as_deref(),
                after_offset,
                transcript_floor,
                check,
            )? {
                let sw = state.model_switch.json();
                drop(state);
                self.notify_model_state();
                return Ok(json!({"modelSwitch":sw}));
            }
            if state.model_switch_worker {
                let sw = state.model_switch.json();
                drop(state);
                self.notify.notify_waiters();
                self.notify_model_state();
                return Ok(json!({"modelSwitch":sw}));
            }
            state.model_switch_worker = true;
        }
        let owner = self.clone();
        // The task owns this captured binding. Replacement wakes the task and revokes
        // its emission authority. The caller canceling after acceptance cannot replay a write.
        tokio::spawn(async move {
            let mut reported_lane_wait = false;
            loop {
                let changed = owner.notify.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let stop_worker = {
                    // Bounded, so a worker whose binding was replaced while a held delivery kept
                    // the lane ends instead of waiting on it.
                    let Ok(_lane) =
                        tokio::time::timeout(MODEL_QUEUE_LANE_WAIT, owner.lock_input()).await
                    else {
                        let mut state = owner.activity.lock().unwrap();
                        if !state.valid_owner {
                            state.model_switch_worker = false;
                            return;
                        }
                        if !reported_lane_wait {
                            // The other lane owner may already be staging bytes.
                            // Log this worker's wait, not a zero-write proof.
                            tracing::info!(
                                target: "nexus::model_switch",
                                observation_owner = %owner.owner,
                                stage_guard = ModelStageGuard::InputLaneBusy.as_str(),
                                "headed model worker waiting for the input lane"
                            );
                            reported_lane_wait = true;
                        }
                        continue;
                    };
                    reported_lane_wait = false;
                    if !owner.dispatch_model(&*input).await {
                        owner.confirm_model_dialog(&*input).await;
                        let mut state = owner.activity.lock().unwrap();
                        if state.valid_owner && state.model_switch.blocked_by_old_command() {
                            Self::observe_model_dialog(&mut state, &*input);
                        }
                        let now = std::time::Instant::now();
                        state.model_switch.expire_late_dialog_watch_if_due(now);
                        let has_late_watch = state.valid_owner
                            && !state.model_switch.blocked_by_old_command()
                            && state.model_switch.has_active_late_dialog_watch(now);
                        let stop = !state.valid_owner
                            || (!state.model_switch.has_staged_draft()
                                && !state.model_switch.blocked_by_old_command()
                                && state.model_switch.queued_command().is_none()
                                && !has_late_watch);
                        if stop {
                            state.model_switch_worker = false;
                        }
                        stop
                    } else {
                        false
                    }
                };
                owner.notify_model_state();
                if stop_worker {
                    return;
                }
                // Periodically recheck the native dialog while this binding owns one.
                // Hook notifications usually wake the lane first.
                tokio::select! { _ = changed => {}, _ = tokio::time::sleep(Duration::from_millis(500)) => {} }
            }
        });
        let sw = self.switch_state().2;
        self.notify_model_state();
        Ok(json!({"modelSwitch":sw}))
    }

    fn observe_model_dialog(state: &mut ClaudeActivity, input: &dyn HarnessInput) {
        // The hook forwarder wakes the lane frequently. A tmux screen read is
        // a child process, so sample at most every two seconds in the background.
        let now = std::time::Instant::now();
        if state
            .next_model_screen_check
            .is_some_and(|deadline| now < deadline)
        {
            return;
        }
        state.next_model_screen_check = Some(now + Duration::from_secs(2));
        if state
            .model_switch
            .terminal_surface(input.slash_command_surface())
        {
            state.revision += 1;
        }
    }

    async fn confirm_model_dialog(&self, input: &dyn HarnessInput) {
        enum ConfirmAction {
            Active(PendingAutomatedWrite, SlashCommandStep),
            Late(PendingAutomatedWrite, SlashCommandStep),
        }

        let action = {
            // Binding retirement and attached interrupts acquire this lane first.
            let _write = self.raw_write_lane.lock().unwrap();
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return;
            }
            let Some(terminal) = input.operator_prompt_screen() else {
                return;
            };
            let Some(root) = state.native_session.clone() else {
                return;
            };
            let now = std::time::Instant::now();
            state.model_switch.expire_late_dialog_watch_if_due(now);

            if state.model_switch.blocked_by_old_command() {
                let Some((command, submitted_key_seq)) =
                    state.model_switch.confirmation_command(&root)
                else {
                    return;
                };
                if state.open.is_some()
                    || state.ambiguous
                    || state.model_switch.hook_len.is_none()
                    || self.hook_length(&state) != state.model_switch.hook_len
                    || terminal.daemon_keys_quiet_remaining().is_some()
                    || !terminal.input_screen_available()
                {
                    return;
                }
                let surface = input.slash_command_surface();
                let hints = state.model_switch.confirmation_hints();
                // Claude queries the terminal while it opens the dialog, and an attached one
                // answers by itself. Only a real keystroke hands the dialog to the operator.
                let snapshot = terminal.human_input_snapshot();
                if terminal.key_seq() != submitted_key_seq {
                    return;
                }
                let generation = snapshot.seq;
                let expected_mux_viewer_seq = snapshot.mux_viewer_seq;
                match surface {
                    nexus_pty::CommandSurface::Confirmation => {
                        let confirm_res = input.begin_checked_slash_command_step_with_hints(
                            &command,
                            &hints,
                            SlashCommandStep::Confirm,
                            Some(generation),
                            expected_mux_viewer_seq,
                            &mut || {
                                let allowed = state.model_switch.claim_confirmation();
                                state.revision += 1;
                                if allowed {
                                    // Record the dialog before the key can remove its last visible frame.
                                    state.model_switch.terminal_surface(surface);
                                    Ok(())
                                } else {
                                    Err("model switch authority check failed".into())
                                }
                            },
                        );
                        match confirm_res {
                            Ok(Some(pending)) => {
                                Some(ConfirmAction::Active(pending, SlashCommandStep::Confirm))
                            }
                            Ok(None) => {
                                // A Switch model? / Change effort level? dialog is open, but it
                                // does not match the requested model/effort (or option 1 is not
                                // selected): press Esc so the dialog is never left open.
                                let cancel_res = input.begin_checked_slash_command_step_with_hints(
                                    &command,
                                    &hints,
                                    SlashCommandStep::CancelConfirmation,
                                    Some(generation),
                                    expected_mux_viewer_seq,
                                    &mut || {
                                        let allowed = state.model_switch.claim_confirmation();
                                        state.revision += 1;
                                        if allowed {
                                            state.model_switch.terminal_surface(surface);
                                            Ok(())
                                        } else {
                                            Err("model switch authority check failed".into())
                                        }
                                    },
                                );
                                match cancel_res {
                                    Ok(Some(pending)) => Some(ConfirmAction::Active(
                                        pending,
                                        SlashCommandStep::CancelConfirmation,
                                    )),
                                    _ => None,
                                }
                            }
                            Err(_) => None,
                        }
                    }
                    nexus_pty::CommandSurface::ModelPicker => {
                        let cancel_res = input.begin_checked_slash_command_step_with_hints(
                            &command,
                            &hints,
                            SlashCommandStep::CancelPicker,
                            Some(generation),
                            expected_mux_viewer_seq,
                            &mut || {
                                let allowed = state.model_switch.claim_confirmation();
                                state.revision += 1;
                                if allowed {
                                    state.model_switch.terminal_surface(surface);
                                    Ok(())
                                } else {
                                    Err("model switch authority check failed".into())
                                }
                            },
                        );
                        match cancel_res {
                            Ok(Some(pending)) => Some(ConfirmAction::Active(
                                pending,
                                SlashCommandStep::CancelPicker,
                            )),
                            _ => None,
                        }
                    }
                    _ => None,
                }
            } else if let Some((command, hints, submitted_key_seq, authorized)) =
                state.model_switch.late_dialog_command(&root, now)
            {
                // Post-timeout non-blocking cleanup for a dialog Nexus itself caused (e.g.
                // sent mid-turn so the dialog appeared after HOLD_TIMEOUT).
                if state.open.is_some()
                    || state.ambiguous
                    || terminal.daemon_keys_quiet_remaining().is_some()
                    || !terminal.input_screen_available()
                {
                    return;
                }
                let surface = input.slash_command_surface();
                let snapshot = terminal.human_input_snapshot();
                if submitted_key_seq.is_some_and(|submitted| terminal.key_seq() != submitted) {
                    return;
                }
                let generation = Some(snapshot.seq);
                let expected_mux_viewer_seq = snapshot.mux_viewer_seq;
                match surface {
                    nexus_pty::CommandSurface::Confirmation => {
                        let confirmed = if authorized {
                            input
                                .begin_checked_slash_command_step_with_hints(
                                    &command,
                                    &hints,
                                    SlashCommandStep::Confirm,
                                    generation,
                                    expected_mux_viewer_seq,
                                    &mut || {
                                        if state.model_switch.claim_late_dialog_cleanup() {
                                            state.revision += 1;
                                            Ok(())
                                        } else {
                                            Err("late dialog cleanup already claimed".into())
                                        }
                                    },
                                )
                                .ok()
                                .flatten()
                        } else {
                            None
                        };
                        if let Some(pending) = confirmed {
                            Some(ConfirmAction::Late(pending, SlashCommandStep::Confirm))
                        } else {
                            let cancel_res = input.begin_checked_slash_command_step_with_hints(
                                &command,
                                &hints,
                                SlashCommandStep::CancelConfirmation,
                                generation,
                                expected_mux_viewer_seq,
                                &mut || {
                                    if state.model_switch.claim_late_dialog_cleanup() {
                                        state.revision += 1;
                                        Ok(())
                                    } else {
                                        Err("late dialog cleanup already claimed".into())
                                    }
                                },
                            );
                            match cancel_res {
                                Ok(Some(pending)) => Some(ConfirmAction::Late(
                                    pending,
                                    SlashCommandStep::CancelConfirmation,
                                )),
                                _ => None,
                            }
                        }
                    }
                    nexus_pty::CommandSurface::ModelPicker => {
                        let cancel_res = input.begin_checked_slash_command_step_with_hints(
                            &command,
                            &hints,
                            SlashCommandStep::CancelPicker,
                            generation,
                            expected_mux_viewer_seq,
                            &mut || {
                                if state.model_switch.claim_late_dialog_cleanup() {
                                    state.revision += 1;
                                    Ok(())
                                } else {
                                    Err("late dialog cleanup already claimed".into())
                                }
                            },
                        );
                        match cancel_res {
                            Ok(Some(pending)) => Some(ConfirmAction::Late(
                                pending,
                                SlashCommandStep::CancelPicker,
                            )),
                            _ => None,
                        }
                    }
                    _ => None,
                }
            } else {
                None
            }
        };

        let Some(action) = action else {
            return;
        };
        match action {
            ConfirmAction::Active(pending, step) => {
                if pending.wait().await.is_ok() {
                    let mut state = self.activity.lock().unwrap();
                    if state.valid_owner {
                        match step {
                            SlashCommandStep::CancelPicker => {
                                state.model_switch.mark_picker_cancelled();
                            }
                            SlashCommandStep::CancelConfirmation => {
                                state.model_switch.mark_confirmation_canceled();
                                state.revision += 1;
                            }
                            _ => {}
                        }
                    }
                }
            }
            ConfirmAction::Late(pending, step) => {
                Self::finish_late_dialog_action(&self.owner, pending, step).await;
            }
        }
    }

    async fn finish_late_dialog_action(
        owner: impl std::fmt::Display,
        pending: PendingAutomatedWrite,
        step: SlashCommandStep,
    ) {
        let outcome = pending.wait().await;
        tracing::info!(
            target: "nexus::model_switch",
            observation_owner = %owner,
            step = ?step,
            ok = outcome.is_ok(),
            "resolved late confirmation dialog after hold timeout"
        );
    }

    // Screen capture can block. Both terminal backends invoke this check after
    // matching the composer, immediately before writing the draft or Enter.
    fn begin_model_step(
        state: &mut ClaudeActivity,
        input: &dyn HarnessInput,
        command: &str,
        step: SlashCommandStep,
        expected_human_seq: Option<u64>,
        expected_mux_viewer_seq: u64,
    ) -> Result<Option<PendingAutomatedWrite>, String> {
        input.begin_checked_slash_command_step(
            command,
            step,
            expected_human_seq,
            expected_mux_viewer_seq,
            &mut || {
                if state.model_switch.check_authority() {
                    Ok(())
                } else {
                    state.revision += 1;
                    Err("model switch authority check failed".into())
                }
            },
        )
    }

    fn wait_for_model_stage(&self, state: &mut ClaudeActivity, guard: ModelStageGuard) -> bool {
        let changed = state.model_switch.stage_guard() != Some(guard);
        let now = tokio::time::Instant::now().into_std();
        if !state.model_switch.waiting_authorized(guard, now) {
            state.revision += 1;
            return false;
        }
        let waiting = state.model_switch.wait_for_stage(guard, now);
        if changed || !waiting {
            state.revision += 1;
            tracing::info!(
                target: "nexus::model_switch",
                observation_owner = %self.owner,
                observation_revision = state.revision,
                stage_guard = guard.as_str(),
                waiting,
                "headed model switch pre-send gate"
            );
        }
        waiting
    }

    /// Shared by staging and explicit Stop, with the input lane and activity held.
    /// Returns the current complete hook length only at a model-safe native boundary.
    fn model_native_stage_boundary(&self, state: &ClaudeActivity) -> Result<u64, ModelStageGuard> {
        if state.ambiguous {
            return Err(ModelStageGuard::TurnAmbiguous);
        }
        if state.open.is_some() {
            return Err(if state.unknown {
                ModelStageGuard::TurnUnknown
            } else {
                ModelStageGuard::TurnOpen
            });
        }
        if state.model_switch.awaiting_submit.is_some() {
            return Err(ModelStageGuard::AwaitingSubmit);
        }
        let (Some(observed), Some(current)) = (state.model_switch.hook_len, self.hook_length(state))
        else {
            return Err(ModelStageGuard::HookUnobserved);
        };
        if current != observed {
            return Err(ModelStageGuard::HookAdvanced);
        }
        let startup = state.model_switch.startup_offset == Some(state.offset) && !self.adopting;
        if state
            .adopted_idle
            .as_ref()
            .is_some_and(|proof| !proof.is_current())
        {
            return Err(ModelStageGuard::TurnUnknown);
        }
        let adopted_idle = state
            .adopted_idle
            .as_ref()
            .is_some_and(AdoptedIdleProof::is_current);
        if state.unknown && !startup && !adopted_idle {
            return Err(ModelStageGuard::TurnUnknown);
        }
        Ok(current)
    }

    /// Called with the input lane held. Take a command this binding typed but never submitted
    /// back out of the composer, so neither the operator nor the next action finds it there.
    async fn retract_staged_command(&self, input: &dyn HarnessInput) {
        let pending = {
            let mut state = self.activity.lock().unwrap();
            if !state.valid_owner {
                return;
            }
            let terminal = input.operator_prompt_screen();
            let Some(command) = state.model_switch.staged_draft(
                terminal.map(ScreenModelBackend::key_seq),
                tokio::time::Instant::now().into_std(),
            ) else {
                return;
            };
            if terminal.is_some_and(|screen| screen.daemon_keys_quiet_remaining().is_some()) {
                return;
            }
            let snapshot = terminal.map(ScreenModelBackend::human_input_snapshot);
            // Removing our own text needs no model authority, which may just have been revoked.
            input.begin_checked_slash_command_step(
                &command,
                SlashCommandStep::Retract,
                snapshot.map(|s| s.seq),
                snapshot.map_or(0, |s| s.mux_viewer_seq),
                &mut || Ok(()),
            )
        };
        let Ok(Some(pending)) = pending else {
            return;
        };
        if let Err(error) = pending.wait().await {
            tracing::info!(
                target: "nexus::model_switch",
                observation_owner = %self.owner,
                %error,
                "typed model command could not be taken back yet"
            );
            return;
        }
        let mut state = self.activity.lock().unwrap();
        if state.valid_owner {
            state.model_switch.draft_retracted();
            state.revision += 1;
            tracing::info!(
                target: "nexus::model_switch",
                observation_owner = %self.owner,
                reason = state.model_switch.reason().unwrap_or("settled"),
                "unsubmitted model command taken back out of the composer"
            );
        }
    }

    /// Called with the input lane held. True means to keep waiting for a native boundary.
    pub(crate) async fn dispatch_model(&self, input: &dyn HarnessInput) -> bool {
        // Left over from an earlier attempt: a canceled lane owner, or a composer that did not
        // show the command yet.
        self.retract_staged_command(input).await;
        let waiting = self.stage_and_submit_model(input).await;
        self.retract_staged_command(input).await;
        waiting
    }

    async fn stage_and_submit_model(&self, input: &dyn HarnessInput) -> bool {
        let transcript_source = self.transcript_source_snapshot();
        let (command, generation, key_seq, pending_stage) = {
            let mut state = self.activity.lock().unwrap();
            let Some(command) = state.model_switch.queued_command() else {
                return false;
            };
            if !state.valid_owner {
                return false;
            }
            if state.model_switch.stage_write_unsettled() {
                // A previous lane owner was canceled while Stage was in flight.
                // Do not stage again or turn this into an unwritten wait.
                state.model_switch.manual();
                state.model_switch.staged();
                state.revision += 1;
                return false;
            }
            if state.model_switch.blocked_by_old_command() {
                Self::observe_model_dialog(&mut state, input);
                if state.model_switch.blocked_by_old_command() {
                    return true;
                }
            }
            // Don't spend the composer budget while the binding has not proved
            // a native boundary, even if its open-turn record is missing.
            let hook_len = match self.model_native_stage_boundary(&state) {
                Ok(hook_len) => hook_len,
                Err(ModelStageGuard::TurnAmbiguous)
                    if state.open.is_some()
                        && input
                            .operator_prompt_screen()
                            .and_then(ScreenModelBackend::contents_for_input)
                            .is_some_and(|screen| {
                                TuiSubmitStrategy::Claude
                                    .claude_footer_shows_interrupt_hint(&screen)
                                    == Some(true)
                            }) =>
                {
                    return self.wait_for_model_stage(&mut state, ModelStageGuard::TurnJoined);
                }
                Err(guard) => return self.wait_for_model_stage(&mut state, guard),
            };
            let floor = hook_len.max(state.offset);
            let transcript_floor =
                Self::transcript_floor_with_source(&state, transcript_source.as_ref());
            state
                .model_switch
                .observation_floor(floor, transcript_floor);
            let terminal = input.operator_prompt_screen();
            if terminal
                .as_ref()
                .is_some_and(|screen| screen.daemon_keys_quiet_remaining().is_some())
            {
                return self.wait_for_model_stage(&mut state, ModelStageGuard::WriteFenceChanged);
            }
            let key_seq = terminal.map(ScreenModelBackend::key_seq);
            let snapshot = terminal.map(|screen| screen.human_input_snapshot());
            let generation = snapshot.map(|s| s.seq);
            let expected_mux_viewer_seq = snapshot.map_or(0, |s| s.mux_viewer_seq);
            let result = Self::begin_model_step(
                &mut state,
                input,
                &command,
                SlashCommandStep::Stage,
                generation,
                expected_mux_viewer_seq,
            );
            match result {
                Ok(None) => {
                    let surface = input.slash_command_surface();
                    if matches!(
                        surface,
                        nexus_pty::CommandSurface::Confirmation
                            | nexus_pty::CommandSurface::ModelPicker
                    ) {
                        // A pre-existing modal is a hold, never authority to press a key.
                        state.model_switch.manual();
                        state.model_switch.staged();
                        state.model_switch.terminal_surface(surface);
                        state.revision += 1;
                        return false;
                    }
                    return self.wait_for_model_stage(
                        &mut state,
                        ModelStageGuard::ComposerUnavailable,
                    );
                }
                Err(_) => {
                    // A transport failure may have written part of the command.
                    // If authorization failed, the check has already retired the request.
                    state.model_switch.manual();
                    state.model_switch.staged();
                    state.revision += 1;
                    return false;
                }
                Ok(Some(pending)) => {
                    state.model_switch.stage_write_enqueued();
                    state.model_switch.draft_staged(&command, key_seq);
                    (command, generation, key_seq, pending)
                }
            }
        };
        match pending_stage.wait().await {
            Ok(()) => {
                let mut state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return false;
                }
                state.model_switch.manual();
                state.model_switch.staged();
                state.revision += 1;
            }
            Err(PtyError::HumanInputInterrupted { .. } | PtyError::FencedWriteRejected(_)) => {
                // Host rejected the write strictly before writing any bytes to the PTY.
                let mut state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return false;
                }
                state.model_switch.stage_write_rejected_before_bytes();
                return self.wait_for_model_stage(&mut state, ModelStageGuard::WriteFenceChanged);
            }
            Err(_) => {
                let mut state = self.activity.lock().unwrap();
                if state.valid_owner {
                    state.model_switch.manual();
                    state.model_switch.staged();
                    state.revision += 1;
                }
                return false;
            }
        }
        // Submit exactly once, only after seeing the entire command in the same composer's
        // editable line. The following prompt stays blocked until a matching native hook.
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let transcript_source = self.transcript_source_snapshot();
            let pending_submit = {
                let mut state = self.activity.lock().unwrap();
                let fresh = state.model_switch.hook_len.is_some()
                    && self.hook_length(&state) == state.model_switch.hook_len;
                if !state.valid_owner || state.open.is_some() || state.ambiguous || !fresh {
                    return false;
                }
                let floor = state.model_switch.hook_len.unwrap();
                if state.model_switch.reason() != Some(MANUAL) || state.model_switch.sent() {
                    return false;
                }
                if !state.model_switch.check_authority() {
                    state.revision += 1;
                    return false;
                }
                let terminal = input.operator_prompt_screen();
                let snapshot = terminal.map(|screen| screen.human_input_snapshot());
                if let Some((snap, expected_seq)) = snapshot.zip(generation) {
                    if snap.seq != expected_seq {
                        return false;
                    }
                }
                let expected_mux_viewer_seq = snapshot.map_or(0, |s| s.mux_viewer_seq);
                let before_enter = nexus_common::now();
                let transcript_floor =
                    Self::transcript_floor_with_source(&state, transcript_source.as_ref());
                let result = Self::begin_model_step(
                    &mut state,
                    input,
                    &command,
                    SlashCommandStep::Submit,
                    generation,
                    expected_mux_viewer_seq,
                );
                match result {
                    Ok(None) => {
                        if let Some((screen, expected_seq)) = terminal.zip(generation) {
                            if screen.human_input_snapshot().seq != expected_seq {
                                return false;
                            }
                        }
                        continue;
                    }
                    Ok(Some(pending)) => {
                        state.model_switch.submit_enqueued();
                        (pending, floor, before_enter, transcript_floor)
                    }
                    Err(_) => return false,
                }
            };
            let (pending, floor, before_enter, transcript_floor) = pending_submit;
            let submitted = pending.wait().await;
            if submitted.is_ok() {
                let mut state = self.activity.lock().unwrap();
                if state.valid_owner {
                    state
                        .model_switch
                        .observation_floor(floor, transcript_floor);
                    state.model_switch.sent_once(floor);
                    state.model_switch.submitted_at(before_enter);
                    state.model_switch.record_submission_key_seq(key_seq);
                    state.next_model_screen_check = None;
                    state.revision += 1;
                }
            } else if matches!(submitted, Err(PtyError::HumanInputInterrupted { .. })) {
                self.activity
                    .lock()
                    .unwrap()
                    .model_switch
                    .submit_rejected_before_bytes();
            }
            return false;
        }
        self.activity.lock().unwrap().model_switch.submit_exhausted();
        false
    }

    /// Caller holds the prompt lane. Decline this prompt before acceptance ONLY while
    /// `/model` is actively being staged/submitted or awaiting terminal confirmation.
    /// A switch that is merely queued (`waiting_for_idle`, zero bytes written to the PTY)
    /// Caller holds the prompt lane.
    /// - Bus messages from other agents may pass a waiting (`QUEUED`) switch mid-turn so
    ///   inter-agent traffic is never wedged; only active staging/confirmation holds them.
    /// - The person's own next message must not silently run on the old model: if a switch is
    ///   queued or actively running, hold until it settles; if the switch failed/timed out,
    ///   surface a clear error once so Lens knows it did not apply.
    pub(crate) async fn before_model_sensitive_input(
        &self,
        input: &dyn HarnessInput,
    ) -> Result<(), String> {
        self.before_model_sensitive_input_for(input, ModelSensitiveCaller::Bus)
            .await
    }

    pub(crate) async fn before_model_sensitive_input_for(
        &self,
        input: &dyn HarnessInput,
        caller: ModelSensitiveCaller,
    ) -> Result<(), String> {
        let is_operator = matches!(caller, ModelSensitiveCaller::Operator);
        if self.dispatch_model(input).await {
            let state = self.activity.lock().unwrap();
            let reason = state.model_switch.reason().unwrap_or("waiting_for_idle");
            if reason == MANUAL {
                return Err(model_confirmation_hold());
            }
            if !is_operator {
                // Bus messages from other agents may pass a waiting switch mid-turn.
                return Ok(());
            }
            let reason_owned = reason.to_owned();
            drop(state);
            self.notify_model_state();
            return Err(nexus_pty::headed_pre_entry_deferred_error(format!(
                "model switch pending ({reason_owned}); holding your message so it does not run on the old model"
            )));
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let mut resolve_late_dialog = false;
        loop {
            let changed = self.notify.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            enum LoopDecision {
                ReturnOk,
                ReturnErr(String),
                Break,
                Wait,
            }
            let decision = {
                let mut state = self.activity.lock().unwrap();
                if !state.valid_owner {
                    return Err("native binding was replaced".into());
                }
                if state
                    .model_switch
                    .expire_holding_state_if_due(std::time::Instant::now())
                {
                    state.revision += 1;
                }
                let active_switch_hold = state.model_switch.blocks_prompt()
                    && (is_operator || state.model_switch.reason() != Some(QUEUED));
                if !active_switch_hold && !state.model_switch.check_composer {
                    if is_operator {
                        if let Some(failure) = state.model_switch.take_unreported_operator_failure()
                        {
                            LoopDecision::ReturnErr(nexus_pty::headed_not_sent_error(failure))
                        } else {
                            resolve_late_dialog = state
                                .model_switch
                                .has_active_late_dialog_watch(std::time::Instant::now());
                            LoopDecision::ReturnOk
                        }
                    } else {
                        resolve_late_dialog = state
                            .model_switch
                            .has_active_late_dialog_watch(std::time::Instant::now());
                        LoopDecision::ReturnOk
                    }
                } else {
                    let surface = input.slash_command_surface();
                    if state.model_switch.terminal_surface(surface) {
                        state.revision += 1;
                    }
                    let active_switch_hold = state.model_switch.blocks_prompt()
                        && (is_operator || state.model_switch.reason() != Some(QUEUED));
                    if !active_switch_hold && !state.model_switch.check_composer {
                        if is_operator {
                            if let Some(failure) =
                                state.model_switch.take_unreported_operator_failure()
                            {
                                LoopDecision::ReturnErr(nexus_pty::headed_not_sent_error(failure))
                            } else {
                                resolve_late_dialog = state
                                    .model_switch
                                    .has_active_late_dialog_watch(std::time::Instant::now());
                                LoopDecision::ReturnOk
                            }
                        } else {
                            resolve_late_dialog = state
                                .model_switch
                                .has_active_late_dialog_watch(std::time::Instant::now());
                            LoopDecision::ReturnOk
                        }
                    } else if matches!(
                        surface,
                        nexus_pty::CommandSurface::Confirmation
                            | nexus_pty::CommandSurface::ModelPicker
                    ) || !state.model_switch.sent()
                    {
                        LoopDecision::Break
                    } else {
                        LoopDecision::Wait
                    }
                }
            };
            match decision {
                LoopDecision::ReturnOk => {
                    if resolve_late_dialog {
                        self.confirm_model_dialog(input).await;
                    }
                    return Ok(());
                }
                LoopDecision::ReturnErr(failure) => {
                    self.notify_model_state();
                    return Err(failure);
                }
                LoopDecision::Break => break,
                LoopDecision::Wait => {}
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                break;
            }
        }
        let mut state = self.activity.lock().unwrap();
        if state.model_switch.reason() == Some(MANUAL) {
            drop(state);
            self.notify_model_state();
            return Err(model_confirmation_hold());
        }
        if !is_operator
            && state.model_switch.reason() == Some(QUEUED)
            && !state.model_switch.check_composer
        {
            return Ok(());
        }
        if is_operator && !state.model_switch.blocks_prompt() && !state.model_switch.check_composer
        {
            if let Some(failure) = state.model_switch.take_unreported_operator_failure() {
                drop(state);
                self.notify_model_state();
                return Err(nexus_pty::headed_not_sent_error(failure));
            }
            return Ok(());
        }
        let reason = state
            .model_switch
            .reason()
            .unwrap_or("waiting_for_composer")
            .to_owned();
        drop(state);
        self.notify_model_state();
        Err(nexus_pty::headed_pre_entry_deferred_error(format!(
            "model switch pending: {reason}; input was not submitted"
        )))
    }

    /// A PTY write can return before the forwarder sees UserPromptSubmit. Never enter
    /// /model in that gap. The admission flag only affects a subsequent model request.
    pub(crate) fn mark_prompt_write(&self) -> PromptWriteGuard<'_> {
        let marked = std::time::Instant::now();
        self.activity.lock().unwrap().model_switch.awaiting_submit = Some(marked);
        PromptWriteGuard {
            owner: self,
            written: false,
            marked,
        }
    }

    /// A write marked by [`PromptWriteGuard::written_pending`] ended with nothing written: undo
    /// its mark as the guard's drop would have, unless a later write has marked since.
    pub(crate) fn abandon_prompt_write(&self, marked: std::time::Instant) {
        let mut state = self.activity.lock().unwrap();
        if state.model_switch.awaiting_submit != Some(marked) {
            return;
        }
        state.model_switch.awaiting_submit = None;
        state.model_switch.startup_offset = None;
        state.model_switch.hook_len = None;
        drop(state);
        self.notify.notify_waiters();
    }
}

/// Claude's `/model` confirmation is a question in the terminal: hold the input, unwritten,
/// until it settles.
pub(crate) fn model_confirmation_hold() -> String {
    nexus_pty::headed_pre_entry_deferred_error(format!(
        "{}: model switch {MANUAL}; input was not submitted",
        nexus_pty::WAITING_ON_A_QUESTION
    ))
}

pub(crate) struct PromptWriteGuard<'a> {
    owner: &'a ClaudeTurnCompletion,
    written: bool,
    marked: std::time::Instant,
}

impl PromptWriteGuard<'_> {
    pub(crate) fn written(mut self) {
        self.written = true;
    }

    /// The write goes on in the background and may still end with nothing written: keep the
    /// mark for now and return it for [`ClaudeTurnCompletion::abandon_prompt_write`].
    pub(crate) fn written_pending(mut self) -> std::time::Instant {
        self.written = true;
        self.marked
    }
}

impl Drop for PromptWriteGuard<'_> {
    fn drop(&mut self) {
        if !self.written {
            let mut state = self.owner.activity.lock().unwrap();
            state.model_switch.awaiting_submit = None;
            // An errored or canceled writer may have staged part of a draft. Its old
            // idle observation cannot authorize a subsequent model command.
            state.model_switch.startup_offset = None;
            state.model_switch.hook_len = None;
            self.owner.notify.notify_waiters();
        }
    }
}

#[cfg(test)]
mod full_prefix_verify_schedule_tests {
    use super::*;

    #[test]
    fn cooldown_bounds_duty_cycle_for_large_transcripts_and_backs_off_when_unchanged() {
        assert_eq!(
            next_full_prefix_verify_cooldown(Duration::from_millis(50), false),
            DEFAULT_FULL_PREFIX_VERIFY_INTERVAL
        );
        // A 23-second scrub on a ~600 MB transcript must wait >= 230s (<=10% duty cycle).
        assert_eq!(
            next_full_prefix_verify_cooldown(Duration::from_secs(23), false),
            Duration::from_secs(230)
        );
        // An unchanged transcript backs off to at least 10 minutes.
        assert_eq!(
            next_full_prefix_verify_cooldown(Duration::from_secs(23), true),
            FULL_PREFIX_VERIFY_UNCHANGED_INTERVAL
        );
    }
}
