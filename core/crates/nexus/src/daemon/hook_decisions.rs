//! Daemon-owned durable hook decision broker, authenticated local Unix socket, and headed
//! terminal screen approval tracker (`T-118` / `T-341` Slice 2A+2B).
//!
//! Enforces:
//! - **Record-first (`T-209`):** `HarnessHookRecord` is durably appended and fsynced to bounded
//!   `hook_records.jsonl` before any pending request is persisted or broadcast.
//! - **Unified state/journal/in-flight transaction protocol (R3):** every durable journal mutation
//!   and corresponding `BrokerState` update serializes under strict lock hierarchy
//!   (`io_lock` -> `state`). Active replies transition `open -> in_flight` (retaining durable
//!   `WriteIntended` recovery markers across any concurrent compaction) before external write /
//!   waiter handoff, and finalize `in_flight -> settled` atomically with compaction.
//! - **Enforced deadlines through final write admission (R2):** advertised
//!   `deadlineAtMs`/`deadlineMs` budgets are enforced on admission, inside `io_lock` before
//!   `WriteIntended`, AND again at the final external-write / waiter-handoff admission boundary
//!   after checkpoint fsync (with live target revalidation). Periodic expiry sweeps also safely
//!   cancel pre-write `in_flight` entries before write admission.
//! - **Strict atomic admission & disk bounds (R4):** `max_open_entries` counts
//!   `open.len() + in_flight.len()` atomically under `io_lock` -> `state`; startup JSONL reload
//!   uses a byte-bounded line reader and fails closed on over-cap unexpired obligations or
//!   oversized lines without mutating disk; record/audit logs enforce strict single-record and
//!   total byte caps fail-closed.
//! - **Bounded socket I/O (R5):** inbound NDJSON lines are bounded to 64 KiB before allocation,
//!   every client read/write enforces deadlines and shutdown cancellation, broadcast lag triggers
//!   authoritative snapshot resync (or disconnect), and server shutdown is strictly time-bounded.

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader as StdBufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use nexus_contracts::acp::AcpMessage;
use nexus_contracts::hook_decisions::DecisionResolvedBy;
pub use nexus_contracts::hook_decisions::{AcpRequestSettledEvent, DecisionAlreadySettled};
use nexus_contracts::{HarnessId, SessionId};
use nexus_dispatch::Bell;
use nexus_harness_core::{
    DecisionAuditRecord, DecisionCancelReason, DecisionLifecycleState, DetectedScreenApproval,
    DetectedScreenElicitation, ElicitationBrokerPort, ElicitationDecisionOutcome,
    ElicitationRequestRecord, HarnessHookRecord, HookDecisionPort, HookPortError, HookRecordPort,
    NativeElicitationResolution, NativeElicitationSignal, OneShotPermissionResponder,
    PermissionDecisionOutcome, PermissionOptionKindSpec, PermissionRequestRecord, RecordReceipt,
    ScreenApprovalDetector, ScreenElicitationFence, ScreenWriteStep, SynchronousHookTranslator,
    TranslatedHookRequest, MAX_SYNCHRONOUS_HOOK_DEADLINE_MS,
};
use nexus_pty::{ScreenModelBackend, TerminalBackend};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeServer;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{broadcast, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const HOOK_DECISIONS_DIR: &str = "hook-decisions";
const HOOK_RECORDS_FILE: &str = "hook_records.jsonl";
const PENDING_JOURNAL_FILE: &str = "pending_decisions.jsonl";
const AUDIT_LOG_FILE: &str = "decision_audit.jsonl";
const SOCKET_FILE: &str = "hook-decisions.sock";
const ENDPOINT_MANIFEST_FILE: &str = "endpoint.json";
#[cfg(windows)]
const PIPE_ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);

/// Maximum inbound NDJSON request frame size and per-line pending journal bound (64 KiB).
pub const MAX_LINE_BYTES: usize = 64 * 1024;
/// Maximum simultaneous local client connections.
pub const MAX_SOCKET_CONNECTIONS: usize = 64;
/// Default in-memory and compacted-journal cap on retained settled tombstones.
pub const MAX_SETTLED_CACHE_ENTRIES: usize = 512;
/// Default cap on simultaneously open + in-flight pending requests.
pub const MAX_OPEN_PENDING_ENTRIES: usize = 256;
/// Default entry cap for `hook_records.jsonl`.
pub const MAX_HOOK_RECORDS_ENTRIES: usize = 512;
/// Default byte cap for `hook_records.jsonl` (512 KiB).
pub const MAX_HOOK_RECORDS_BYTES: u64 = 512 * 1024;
/// Default entry cap for `decision_audit.jsonl`.
pub const MAX_AUDIT_RECORDS_ENTRIES: usize = 512;
/// Default byte cap for `decision_audit.jsonl` (512 KiB).
pub const MAX_AUDIT_RECORDS_BYTES: u64 = 512 * 1024;

const DEFAULT_BROADCAST_CAPACITY: usize = 256;
const DEFAULT_SOCKET_READ_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_SOCKET_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_SERVER_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
const DEFAULT_EXPIRY_SWEEP_INTERVAL: Duration = Duration::from_millis(100);
const MAX_SCREEN_WRITE_STEPS: usize = 160;
const MAX_STEP_PAUSE_MS: u64 = 500;
const MAX_STATE_WAIT_MS: u64 = 1_000;
const STATE_WAIT_POLL_INTERVAL_MS: u64 = 15;

/// Deterministic lifecycle checkpoints exposed solely for integration concurrency tests.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrokerCheckpoint {
    BeforeOpenLock,
    AfterOpenLockBeforeWrite,
    BeforeWriteIntendedLock,
    AfterWriteIntendedBeforeExternalWrite,
    BeforeFinalSettlementLock,
}

#[doc(hidden)]
pub type BrokerCheckpointHook = Arc<dyn Fn(BrokerCheckpoint, &str) + Send + Sync>;

/// Retention and channel bounds for [`HookDecisionBroker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HookDecisionBrokerConfig {
    pub max_settled_entries: usize,
    pub max_open_entries: usize,
    pub max_hook_records_entries: usize,
    pub max_hook_records_bytes: u64,
    pub max_audit_records_entries: usize,
    pub max_audit_records_bytes: u64,
    pub broadcast_capacity: usize,
}

impl Default for HookDecisionBrokerConfig {
    fn default() -> Self {
        Self {
            max_settled_entries: MAX_SETTLED_CACHE_ENTRIES,
            max_open_entries: MAX_OPEN_PENDING_ENTRIES,
            max_hook_records_entries: MAX_HOOK_RECORDS_ENTRIES,
            max_hook_records_bytes: MAX_HOOK_RECORDS_BYTES,
            max_audit_records_entries: MAX_AUDIT_RECORDS_ENTRIES,
            max_audit_records_bytes: MAX_AUDIT_RECORDS_BYTES,
            broadcast_capacity: DEFAULT_BROADCAST_CAPACITY,
        }
    }
}

/// Socket timeout and shutdown bounds for [`spawn_hook_decision_server_with_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HookDecisionServerConfig {
    pub max_line_bytes: usize,
    pub max_connections: usize,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub shutdown_grace: Duration,
    pub expiry_sweep_interval: Duration,
}

impl Default for HookDecisionServerConfig {
    fn default() -> Self {
        Self {
            max_line_bytes: MAX_LINE_BYTES,
            max_connections: MAX_SOCKET_CONNECTIONS,
            read_timeout: DEFAULT_SOCKET_READ_TIMEOUT,
            write_timeout: DEFAULT_SOCKET_WRITE_TIMEOUT,
            shutdown_grace: DEFAULT_SERVER_SHUTDOWN_GRACE,
            expiry_sweep_interval: DEFAULT_EXPIRY_SWEEP_INTERVAL,
        }
    }
}

/// Boot-scoped authenticated local endpoint manifest (`0600`) for the hook decision socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookDecisionEndpoint {
    pub version: u32,
    pub socket_path: PathBuf,
    pub token: String,
    pub stream_incarnation: String,
}

/// One open pending ACP request item matching the pinned Ezra / `T-118/TH-163` wire shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAcpRequestItem {
    pub request_id: String,
    pub method: String,
    pub agent_id: String,
    pub session_id: String,
    pub runtime_id: String,
    pub harness: String,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    /// Pure standard ACP v1 request `params` (zero `_nexus/*` extensions).
    pub params: Value,
}

fn is_deadline_expired(deadline_at_ms: Option<u64>, now: u64) -> bool {
    deadline_at_ms.is_some_and(|d| now >= d)
}

/// Guarantee wire deadline fields are ALWAYS both present (`Some`) or both omitted (`None`),
/// never a one-sided pair.
fn normalize_deadline_pair(
    deadline_at_ms: Option<u64>,
    deadline_ms: Option<u64>,
) -> (Option<u64>, Option<u64>) {
    match (deadline_at_ms, deadline_ms) {
        (Some(at), Some(ms)) => (Some(at), Some(ms)),
        _ => (None, None),
    }
}

/// Sanitize and bound an optional operator/PM/policy reply rationale (max 256 chars, no control
/// chars). Returns `None` when absent or blank after trimming.
fn sanitize_reply_reason(raw: Option<&str>) -> Option<String> {
    const MAX_REPLY_REASON_CHARS: usize = 256;
    let raw = raw?;
    let mut out = String::new();
    let mut last_was_space = false;
    for ch in raw.trim().chars() {
        if ch.is_control() {
            continue;
        }
        if ch.is_whitespace() {
            if !last_was_space {
                out.push(' ');
                last_was_space = true;
            }
        } else {
            out.push(ch);
            last_was_space = false;
        }
        if out.chars().count() >= MAX_REPLY_REASON_CHARS {
            break;
        }
    }
    let trimmed = out.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Reply payload sent by Lens (`POST /api/v1/sessions/:sessionId/acp-requests/:requestId/respond`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "method")]
pub enum DecisionReplyPayload {
    #[serde(rename = "session/request_permission", rename_all = "camelCase")]
    Permission { runtime_id: String, outcome: Value },
    #[serde(rename = "elicitation/create", rename_all = "camelCase")]
    Elicitation {
        runtime_id: String,
        action: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content: Option<Value>,
    },
}

/// `200 OK` response body for a settled Lens decision reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionReplyOk {
    pub request_id: String,
    pub state: String,
    pub resolved_by: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_option_id: Option<String>,
    pub settled_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Outcome of [`HookDecisionBroker::respond_from_lens`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionReplyResult {
    Settled(DecisionReplyOk),
    AlreadySettled(DecisionAlreadySettled),
    /// Request was restored across daemon restart with no verified live terminal/waiter target;
    /// retired with zero terminal writes (never reported as `200`/`settled`).
    Detached(DecisionAlreadySettled),
    /// Durable journal persistence failed before or after write; never reported as `200`/`settled`.
    PersistenceFailed {
        request_id: String,
        state: String,
        detail: String,
    },
    NotFound,
    Invalid(String),
}

/// Terminal surface abstraction for headed screen approval detection & pre-write re-verification.
pub trait HeadedScreenSurface: Send + Sync {
    fn screen_contents(&self) -> String;
    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String>;
    /// Optional monotonic sequence counter incremented strictly on attached human terminal input
    /// (never on Nexus's own automated writes). Returns `None` when the surface does not track
    /// human input generations.
    fn human_input_seq(&self) -> Option<u64> {
        None
    }
}

impl HeadedScreenSurface for ScreenModelBackend {
    fn screen_contents(&self) -> String {
        self.approval_screen_contents()
    }

    fn write_terminal_bytes(&self, bytes: &[u8]) -> Result<(), String> {
        let attached = self.attach();
        attached.writer.write_bytes(bytes)
    }

    fn human_input_seq(&self) -> Option<u64> {
        Some(self.human_input_snapshot().seq)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PendingJournalEntry {
    Opened {
        item: Box<PendingAcpRequestItem>,
        permission: Box<PermissionRequestRecord>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fingerprint: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        region_hash: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt_kind: Option<String>,
    },
    /// Durable pre-write intention marker persisted BEFORE writing to a PTY or waiter.
    /// If the daemon crashes before final settlement is persisted, replay treats this request as
    /// `delivery_unknown` instead of replaying it as open/pending.
    WriteIntended {
        event: AcpRequestSettledEvent,
    },
    Settled {
        event: AcpRequestSettledEvent,
    },
}

#[derive(Debug, Clone)]
enum BroadcastWireEvent {
    Open {
        seq: u64,
        item: PendingAcpRequestItem,
    },
    Settled {
        seq: u64,
        event: AcpRequestSettledEvent,
    },
}

enum AnswerBackTarget {
    /// Headed PTY screen: re-verify `prompt_kind`, `fingerprint`, `region_hash`, and direct-approve
    /// eligibility via `detector` right before writing keystrokes (best-effort non-atomic check).
    HeadedScreen {
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
        prompt_kind: String,
        fingerprint: String,
        region_hash: String,
    },
    /// Headed PTY screen elicitation: re-verify `prompt_kind`, `fingerprint`, `region_hash`,
    /// `question_index`, `question_total`, and `can_answer_directly` via `detector` before
    /// writing, and execute a bounded multi-step PTY answer plan with intermediate-state fencing,
    /// deadline checks, and cancellation enforcement on every step.
    HeadedScreenElicitation {
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
        prompt_kind: String,
        fingerprint: String,
        region_hash: String,
        question_index: usize,
        question_total: usize,
    },
    /// Blocking permission waiter (headless `AcpEngine` via `HookDecisionPort` or blocking hook).
    /// Oneshot handoff leaves lifecycle in `WriteAuthorized` (distinct from native local flush).
    Waiter(oneshot::Sender<PermissionDecisionOutcome>),
    /// Blocking elicitation waiter (synchronous form/URL/question request hook).
    /// Oneshot handoff leaves lifecycle in `WriteAuthorized` (distinct from native local flush).
    ElicitationWaiter(oneshot::Sender<ElicitationDecisionOutcome>),
    /// Reloaded across daemon restart (no verified live terminal/waiter target attached yet).
    Detached {
        fingerprint: Option<String>,
        region_hash: Option<String>,
        prompt_kind: Option<String>,
    },
}

/// Result returned when admitting a synchronous request hook into the broker.
pub enum OpenedHookWaiter {
    Permission {
        item: PendingAcpRequestItem,
        rx: oneshot::Receiver<PermissionDecisionOutcome>,
    },
    Elicitation {
        item: PendingAcpRequestItem,
        rx: oneshot::Receiver<ElicitationDecisionOutcome>,
    },
}

enum OpenSyncHookError {
    Bypass(String),
    Port(HookPortError),
}

struct ActivePending {
    item: PendingAcpRequestItem,
    responder: OneShotPermissionResponder,
    target: AnswerBackTarget,
    /// The harness's native-resolution flag for this request (T-473), when it supplied one. Once
    /// set, no remote answer may be admitted for this offer at any phase.
    native_resolved: Option<Arc<std::sync::atomic::AtomicBool>>,
    native_question: Option<NativeElicitationSignal>,
}

impl ActivePending {
    /// The harness resolved this request natively (e.g. in its TUI).
    fn natively_resolved(&self) -> bool {
        self.native_resolved
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::SeqCst))
            || self.native_question_resolution().is_some()
    }

    fn native_question_resolution(&self) -> Option<NativeElicitationResolution> {
        self.native_question
            .as_ref()
            .and_then(|signal| *signal.lock().unwrap())
    }

    fn fingerprint_region_and_kind(&self) -> (Option<String>, Option<String>, Option<String>) {
        match &self.target {
            AnswerBackTarget::HeadedScreen {
                prompt_kind,
                fingerprint,
                region_hash,
                ..
            }
            | AnswerBackTarget::HeadedScreenElicitation {
                prompt_kind,
                fingerprint,
                region_hash,
                ..
            } => (
                Some(fingerprint.clone()),
                Some(region_hash.clone()),
                Some(prompt_kind.clone()),
            ),
            AnswerBackTarget::Detached {
                fingerprint,
                region_hash,
                prompt_kind,
            } => (
                fingerprint.clone(),
                region_hash.clone(),
                prompt_kind.clone(),
            ),
            AnswerBackTarget::Waiter(_) | AnswerBackTarget::ElicitationWaiter(_) => {
                (None, None, None)
            }
        }
    }

    fn to_journal_opened(&self) -> PendingJournalEntry {
        let (fingerprint, region_hash, prompt_kind) = self.fingerprint_region_and_kind();
        PendingJournalEntry::Opened {
            item: Box::new(self.item.clone()),
            permission: Box::new(self.responder.request().clone()),
            fingerprint,
            region_hash,
            prompt_kind,
        }
    }
}

fn native_question_disposition(
    resolution: NativeElicitationResolution,
) -> (DecisionCancelReason, &'static str, DecisionResolvedBy) {
    if resolution.gave_up {
        (
            DecisionCancelReason::Timeout,
            "expired",
            DecisionResolvedBy::Timeout,
        )
    } else {
        (
            DecisionCancelReason::Dismissed,
            "dismissed",
            DecisionResolvedBy::Native,
        )
    }
}

/// Exact owned state window of an actively executing headed screen elicitation write plan.
///
/// Consulted by [`ScreenApprovalTracker::poll_once`] to distinguish Nexus's own expected
/// intermediate progression (e.g. checkbox toggle, cursor advance, write-in edit buffer opening
/// and exact text echo) from unrelated human edits, prompt drift, or replacement.
#[derive(Debug, Clone)]
struct ActivePlanProgress {
    prompt_kind: String,
    fingerprint: String,
    initial_region_hash: String,
    question_index: usize,
    question_total: usize,
    baseline_human_seq: Option<u64>,
    from_fence: Option<ScreenElicitationFence>,
    to_fence: ScreenElicitationFence,
}

impl ActivePlanProgress {
    fn matches(
        &self,
        detected: &DetectedScreenElicitation,
        current_human_seq: Option<u64>,
    ) -> bool {
        if !human_seq_unchanged(self.baseline_human_seq, current_human_seq) {
            return false;
        }
        if detected.prompt_kind != self.prompt_kind
            || detected.fingerprint != self.fingerprint
            || detected.question_index != self.question_index
            || detected.question_total != self.question_total
            || detected.has_saved_answer
        {
            return false;
        }
        if self.to_fence.matches(
            detected,
            &self.prompt_kind,
            &self.fingerprint,
            self.question_index,
            self.question_total,
            &self.initial_region_hash,
        ) {
            return true;
        }
        let Some(from) = &self.from_fence else {
            return false;
        };
        if from.matches(
            detected,
            &self.prompt_kind,
            &self.fingerprint,
            self.question_index,
            self.question_total,
            &self.initial_region_hash,
        ) {
            return true;
        }
        // Strictly bounded in-transition progress ONLY while `from_fence` is active
        // (never during `PauseMs` steady waits):
        // 1. Monotonic downward cursor navigation with identical checkboxes & non-editing state.
        if !from.editing_write_in
            && !self.to_fence.editing_write_in
            && from.checked_options == self.to_fence.checked_options
            && from.focused_option < self.to_fence.focused_option
            && !detected.editing_write_in
            && detected.checked_options == from.checked_options
            && detected.focused_option >= from.focused_option
            && detected.focused_option <= self.to_fence.focused_option
        {
            return true;
        }
        // 2. Monotonic UTF-8 write-in echo from empty buffer (`""`) toward the exact expected
        //    Nexus-authored text (only strict prefixes of `expected_text` are permitted).
        if from.editing_write_in
            && self.to_fence.editing_write_in
            && from.focused_option == self.to_fence.focused_option
            && from.checked_options == self.to_fence.checked_options
            && from.expected_write_in_text.as_deref() == Some("")
        {
            if let Some(expected_text) = self.to_fence.expected_write_in_text.as_deref() {
                if detected.editing_write_in
                    && detected.focused_option == from.focused_option
                    && detected.checked_options == from.checked_options
                    && detected
                        .write_in_text
                        .as_deref()
                        .is_some_and(|live_text| expected_text.starts_with(live_text))
                {
                    return true;
                }
            }
        }
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InFlightPlanMatch {
    NotRunning,
    MatchesOwnedProgress,
    Drifted,
}

fn human_seq_unchanged(baseline: Option<u64>, current: Option<u64>) -> bool {
    match baseline {
        Some(seq) => current == Some(seq),
        None => true,
    }
}

/// Explicit ownership record for an in-flight reply whose `ActivePending` was claimed from `open`.
///
/// Remains counted toward `max_open_entries` and visible to every concurrent journal compaction
/// until final settlement completes under `io_lock`.
struct InFlightPending {
    item: PendingAcpRequestItem,
    permission: PermissionRequestRecord,
    fingerprint: Option<String>,
    region_hash: Option<String>,
    prompt_kind: Option<String>,
    /// Populated inside `io_lock` immediately after durable `WriteIntended` append+fsync.
    /// While `Some`, every concurrent compaction emits `PendingJournalEntry::WriteIntended`.
    write_intended: Option<AcpRequestSettledEvent>,
    /// Set to `true` only after final deadline & live-target checks succeed right before
    /// external write / waiter handoff. While `false`, expiry sweeps may cancel safely pre-write.
    write_admitted: bool,
    /// Set by an expiry sweep if this pre-write in-flight entry crossed `deadline_at_ms` before
    /// external write admission.
    pre_write_cancelled: Option<AcpRequestSettledEvent>,
    native_question: Option<NativeElicitationSignal>,
    /// Cancellation token observed by multi-step headed screen write plans so external TUI
    /// dismissal or expiry immediately aborts any paused or polling plan with zero further bytes.
    cancel_plan: CancellationToken,
    /// Exact active owned state fence(s) published live by `execute_screen_write_plan` and
    /// cleared automatically on exit/drop.
    active_plan_progress: Arc<RwLock<Option<ActivePlanProgress>>>,
}

impl InFlightPending {
    fn to_journal_entry(&self) -> Option<PendingJournalEntry> {
        if self.pre_write_cancelled.is_some() {
            return None;
        }
        if let Some(ev) = &self.write_intended {
            return Some(PendingJournalEntry::WriteIntended { event: ev.clone() });
        }
        Some(PendingJournalEntry::Opened {
            item: Box::new(self.item.clone()),
            permission: Box::new(self.permission.clone()),
            fingerprint: self.fingerprint.clone(),
            region_hash: self.region_hash.clone(),
            prompt_kind: self.prompt_kind.clone(),
        })
    }
}

struct BrokerState {
    open: HashMap<String, ActivePending>,
    in_flight: HashMap<String, InFlightPending>,
    settled: HashMap<String, AcpRequestSettledEvent>,
    settled_order: VecDeque<String>,
    max_settled_entries: usize,
}

impl BrokerState {
    fn new(max_settled_entries: usize) -> Self {
        Self {
            open: HashMap::new(),
            in_flight: HashMap::new(),
            settled: HashMap::new(),
            settled_order: VecDeque::new(),
            max_settled_entries: max_settled_entries.max(1),
        }
    }

    fn active_obligation_count(&self) -> usize {
        self.open.len()
            + self
                .in_flight
                .values()
                .filter(|entry| entry.pre_write_cancelled.is_none())
                .count()
    }

    fn record_settled(&mut self, event: AcpRequestSettledEvent) {
        let req_id = event.request_id.clone();
        if self.settled.insert(req_id.clone(), event).is_none() {
            self.settled_order.push_back(req_id);
            while self.settled.len() > self.max_settled_entries {
                if let Some(oldest) = self.settled_order.pop_front() {
                    self.settled.remove(&oldest);
                } else {
                    break;
                }
            }
        }
    }

    /// Snapshot the authoritative durable pending journal FROM CURRENT STATE while `io_lock` is
    /// held, preserving every `open` entry, every durable `in_flight` entry (as `WriteIntended` or
    /// `Opened`), and bounded `settled` tombstones.
    fn snapshot_journal_entries(
        &self,
        exclude_request_id: Option<&str>,
        extra_settled: Option<&AcpRequestSettledEvent>,
    ) -> Vec<PendingJournalEntry> {
        let mut entries =
            Vec::with_capacity(self.open.len() + self.in_flight.len() + self.settled.len() + 1);

        let mut open_items: Vec<&ActivePending> = self
            .open
            .values()
            .filter(|entry| exclude_request_id != Some(entry.item.request_id.as_str()))
            .collect();
        open_items.sort_by_key(|entry| entry.item.created_at_ms);
        for entry in open_items {
            entries.push(entry.to_journal_opened());
        }

        let mut in_flight_items: Vec<&InFlightPending> = self
            .in_flight
            .values()
            .filter(|entry| exclude_request_id != Some(entry.item.request_id.as_str()))
            .collect();
        in_flight_items.sort_by_key(|entry| entry.item.created_at_ms);
        for entry in in_flight_items {
            if let Some(jentry) = entry.to_journal_entry() {
                entries.push(jentry);
            }
        }

        let mut settled_events: Vec<AcpRequestSettledEvent> = Vec::new();
        for req_id in &self.settled_order {
            if let Some(ev) = self.settled.get(req_id) {
                if extra_settled.is_some_and(|extra| extra.request_id == ev.request_id) {
                    continue;
                }
                settled_events.push(ev.clone());
            }
        }
        if let Some(extra) = extra_settled {
            settled_events.push(extra.clone());
        }
        let keep_from = settled_events
            .len()
            .saturating_sub(self.max_settled_entries);
        for ev in settled_events.into_iter().skip(keep_from) {
            entries.push(PendingJournalEntry::Settled { event: ev });
        }
        entries
    }
}

/// Durable, daemon-owned broker for standard ACP v1 permission/elicitation decisions.
const MAX_CONCURRENT_RECORD_APPENDS: usize = 8;

/// Daemon-owned durable broker for permission and elicitation requests plus observational hook
/// records.
///
/// Observational [`HookRecordPort::append_record`] calls are offloaded to Tokio's blocking pool
/// under bounded concurrency (`MAX_CONCURRENT_RECORD_APPENDS`) so synchronous mutex/fsync work
/// Consolidated bus channel for normalized Nexus permission and elicitation lifecycle events.
pub const PERMISSIONS_BUS_CHANNEL: &str = "sys.permissions";

/// Schema version for payloads published onto [`PERMISSIONS_BUS_CHANNEL`].
pub const PERMISSIONS_LANE_SCHEMA_VERSION: u32 = 1;

/// Lookup callback returning the operator-configured [`nexus_contracts::ApprovalMode`] for an
/// `agent_id`, evaluated centrally in [`HookDecisionBroker`] for all brokered permission paths.
pub type AgentApprovalModeLookup =
    Arc<dyn Fn(&str) -> Option<nexus_contracts::ApprovalMode> + Send + Sync>;

/// Lookup callback returning whether live auto-approve permissions is enabled for `agent_id`.
pub type AgentAutoApproveLookup = Arc<dyn Fn(&str) -> Option<bool> + Send + Sync>;

#[derive(Debug, Clone)]
enum PermissionLaneBusEvent {
    Open(PendingAcpRequestItem),
    Settled(AcpRequestSettledEvent),
}

fn encode_base64_standard(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn encode_permission_lane_event(event: &PermissionLaneBusEvent) -> (String, String, i64) {
    match event {
        PermissionLaneBusEvent::Open(item) => {
            let payload_val = json!({
                "schemaVersion": PERMISSIONS_LANE_SCHEMA_VERSION,
                "event": "open",
                "requestId": item.request_id,
                "method": item.method,
                "agentId": item.agent_id,
                "sessionId": item.session_id,
                "runtimeId": item.runtime_id,
                "harness": item.harness,
                "createdAtMs": item.created_at_ms,
                "deadlineAtMs": item.deadline_at_ms,
                "deadlineMs": item.deadline_ms,
                "params": item.params,
                "settlement": Value::Null,
            });
            let ttl_ms = item
                .deadline_ms
                .unwrap_or(24 * 3600 * 1000)
                .clamp(60_000, 86_400_000) as i64;
            let b64 = encode_base64_standard(payload_val.to_string().as_bytes());
            (item.request_id.clone(), b64, ttl_ms)
        }
        PermissionLaneBusEvent::Settled(ev) => {
            let event_kind = if ev.state == "expired" {
                "expired"
            } else {
                "settled"
            };
            let payload_val = json!({
                "schemaVersion": PERMISSIONS_LANE_SCHEMA_VERSION,
                "event": event_kind,
                "requestId": ev.request_id,
                "agentId": ev.agent_id,
                "sessionId": ev.session_id,
                "runtimeId": ev.runtime_id,
                "settlement": {
                    "status": ev.state,
                    "settledAtMs": ev.settled_at_ms,
                    "resolvedBy": ev.resolved_by.as_str(),
                    "optionId": ev.selected_option_id,
                },
            });
            let b64 = encode_base64_standard(payload_val.to_string().as_bytes());
            (ev.request_id.clone(), b64, 300_000)
        }
    }
}

/// cannot stall async runtime workers or defeat `tokio::time::timeout`.
pub struct HookDecisionBroker {
    self_weak: std::sync::Weak<Self>,
    record_io_permits: Arc<tokio::sync::Semaphore>,
    records_path: PathBuf,
    pending_path: PathBuf,
    audit_path: PathBuf,
    config: HookDecisionBrokerConfig,
    stream_incarnation: String,
    record_seq: AtomicU64,
    event_seq: AtomicU64,
    /// Strict lock hierarchy: ALWAYS acquire `io_lock` BEFORE `state` when mutating disk+state.
    io_lock: Mutex<()>,
    state: Mutex<BrokerState>,
    events_tx: broadcast::Sender<BroadcastWireEvent>,
    delivery_bell: OnceLock<Bell>,
    core_events: OnceLock<Arc<crate::daemon::core_events::CoreEventHub>>,
    consumer_bus_tx: OnceLock<tokio::sync::mpsc::UnboundedSender<PermissionLaneBusEvent>>,
    consumer_bus_store: OnceLock<Arc<nexus_store::Store>>,
    auto_approve_default_on: std::sync::atomic::AtomicBool,
    agent_approval_mode_lookup: Mutex<Option<AgentApprovalModeLookup>>,
    agent_auto_approve_lookup: Mutex<Option<AgentAutoApproveLookup>>,
    checkpoint_hook: Mutex<Option<BrokerCheckpointHook>>,
}

impl HookDecisionBroker {
    /// Open or initialize the durable hook decision store under `<state_dir>/hook-decisions/`.
    ///
    /// Replays `pending_decisions.jsonl` using a byte-bounded reader, retires expired/unfinished
    /// transitions, and fails closed on over-cap unexpired obligations or oversized lines without
    /// modifying disk.
    pub fn open(state_dir: &Path) -> std::io::Result<Arc<Self>> {
        Self::open_with_config(state_dir, HookDecisionBrokerConfig::default())
    }

    /// Open or initialize the durable hook decision store with explicit retention bounds.
    pub fn open_with_config(
        state_dir: &Path,
        config: HookDecisionBrokerConfig,
    ) -> std::io::Result<Arc<Self>> {
        let dir = state_dir.join(HOOK_DECISIONS_DIR);
        std::fs::create_dir_all(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let records_path = dir.join(HOOK_RECORDS_FILE);
        let pending_path = dir.join(PENDING_JOURNAL_FILE);
        let audit_path = dir.join(AUDIT_LOG_FILE);

        let mut broker_state = BrokerState::new(config.max_settled_entries);
        let mut had_pending_file = false;
        if pending_path.exists() {
            had_pending_file = true;
            let file = File::open(&pending_path)?;
            let mut reader = StdBufReader::with_capacity(8192, file);
            while let Some(line) = read_bounded_sync_line(&mut reader, MAX_LINE_BYTES)? {
                if line.trim().is_empty() {
                    continue;
                }
                if let Ok(entry) = serde_json::from_str::<PendingJournalEntry>(&line) {
                    match entry {
                        PendingJournalEntry::Opened {
                            item,
                            permission,
                            fingerprint,
                            region_hash,
                            prompt_kind,
                        } => {
                            let mut item = *item;
                            let (deadline_at_ms, deadline_ms) =
                                normalize_deadline_pair(item.deadline_at_ms, item.deadline_ms);
                            item.deadline_at_ms = deadline_at_ms;
                            item.deadline_ms = deadline_ms;
                            let req_id = item.request_id.clone();
                            broker_state.open.insert(
                                req_id,
                                ActivePending {
                                    item,
                                    responder: OneShotPermissionResponder::new(*permission),
                                    target: AnswerBackTarget::Detached {
                                        fingerprint,
                                        region_hash,
                                        prompt_kind,
                                    },
                                    native_resolved: None,
                                    native_question: None,
                                },
                            );
                        }
                        PendingJournalEntry::WriteIntended { mut event } => {
                            // Unfinished write transition across crash: NEVER resurrect as open.
                            broker_state.open.remove(&event.request_id);
                            event.state = "delivery_unknown".to_string();
                            broker_state.record_settled(event);
                        }
                        PendingJournalEntry::Settled { event } => {
                            broker_state.open.remove(&event.request_id);
                            broker_state.record_settled(event);
                        }
                    }
                }
            }
        }

        // Retire any restored requests whose advertised deadline already elapsed.
        let now = now_ms();
        let overdue_ids: Vec<String> = broker_state
            .open
            .iter()
            .filter(|(_, entry)| is_deadline_expired(entry.item.deadline_at_ms, now))
            .map(|(id, _)| id.clone())
            .collect();
        for id in overdue_ids {
            if let Some(entry) = broker_state.open.remove(&id) {
                let _ = entry.responder.retire_before_write();
                broker_state.record_settled(AcpRequestSettledEvent {
                    request_id: entry.item.request_id,
                    agent_id: entry.item.agent_id,
                    session_id: entry.item.session_id,
                    runtime_id: entry.item.runtime_id,
                    state: "expired".to_string(),
                    resolved_by: DecisionResolvedBy::Timeout,
                    selected_option_id: None,
                    settled_at_ms: now,
                    native_evidence: None,
                });
            }
        }

        // R4 fail-closed over-cap reload: NEVER silently drop accepted unexpired obligations.
        if broker_state.open.len() > config.max_open_entries {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "pending journal contains {} unexpired open requests, exceeding max_open_entries ({})",
                    broker_state.open.len(),
                    config.max_open_entries
                ),
            ));
        }

        // Enforce strict startup compaction on bounded journals (fail-closed if any single record
        // violates the configured strict byte bound, leaving disk untouched).
        let record_count = compact_bounded_jsonl_file(
            &records_path,
            config.max_hook_records_entries,
            config.max_hook_records_bytes,
        )? as u64;
        let _ = compact_bounded_jsonl_file(
            &audit_path,
            config.max_audit_records_entries,
            config.max_audit_records_bytes,
        )?;
        if had_pending_file {
            let entries = broker_state.snapshot_journal_entries(None, None);
            write_jsonl_entries_atomic(&pending_path, &entries)?;
        }

        let (events_tx, _) = broadcast::channel(config.broadcast_capacity.max(16));

        Ok(Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            record_io_permits: Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_RECORD_APPENDS,
            )),
            records_path,
            pending_path,
            audit_path,
            config,
            stream_incarnation: Uuid::new_v4().to_string(),
            record_seq: AtomicU64::new(record_count),
            event_seq: AtomicU64::new(0),
            io_lock: Mutex::new(()),
            state: Mutex::new(broker_state),
            events_tx,
            delivery_bell: OnceLock::new(),
            core_events: OnceLock::new(),
            consumer_bus_tx: OnceLock::new(),
            consumer_bus_store: OnceLock::new(),
            auto_approve_default_on: std::sync::atomic::AtomicBool::new(false),
            agent_approval_mode_lookup: Mutex::new(None),
            agent_auto_approve_lookup: Mutex::new(None),
            checkpoint_hook: Mutex::new(None),
        }))
    }

    /// Attach or clear a deterministic synchronization hook for concurrency integration tests.
    #[doc(hidden)]
    pub fn set_checkpoint_hook(&self, hook: Option<BrokerCheckpointHook>) {
        *self.checkpoint_hook.lock().unwrap() = hook;
    }

    /// Acquire the synchronous broker `io_lock` directly in hermetic blocking-I/O tests.
    #[doc(hidden)]
    pub fn lock_io_for_test(&self) -> MutexGuard<'_, ()> {
        self.io_lock.lock().unwrap()
    }

    fn fire_checkpoint(&self, point: BrokerCheckpoint, request_id: &str) {
        let hook = self.checkpoint_hook.lock().unwrap().clone();
        if let Some(cb) = hook {
            cb(point, request_id);
        }
    }

    pub fn stream_incarnation(&self) -> &str {
        &self.stream_incarnation
    }

    pub(crate) fn attach_delivery_bell(&self, bell: Bell) {
        let _ = self.delivery_bell.set(bell);
    }

    pub(crate) fn attach_core_events(&self, hub: Arc<crate::daemon::core_events::CoreEventHub>) {
        let _ = self.core_events.set(hub);
    }

    /// Wire non-blocking publication of every `open` / `settled` / `expired` broker transition
    /// onto the consolidated bus [`PERMISSIONS_BUS_CHANNEL`] (`sys.permissions`).
    pub fn attach_consumer_bus_store(&self, store: Arc<nexus_store::Store>) {
        let _ = self.consumer_bus_store.set(store.clone());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<PermissionLaneBusEvent>();
        if self.consumer_bus_tx.set(tx).is_err() {
            return;
        }
        tokio::spawn(async move {
            while let Some(ev) = rx.recv().await {
                let (key, payload_b64, ttl_ms) = encode_permission_lane_event(&ev);
                let mut who = nexus_store::repos::consumer_bus::Principal::consumer(
                    "local-operator",
                    "nexus",
                );
                who.operator = true;
                who.system = true;
                let params = json!({
                    "channel": PERMISSIONS_BUS_CHANNEL,
                    "key": key,
                    "payload": payload_b64,
                    "ttlMs": ttl_ms,
                });
                let _ = nexus_store::repos::consumer_bus::ConsumerBus::new(&store)
                    .request(who, "publishStatus", params, nexus_common::now())
                    .await;
            }
        });
    }

    /// Attach central operator approval-mode lookup evaluated for ALL brokered permission paths.
    pub fn attach_agent_approval_mode_lookup(&self, lookup: AgentApprovalModeLookup) {
        *self.agent_approval_mode_lookup.lock().unwrap() = Some(lookup);
    }

    /// Enable or disable default-ON central auto-approve permissions when an agent has no explicit
    /// `autoApprovePermissions` override stored in metadata.
    pub fn set_auto_approve_default_on(&self, enabled: bool) {
        self.auto_approve_default_on.store(enabled, Ordering::SeqCst);
    }

    /// Attach a custom per-agent `autoApprovePermissions` lookup callback (used in tests).
    pub fn attach_agent_auto_approve_lookup(&self, lookup: AgentAutoApproveLookup) {
        *self.agent_auto_approve_lookup.lock().unwrap() = Some(lookup);
    }

    /// Resolve whether live central auto-approve is enabled for `agent_id`.
    pub async fn auto_approve_enabled_for_agent(&self, agent_id: &str) -> bool {
        if let Some(explicit) = self
            .agent_auto_approve_lookup
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|lookup| lookup(agent_id))
        {
            return explicit;
        }
        if let Some(store) = self.consumer_bus_store.get() {
            if let Ok(Some(row)) = nexus_store::repos::Agents::new(store)
                .find_by_id(agent_id)
                .await
            {
                if let Some(explicit) = nexus_store::repos::parse_agent_auto_approve_permissions(
                    row.metadata_json.as_deref(),
                ) {
                    return explicit;
                }
            }
        }
        self.auto_approve_default_on.load(Ordering::SeqCst)
    }

    /// Resolve the operator-configured [`nexus_contracts::ApprovalMode`] for `agent_id`.
    pub async fn approval_mode_for_agent(
        &self,
        agent_id: &str,
    ) -> Option<nexus_contracts::ApprovalMode> {
        let mode = self
            .agent_approval_mode_lookup
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|lookup| lookup(agent_id));
        if mode.is_some() {
            return mode;
        }
        let store = self.consumer_bus_store.get()?;
        nexus_store::repos::Agents::new(store)
            .find_by_id(agent_id)
            .await
            .ok()
            .flatten()
            .and_then(|row| {
                nexus_store::repos::parse_agent_default_mode(row.metadata_json.as_deref())
            })
    }

    fn emit_open_event(&self, item: PendingAcpRequestItem) {
        if let Some(hub) = self.core_events.get() {
            hub.publish_question(
                Some(item.agent_id.clone()),
                &item.session_id,
                None,
                serde_json::to_value(&item).unwrap_or(Value::Null),
                nexus_common::now(),
            );
        }
        if let Some(tx) = self.consumer_bus_tx.get() {
            let _ = tx.send(PermissionLaneBusEvent::Open(item.clone()));
        }
        let seq = self.event_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.events_tx.send(BroadcastWireEvent::Open { seq, item });
    }

    fn publish_settled(&self, event: AcpRequestSettledEvent) {
        if let Some(hub) = self.core_events.get() {
            hub.publish_question_settled(
                Some(event.agent_id.clone()),
                &event.session_id,
                &event.request_id,
                serde_json::to_value(&event).unwrap_or(Value::Null),
                nexus_common::now(),
            );
        }
        let session = SessionId(event.session_id.clone());
        if let Some(tx) = self.consumer_bus_tx.get() {
            let _ = tx.send(PermissionLaneBusEvent::Settled(event.clone()));
        }
        let seq = self.event_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self
            .events_tx
            .send(BroadcastWireEvent::Settled { seq, event });
        if let Some(bell) = self.delivery_bell.get() {
            bell.ring(&session);
        }
    }

    /// Keep delivery held while an admitted reply is still being handed back to the harness.
    /// A request restored across a restart (`Detached`) has no live terminal or waiter until it
    /// rebinds and may never settle, so it does not hold delivery; a dialog it stands for that
    /// is still on screen holds delivery through the composer driver's own dialog check.
    pub(crate) fn has_pending_for_session(&self, session: &SessionId) -> bool {
        let guard = self.state.lock().unwrap();
        guard.open.values().any(|entry| {
            entry.item.session_id == session.0
                && !matches!(entry.target, AnswerBackTarget::Detached { .. })
        }) || guard
            .in_flight
            .values()
            .any(|entry| entry.item.session_id == session.0 && entry.pre_write_cancelled.is_none())
    }

    /// Number of settled tombstones currently retained in the bounded in-memory cache.
    pub fn settled_cache_len(&self) -> usize {
        self.state.lock().unwrap().settled.len()
    }

    /// Sweep all open requests AND pre-write in-flight requests whose advertised `deadline_at_ms`
    /// has elapsed, retiring them as `expired` / `resolvedBy: "timeout"` before any terminal write.
    pub fn sweep_expired(&self) -> usize {
        let io_guard = self.io_lock.lock().unwrap();
        let events = self.sweep_expired_under_io_lock(&io_guard);
        drop(io_guard);
        let count = events.len();
        for event in events {
            self.publish_settled(event);
        }
        count
    }

    fn sweep_expired_under_io_lock(
        &self,
        io_guard: &MutexGuard<'_, ()>,
    ) -> Vec<AcpRequestSettledEvent> {
        let now = now_ms();
        let mut to_broadcast = Vec::new();

        // 1. Collect overdue open request IDs.
        let overdue_open_ids: Vec<String> = {
            let guard = self.state.lock().unwrap();
            guard
                .open
                .iter()
                .filter(|(_, entry)| is_deadline_expired(entry.item.deadline_at_ms, now))
                .map(|(id, _)| id.clone())
                .collect()
        };
        for id in overdue_open_ids {
            if let Ok(Some(ev)) = self.settle_open_pre_write_under_io_lock(
                io_guard,
                &id,
                DecisionCancelReason::Timeout,
                "expired",
                DecisionResolvedBy::Timeout,
            ) {
                to_broadcast.push(ev);
            }
        }

        // 2. Cancel any overdue write-admitted multi-step plans immediately, and retire overdue
        //    pre-write in-flight entries (`!write_admitted && pre_write_cancelled.is_none()`)
        //    that crossed `deadline_at_ms` while waiting on checkpoint I/O.
        let overdue_in_flight: Vec<(String, PendingAcpRequestItem, PermissionRequestRecord)> = {
            let guard = self.state.lock().unwrap();
            for entry in guard.in_flight.values() {
                if entry.write_admitted && is_deadline_expired(entry.item.deadline_at_ms, now) {
                    entry.cancel_plan.cancel();
                }
            }
            guard
                .in_flight
                .iter()
                .filter(|(_, entry)| {
                    !entry.write_admitted
                        && entry.pre_write_cancelled.is_none()
                        && is_deadline_expired(entry.item.deadline_at_ms, now)
                })
                .map(|(id, entry)| (id.clone(), entry.item.clone(), entry.permission.clone()))
                .collect()
        };
        for (req_id, item, perm) in overdue_in_flight {
            let settled_at_ms = now_ms();
            let event = AcpRequestSettledEvent {
                request_id: item.request_id.clone(),
                agent_id: item.agent_id.clone(),
                session_id: item.session_id.clone(),
                runtime_id: item.runtime_id.clone(),
                state: "expired".to_string(),
                resolved_by: DecisionResolvedBy::Timeout,
                selected_option_id: None,
                settled_at_ms,
                native_evidence: None,
            };
            let audit = DecisionAuditRecord {
                request_id: perm.request_id,
                session_id: perm.session_id,
                runtime_id: perm.runtime_id,
                harness: perm.harness,
                tool_call_id: perm.tool_call_id,
                answered_by: "timeout".to_string(),
                outcome_kind: "cancelled".to_string(),
                selected_option_id: None,
                cancel_reason: Some(DecisionCancelReason::Timeout),
                state: DecisionLifecycleState::RetiredUnattributed,
                recorded_at_ms: settled_at_ms,
                native_evidence: None,
                reason: None,
            };

            let entries = {
                let guard = self.state.lock().unwrap();
                let Some(entry) = guard.in_flight.get(&req_id) else {
                    continue;
                };
                if entry.write_admitted
                    || entry.pre_write_cancelled.is_some()
                    || entry
                        .native_question
                        .as_ref()
                        .is_some_and(|signal| signal.lock().unwrap().is_some())
                {
                    continue;
                }
                guard.snapshot_journal_entries(Some(&req_id), Some(&event))
            };
            let persisted =
                self.persist_entries_and_audit_under_io_lock(io_guard, &entries, &audit);
            let final_event = match persisted {
                Ok(()) => event,
                Err(err) => {
                    tracing::warn!(
                        target: "nexus::hook_decisions",
                        request_id = %event.request_id,
                        error = %err,
                        "failed to persist in-flight expiry settlement"
                    );
                    let mut unknown = event;
                    unknown.state = "delivery_unknown".to_string();
                    unknown
                }
            };
            {
                let mut guard = self.state.lock().unwrap();
                if let Some(entry) = guard.in_flight.get_mut(&req_id) {
                    if !entry.write_admitted && entry.pre_write_cancelled.is_none() {
                        entry.pre_write_cancelled = Some(final_event.clone());
                        guard.record_settled(final_event.clone());
                        to_broadcast.push(final_event);
                    }
                }
            }
        }

        to_broadcast
    }

    pub fn open_pending_for_session(&self, session_id: &str) -> Vec<PendingAcpRequestItem> {
        self.sweep_expired();
        let guard = self.state.lock().unwrap();
        let mut items: Vec<PendingAcpRequestItem> = guard
            .open
            .values()
            .filter(|entry| entry.item.session_id == session_id)
            .map(|entry| {
                let mut item = entry.item.clone();
                let (deadline_at_ms, deadline_ms) =
                    normalize_deadline_pair(item.deadline_at_ms, item.deadline_ms);
                item.deadline_at_ms = deadline_at_ms;
                item.deadline_ms = deadline_ms;
                item
            })
            .collect();
        items.sort_by_key(|item| item.created_at_ms);
        items
    }

    pub fn open_pending_all(&self) -> Vec<PendingAcpRequestItem> {
        self.sweep_expired();
        let guard = self.state.lock().unwrap();
        let mut items: Vec<PendingAcpRequestItem> = guard
            .open
            .values()
            .map(|entry| {
                let mut item = entry.item.clone();
                let (deadline_at_ms, deadline_ms) =
                    normalize_deadline_pair(item.deadline_at_ms, item.deadline_ms);
                item.deadline_at_ms = deadline_at_ms;
                item.deadline_ms = deadline_ms;
                item
            })
            .collect();
        items.sort_by_key(|item| item.created_at_ms);
        items
    }

    pub fn read_hook_records(&self) -> std::io::Result<Vec<HarnessHookRecord>> {
        let _lock = self.io_lock.lock().unwrap();
        read_jsonl(&self.records_path, MAX_LINE_BYTES)
    }

    pub fn read_audit_records(&self) -> std::io::Result<Vec<DecisionAuditRecord>> {
        let _lock = self.io_lock.lock().unwrap();
        read_jsonl(&self.audit_path, MAX_LINE_BYTES)
    }

    /// Attempt to rebind a restored `Detached` headed screen request for `(session_id, runtime_id)`
    /// whose stored `(fingerprint, region_hash, prompt_kind)` matches the live screen `detected`
    /// and whose deadline has not elapsed. Retires any non-matching stale `Detached` rows for that
    /// runtime and harness.
    pub fn try_reattach_headed_screen(
        &self,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenApproval,
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
    ) -> Option<String> {
        self.sweep_expired();
        let now = now_ms();
        let harness = detector.harness_id();
        let mut matched_id: Option<String> = None;
        let mut stale_ids: Vec<String> = Vec::new();
        {
            let mut guard = self.state.lock().unwrap();
            for (req_id, entry) in guard.open.iter_mut() {
                if entry.item.harness != harness
                    || entry.item.session_id != session_id
                    || entry.item.runtime_id != runtime_id
                {
                    continue;
                }
                if let AnswerBackTarget::Detached {
                    fingerprint,
                    region_hash,
                    prompt_kind,
                } = &entry.target
                {
                    let matches = matched_id.is_none()
                        && entry.item.deadline_at_ms.is_none_or(|d| now < d)
                        && entry.item.method == "session/request_permission"
                        && detected.can_approve_directly
                        && prompt_kind
                            .as_deref()
                            .is_none_or(|k| k == detected.prompt_kind.as_str())
                        && fingerprint.as_deref() == Some(detected.fingerprint.as_str())
                        && region_hash.as_deref() == Some(detected.region_hash.as_str());
                    if matches {
                        entry.target = AnswerBackTarget::HeadedScreen {
                            surface: surface.clone(),
                            detector: detector.clone(),
                            prompt_kind: detected.prompt_kind.clone(),
                            fingerprint: detected.fingerprint.clone(),
                            region_hash: detected.region_hash.clone(),
                        };
                        matched_id = Some(req_id.clone());
                    } else {
                        stale_ids.push(req_id.clone());
                    }
                }
            }
        }
        for stale_id in stale_ids {
            let _ = self.dismiss_by_tui(&stale_id);
        }
        matched_id
    }

    /// Attempt to rebind a restored `Detached` headed screen elicitation request for
    /// `(session_id, runtime_id)` whose stored method (`elicitation/create`) and
    /// `(fingerprint, region_hash, prompt_kind)` match the live screen `detected` and whose
    /// deadline has not elapsed. Retires any non-matching stale `Detached` rows for that
    /// runtime and harness.
    pub fn try_reattach_headed_screen_elicitation(
        &self,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenElicitation,
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
    ) -> Option<String> {
        self.sweep_expired();
        let now = now_ms();
        let harness = detector.harness_id();
        let mut matched_id: Option<String> = None;
        let mut stale_ids: Vec<String> = Vec::new();
        {
            let mut guard = self.state.lock().unwrap();
            for (req_id, entry) in guard.open.iter_mut() {
                if entry.item.harness != harness
                    || entry.item.session_id != session_id
                    || entry.item.runtime_id != runtime_id
                {
                    continue;
                }
                if let AnswerBackTarget::Detached {
                    fingerprint,
                    region_hash,
                    prompt_kind,
                } = &entry.target
                {
                    let matches = matched_id.is_none()
                        && entry.item.deadline_at_ms.is_none_or(|d| now < d)
                        && entry.item.method == "elicitation/create"
                        && detected.can_answer_directly
                        && prompt_kind
                            .as_deref()
                            .is_none_or(|k| k == detected.prompt_kind.as_str())
                        && fingerprint.as_deref() == Some(detected.fingerprint.as_str())
                        && region_hash.as_deref() == Some(detected.region_hash.as_str());
                    if matches {
                        entry.target = AnswerBackTarget::HeadedScreenElicitation {
                            surface: surface.clone(),
                            detector: detector.clone(),
                            prompt_kind: detected.prompt_kind.clone(),
                            fingerprint: detected.fingerprint.clone(),
                            region_hash: detected.region_hash.clone(),
                            question_index: detected.question_index,
                            question_total: detected.question_total,
                        };
                        matched_id = Some(req_id.clone());
                    } else {
                        stale_ids.push(req_id.clone());
                    }
                }
            }
        }
        for stale_id in stale_ids {
            let _ = self.dismiss_by_tui(&stale_id);
        }
        matched_id
    }

    /// Retire any restored `Detached` headed screen requests for `(harness, session_id, runtime_id)`
    /// when the live screen no longer displays an active approval prompt.
    pub fn dismiss_detached_headed_for_runtime(
        &self,
        harness: &str,
        session_id: &str,
        runtime_id: &str,
    ) -> usize {
        let detached_ids: Vec<String> = {
            let guard = self.state.lock().unwrap();
            guard
                .open
                .iter()
                .filter(|(_, entry)| {
                    entry.item.harness == harness
                        && entry.item.session_id == session_id
                        && entry.item.runtime_id == runtime_id
                        && matches!(entry.target, AnswerBackTarget::Detached { .. })
                })
                .map(|(id, _)| id.clone())
                .collect()
        };
        let mut dismissed = 0usize;
        for id in detached_ids {
            if self.dismiss_by_tui(&id) {
                dismissed += 1;
            }
        }
        dismissed
    }

    /// Open a screen-detected headed approval request atomically under `io_lock` -> `state`
    /// (capacity check -> record-first -> durable pending -> state insert -> broadcast).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_headed_screen_approval(
        &self,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenApproval,
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
        deadline_ms: Option<u64>,
    ) -> Result<PendingAcpRequestItem, HookPortError> {
        self.open_headed_screen_approval_with_cwd(
            agent_id,
            session_id,
            runtime_id,
            detected,
            surface,
            detector,
            deadline_ms,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn open_headed_screen_approval_with_cwd(
        &self,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenApproval,
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
        deadline_ms: Option<u64>,
        cwd: Option<&str>,
    ) -> Result<PendingAcpRequestItem, HookPortError> {
        if !detected.can_approve_directly {
            return Err(HookPortError::DecisionUnavailable(
                "headed approval prompt does not have safe default option focused".into(),
            ));
        }
        let created_at_ms = now_ms();
        let effective_deadline_ms = deadline_ms.map(|ms| ms.max(1));
        let request_id = format!("req_{}", Uuid::new_v4().simple());
        let (hook_record, perm_record, mut acp_params) = detector.to_acp_records(
            detected,
            session_id,
            runtime_id,
            &request_id,
            created_at_ms,
            effective_deadline_ms,
        );
        if let Some(cwd) = cwd.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(raw_input) = acp_params
                .get_mut("toolCall")
                .and_then(|tc| tc.get_mut("rawInput"))
                .and_then(Value::as_object_mut)
            {
                raw_input
                    .entry("cwd".to_string())
                    .or_insert_with(|| Value::String(cwd.to_string()));
            }
        }

        validate_acp_request(&request_id, "session/request_permission", &acp_params)?;

        let item = PendingAcpRequestItem {
            request_id: request_id.clone(),
            method: "session/request_permission".to_string(),
            agent_id: agent_id.to_string(),
            session_id: session_id.to_string(),
            runtime_id: runtime_id.to_string(),
            harness: detector.harness_id().to_string(),
            created_at_ms,
            deadline_at_ms: effective_deadline_ms.map(|ms| created_at_ms.saturating_add(ms)),
            deadline_ms: effective_deadline_ms,
            params: acp_params,
        };
        if let Some((option_id, answered_by)) = self
            .evaluate_central_auto_approve_policy(agent_id, &perm_record)
            .await
        {
            let decision_outcome = PermissionDecisionOutcome::Selected {
                option_id: option_id.clone(),
                answered_by: answered_by.clone(),
            };
            let bytes =
                detector.answer_bytes_for_decision(&detected.prompt_kind, &decision_outcome);
            if !bytes.is_empty() {
                // Re-verify live screen + human input sequence before writing keystrokes.
                let before_seq = surface.human_input_seq();
                let current_screen = surface.screen_contents();
                let human_unchanged = human_seq_unchanged(before_seq, surface.human_input_seq());
                let still_matching = human_unchanged
                    && detector
                        .detect_screen_approval(&current_screen)
                        .is_some_and(|d| {
                            d.prompt_kind == detected.prompt_kind
                                && d.fingerprint == detected.fingerprint
                                && d.region_hash == detected.region_hash
                                && d.can_approve_directly
                        });
                if !still_matching {
                    return Err(HookPortError::DecisionUnavailable(
                        "headed approval prompt changed before auto-approve write".into(),
                    ));
                }

                // 1. Record-first (T-209): strictly byte-capped, fsynced HarnessHookRecord.
                {
                    let io_guard = self.io_lock.lock().unwrap();
                    self.append_hook_record_under_io_lock(&io_guard, &hook_record)?;
                }

                // 2. Deliver the keystroke through the HeadedScreen path outside locks.
                let write_ok = surface.write_terminal_bytes(&bytes).is_ok();
                let settled_at_ms = now_ms();
                let (state_str, lifecycle_state) = if write_ok {
                    ("settled", DecisionLifecycleState::ResponseWrittenLocally)
                } else {
                    ("delivery_unknown", DecisionLifecycleState::DeliveryUnknown)
                };
                let settled_event = AcpRequestSettledEvent {
                    request_id: item.request_id.clone(),
                    agent_id: item.agent_id.clone(),
                    session_id: item.session_id.clone(),
                    runtime_id: item.runtime_id.clone(),
                    state: state_str.to_string(),
                    resolved_by: DecisionResolvedBy::Policy,
                    selected_option_id: Some(option_id.clone()),
                    settled_at_ms,
                    native_evidence: None,
                };
                let audit = DecisionAuditRecord {
                    request_id: item.request_id.clone(),
                    session_id: item.session_id.clone(),
                    runtime_id: item.runtime_id.clone(),
                    harness: item.harness.clone(),
                    tool_call_id: perm_record.tool_call_id.clone(),
                    answered_by,
                    outcome_kind: "selected".to_string(),
                    selected_option_id: Some(option_id),
                    cancel_reason: None,
                    state: lifecycle_state,
                    recorded_at_ms: settled_at_ms,
                    native_evidence: None,
                    reason: None,
                };

                {
                    let io_guard = self.io_lock.lock().unwrap();
                    let _ = append_bounded_jsonl_synced_locked(
                        &self.audit_path,
                        &audit,
                        self.config.max_audit_records_entries,
                        self.config.max_audit_records_bytes,
                    );
                    let _ = append_jsonl_synced_locked(
                        &self.pending_path,
                        &PendingJournalEntry::Settled {
                            event: settled_event.clone(),
                        },
                        MAX_LINE_BYTES,
                    );
                    let mut guard = self.state.lock().unwrap();
                    guard.record_settled(settled_event.clone());
                }

                // 3. Publish settled (auto) event on sys.permissions & wire for audit;
                //    do NOT emit an open card.
                self.publish_settled(settled_event);
                return Ok(item);
            }
        }
        let opened_entry = PendingJournalEntry::Opened {
            item: Box::new(item.clone()),
            permission: Box::new(perm_record.clone()),
            fingerprint: Some(detected.fingerprint.clone()),
            region_hash: Some(detected.region_hash.clone()),
            prompt_kind: Some(detected.prompt_kind.clone()),
        };

        self.fire_checkpoint(BrokerCheckpoint::BeforeOpenLock, &request_id);
        let expired_events = {
            let io_guard = self.io_lock.lock().unwrap();
            self.fire_checkpoint(BrokerCheckpoint::AfterOpenLockBeforeWrite, &request_id);
            let expired = self.sweep_expired_under_io_lock(&io_guard);

            // R4: Atomic capacity check counting BOTH `open` and `in_flight` under `io_lock` -> `state`.
            {
                let guard = self.state.lock().unwrap();
                if guard.active_obligation_count() >= self.config.max_open_entries {
                    drop(guard);
                    drop(io_guard);
                    for ev in expired {
                        self.publish_settled(ev);
                    }
                    return Err(HookPortError::DecisionUnavailable(
                        "max open pending decisions reached".into(),
                    ));
                }
            }

            // 1. Record-first (T-209): strictly byte-capped, fsynced HarnessHookRecord.
            self.append_hook_record_under_io_lock(&io_guard, &hook_record)?;

            // 2. Durable fsynced pending store (survives daemon restart).
            append_jsonl_synced_locked(&self.pending_path, &opened_entry, MAX_LINE_BYTES)
                .map_err(|e| HookPortError::RecordAppendFailed(e.to_string()))?;

            // 3. Insert into `state.open` BEFORE releasing `io_lock` (R3 unified transaction).
            {
                let mut guard = self.state.lock().unwrap();
                guard.open.insert(
                    request_id,
                    ActivePending {
                        item: item.clone(),
                        responder: OneShotPermissionResponder::new(perm_record),
                        target: AnswerBackTarget::HeadedScreen {
                            surface,
                            detector,
                            prompt_kind: detected.prompt_kind.clone(),
                            fingerprint: detected.fingerprint.clone(),
                            region_hash: detected.region_hash.clone(),
                        },
                        native_resolved: None,
                        native_question: None,
                    },
                );
            }
            expired
        };

        for ev in expired_events {
            self.publish_settled(ev);
        }
        self.emit_open_event(item.clone());

        Ok(item)
    }

    /// Open a screen-detected headed elicitation request atomically under `io_lock` -> `state`
    /// (capacity check -> record-first -> durable pending -> state insert -> broadcast).
    #[allow(clippy::too_many_arguments)]
    pub async fn open_headed_screen_elicitation(
        &self,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        detected: &DetectedScreenElicitation,
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
        deadline_ms: Option<u64>,
    ) -> Result<PendingAcpRequestItem, HookPortError> {
        if !detected.can_answer_directly {
            return Err(HookPortError::DecisionUnavailable(
                "headed elicitation prompt is not in a pristine answerable state".into(),
            ));
        }
        let created_at_ms = now_ms();
        let effective_deadline_ms = deadline_ms.map(|ms| ms.max(1));
        let request_id = format!("req_{}", Uuid::new_v4().simple());
        let (hook_record, perm_record, acp_params) = detector
            .elicitation_to_acp_records(
                detected,
                session_id,
                runtime_id,
                &request_id,
                created_at_ms,
                effective_deadline_ms,
            )
            .ok_or_else(|| {
                HookPortError::DecisionUnavailable(
                    "headed screen elicitation translation unsupported".into(),
                )
            })?;

        validate_acp_request(&request_id, "elicitation/create", &acp_params)?;

        let item = PendingAcpRequestItem {
            request_id: request_id.clone(),
            method: "elicitation/create".to_string(),
            agent_id: agent_id.to_string(),
            session_id: session_id.to_string(),
            runtime_id: runtime_id.to_string(),
            harness: detector.harness_id().to_string(),
            created_at_ms,
            deadline_at_ms: effective_deadline_ms.map(|ms| created_at_ms.saturating_add(ms)),
            deadline_ms: effective_deadline_ms,
            params: acp_params,
        };
        let opened_entry = PendingJournalEntry::Opened {
            item: Box::new(item.clone()),
            permission: Box::new(perm_record.clone()),
            fingerprint: Some(detected.fingerprint.clone()),
            region_hash: Some(detected.region_hash.clone()),
            prompt_kind: Some(detected.prompt_kind.clone()),
        };

        self.fire_checkpoint(BrokerCheckpoint::BeforeOpenLock, &request_id);
        let expired_events = {
            let io_guard = self.io_lock.lock().unwrap();
            self.fire_checkpoint(BrokerCheckpoint::AfterOpenLockBeforeWrite, &request_id);
            let expired = self.sweep_expired_under_io_lock(&io_guard);

            {
                let guard = self.state.lock().unwrap();
                if guard.active_obligation_count() >= self.config.max_open_entries {
                    drop(guard);
                    drop(io_guard);
                    for ev in expired {
                        self.publish_settled(ev);
                    }
                    return Err(HookPortError::DecisionUnavailable(
                        "max open pending decisions reached".into(),
                    ));
                }
            }

            self.append_hook_record_under_io_lock(&io_guard, &hook_record)?;
            append_jsonl_synced_locked(&self.pending_path, &opened_entry, MAX_LINE_BYTES)
                .map_err(|e| HookPortError::RecordAppendFailed(e.to_string()))?;

            {
                let mut guard = self.state.lock().unwrap();
                guard.open.insert(
                    request_id,
                    ActivePending {
                        item: item.clone(),
                        responder: OneShotPermissionResponder::new(perm_record),
                        native_resolved: None,
                        native_question: None,
                        target: AnswerBackTarget::HeadedScreenElicitation {
                            surface,
                            detector,
                            prompt_kind: detected.prompt_kind.clone(),
                            fingerprint: detected.fingerprint.clone(),
                            region_hash: detected.region_hash.clone(),
                            question_index: detected.question_index,
                            question_total: detected.question_total,
                        },
                    },
                );
            }
            expired
        };

        for ev in expired_events {
            self.publish_settled(ev);
        }
        self.emit_open_event(item.clone());

        Ok(item)
    }

    /// Open a synchronous harness request hook (`PermissionRequest`, `Elicitation`, etc.)
    /// atomically under `io_lock` -> `state` and return its one-shot waiter.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_synchronous_hook_request(
        &self,
        translator: &dyn SynchronousHookTranslator,
        event: &str,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        payload: &Value,
        deadline_ms: Option<u64>,
    ) -> Result<OpenedHookWaiter, HookPortError> {
        self.open_synchronous_hook_request_inner(
            translator,
            event,
            agent_id,
            session_id,
            runtime_id,
            payload,
            deadline_ms,
        )
        .await
        .map_err(|err| match err {
            OpenSyncHookError::Bypass(reason) => HookPortError::RecordAppendFailed(reason),
            OpenSyncHookError::Port(port_err) => port_err,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_synchronous_hook_request_inner(
        &self,
        translator: &dyn SynchronousHookTranslator,
        event: &str,
        agent_id: &str,
        session_id: &str,
        runtime_id: &str,
        payload: &Value,
        deadline_ms: Option<u64>,
    ) -> Result<OpenedHookWaiter, OpenSyncHookError> {
        let created_at_ms = now_ms();
        let effective_deadline_ms =
            deadline_ms.map(|ms| ms.clamp(1, MAX_SYNCHRONOUS_HOOK_DEADLINE_MS));
        let request_id = format!("req_{}", Uuid::new_v4().simple());
        let translated = translator
            .translate_request(
                event,
                payload,
                session_id,
                runtime_id,
                &request_id,
                created_at_ms,
                effective_deadline_ms,
            )
            .map_err(|raw| {
                if raw.starts_with("bypassing ") {
                    OpenSyncHookError::Bypass(raw)
                } else {
                    OpenSyncHookError::Port(HookPortError::RecordAppendFailed(raw))
                }
            })?;

        let (method, hook_record, perm_record, acp_params, is_elicitation) = match translated {
            TranslatedHookRequest::Permission {
                hook_record,
                permission_record,
                acp_params,
            } => (
                "session/request_permission",
                hook_record,
                permission_record,
                acp_params,
                false,
            ),
            TranslatedHookRequest::Elicitation {
                hook_record,
                permission_record,
                acp_params,
            } => (
                "elicitation/create",
                hook_record,
                permission_record,
                acp_params,
                true,
            ),
        };

        validate_acp_request(&request_id, method, &acp_params).map_err(OpenSyncHookError::Port)?;

        let item = PendingAcpRequestItem {
            request_id: request_id.clone(),
            method: method.to_string(),
            agent_id: agent_id.to_string(),
            session_id: session_id.to_string(),
            runtime_id: runtime_id.to_string(),
            harness: translator.harness_id().to_string(),
            created_at_ms,
            deadline_at_ms: effective_deadline_ms.map(|ms| created_at_ms.saturating_add(ms)),
            deadline_ms: effective_deadline_ms,
            params: acp_params,
        };
        if !is_elicitation {
            if let Some((option_id, answered_by)) = self
                .evaluate_central_auto_approve_policy(agent_id, &perm_record)
                .await
            {
                let settled_at_ms = now_ms();
                let audit = DecisionAuditRecord {
                    request_id: item.request_id.clone(),
                    session_id: item.session_id.clone(),
                    runtime_id: item.runtime_id.clone(),
                    harness: item.harness.clone(),
                    tool_call_id: perm_record.tool_call_id.clone(),
                    answered_by: answered_by.clone(),
                    outcome_kind: "selected".to_string(),
                    selected_option_id: Some(option_id.clone()),
                    cancel_reason: None,
                    state: DecisionLifecycleState::WriteAuthorized,
                    recorded_at_ms: settled_at_ms,
                    native_evidence: None,
                    reason: None,
                };
                {
                    let io_guard = self.io_lock.lock().unwrap();
                    let _ = append_bounded_jsonl_synced_locked(
                        &self.audit_path,
                        &audit,
                        self.config.max_audit_records_entries,
                        self.config.max_audit_records_bytes,
                    );
                    drop(io_guard);
                }
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(PermissionDecisionOutcome::Selected {
                    option_id: option_id.clone(),
                    answered_by,
                });
                self.publish_settled(AcpRequestSettledEvent {
                    request_id: item.request_id.clone(),
                    agent_id: item.agent_id.clone(),
                    session_id: item.session_id.clone(),
                    runtime_id: item.runtime_id.clone(),
                    state: "answered".to_string(),
                    resolved_by: DecisionResolvedBy::Policy,
                    selected_option_id: Some(option_id),
                    settled_at_ms,
                    native_evidence: None,
                });
                return Ok(OpenedHookWaiter::Permission { item, rx });
            }
        }
        let opened_entry = PendingJournalEntry::Opened {
            item: Box::new(item.clone()),
            permission: Box::new(perm_record.clone()),
            fingerprint: None,
            region_hash: None,
            prompt_kind: None,
        };

        let (target, waiter_out) = if is_elicitation {
            let (tx, rx) = oneshot::channel();
            (
                AnswerBackTarget::ElicitationWaiter(tx),
                OpenedHookWaiter::Elicitation {
                    item: item.clone(),
                    rx,
                },
            )
        } else {
            let (tx, rx) = oneshot::channel();
            (
                AnswerBackTarget::Waiter(tx),
                OpenedHookWaiter::Permission {
                    item: item.clone(),
                    rx,
                },
            )
        };

        self.fire_checkpoint(BrokerCheckpoint::BeforeOpenLock, &request_id);
        let expired_events = {
            let io_guard = self.io_lock.lock().unwrap();
            self.fire_checkpoint(BrokerCheckpoint::AfterOpenLockBeforeWrite, &request_id);
            let expired = self.sweep_expired_under_io_lock(&io_guard);

            {
                let guard = self.state.lock().unwrap();
                if guard.active_obligation_count() >= self.config.max_open_entries {
                    drop(guard);
                    drop(io_guard);
                    for ev in expired {
                        self.publish_settled(ev);
                    }
                    return Err(OpenSyncHookError::Port(HookPortError::DecisionUnavailable(
                        "max open pending decisions reached".into(),
                    )));
                }
            }

            self.append_hook_record_under_io_lock(&io_guard, &hook_record)
                .map_err(OpenSyncHookError::Port)?;
            append_jsonl_synced_locked(&self.pending_path, &opened_entry, MAX_LINE_BYTES)
                .map_err(|e| {
                    OpenSyncHookError::Port(HookPortError::RecordAppendFailed(e.to_string()))
                })?;

            {
                let mut guard = self.state.lock().unwrap();
                guard.open.insert(
                    request_id,
                    ActivePending {
                        item: item.clone(),
                        responder: OneShotPermissionResponder::new(perm_record),
                        native_resolved: None,
                        native_question: None,
                        target,
                    },
                );
            }
            expired
        };

        for ev in expired_events {
            self.publish_settled(ev);
        }
        self.emit_open_event(item);

        Ok(waiter_out)
    }

    /// Open one structured-harness question form (`elicitation/create`) record-first and wait for
    /// its decision (T-465). When `deadline_ms` is `Some`, the broker enforces it (expiry retires
    /// the offer as `expired`/`timeout` and returns [`HookPortError::DecisionTimeout`], never an
    /// answer); when `None`, the offer stays open until answered, retired, or resolved natively in
    /// the TUI. When `native_question` reports that the harness resolved the request natively, the offer
    /// is refused at admission and every later answer admission, exactly as for permissions.
    pub async fn request_elicitation_for_agent(
        &self,
        request: ElicitationRequestRecord,
        native_question: Option<NativeElicitationSignal>,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        let ElicitationRequestRecord {
            hook_record,
            permission_record,
            acp_params,
            agent_id,
        } = request;
        let request_id = permission_record.request_id.clone();
        let created_at_ms = now_ms();
        let effective_deadline_ms = permission_record.deadline_ms.map(|ms| ms.max(1));
        validate_acp_request(&request_id, "elicitation/create", &acp_params)?;

        let item = PendingAcpRequestItem {
            request_id: request_id.clone(),
            method: "elicitation/create".to_string(),
            agent_id,
            session_id: permission_record.session_id.clone(),
            runtime_id: permission_record.runtime_id.clone(),
            harness: permission_record.harness.clone(),
            created_at_ms,
            deadline_at_ms: effective_deadline_ms.map(|ms| created_at_ms.saturating_add(ms)),
            deadline_ms: effective_deadline_ms,
            params: acp_params,
        };
        let opened_entry = PendingJournalEntry::Opened {
            item: Box::new(item.clone()),
            permission: Box::new(permission_record.clone()),
            fingerprint: None,
            region_hash: None,
            prompt_kind: None,
        };
        let (tx, rx) = oneshot::channel();

        self.fire_checkpoint(BrokerCheckpoint::BeforeOpenLock, &request_id);
        let expired_events = {
            let io_guard = self.io_lock.lock().unwrap();
            self.fire_checkpoint(BrokerCheckpoint::AfterOpenLockBeforeWrite, &request_id);
            // Resolved natively before it could open: never becomes actionable.
            if let Some(resolution) = native_question
                .as_ref()
                .and_then(|signal| *signal.lock().unwrap())
            {
                let (reason, _, resolved_by) = native_question_disposition(resolution);
                return Ok(ElicitationDecisionOutcome::Cancelled {
                    reason,
                    answered_by: resolved_by.as_str().to_owned(),
                });
            }
            let expired = self.sweep_expired_under_io_lock(&io_guard);
            {
                let guard = self.state.lock().unwrap();
                if guard.active_obligation_count() >= self.config.max_open_entries {
                    drop(guard);
                    drop(io_guard);
                    for ev in expired {
                        self.publish_settled(ev);
                    }
                    return Err(HookPortError::DecisionUnavailable(
                        "max open pending decisions reached".into(),
                    ));
                }
            }
            self.append_hook_record_under_io_lock(&io_guard, &hook_record)?;
            append_jsonl_synced_locked(&self.pending_path, &opened_entry, MAX_LINE_BYTES)
                .map_err(|e| HookPortError::RecordAppendFailed(e.to_string()))?;
            {
                let mut guard = self.state.lock().unwrap();
                guard.open.insert(
                    request_id.clone(),
                    ActivePending {
                        item: item.clone(),
                        responder: OneShotPermissionResponder::new(permission_record),
                        native_resolved: None,
                        native_question,
                        target: AnswerBackTarget::ElicitationWaiter(tx),
                    },
                );
            }
            expired
        };
        for ev in expired_events {
            self.publish_settled(ev);
        }
        self.emit_open_event(item);

        let outcome = match effective_deadline_ms {
            Some(deadline_ms) => {
                match tokio::time::timeout(Duration::from_millis(deadline_ms), rx).await {
                    Ok(outcome) => outcome,
                    Err(_) => {
                        let _ = self.sweep_expired();
                        let _ = self.dismiss_by_timeout(&request_id);
                        return Err(HookPortError::DecisionTimeout { deadline_ms });
                    }
                }
            }
            None => rx.await,
        };
        outcome.map_err(|_| {
            HookPortError::DecisionUnavailable("decision waiter channel closed".into())
        })
    }

    /// Dismiss all currently open requests for `session_id` because the TUI answered or closed
    /// the turn (`PostToolUse`, `Stop`, `StopFailure`), and signal any in-flight multi-step screen
    /// plans for that session to abort remaining writes immediately. Returns the count dismissed.
    pub fn dismiss_open_for_session(&self, session_id: &str) -> usize {
        let req_ids: Vec<String> = {
            let guard = self.state.lock().unwrap();
            for inflight in guard.in_flight.values() {
                if inflight.item.session_id == session_id || inflight.item.runtime_id == session_id
                {
                    inflight.cancel_plan.cancel();
                }
            }
            guard
                .open
                .iter()
                .filter(|(_, entry)| {
                    entry.item.session_id == session_id || entry.item.runtime_id == session_id
                })
                .map(|(id, _)| id.clone())
                .collect()
        };
        let mut count = 0;
        for id in req_ids {
            if self.dismiss_by_tui(&id) {
                count += 1;
            }
        }
        count
    }

    /// Dismiss an open request because the TUI answered or cleared it first.
    ///
    /// Returns `true` if this call settled the request, or `false` if already settled or if
    /// persistence failed.
    pub fn dismiss_by_tui(&self, request_id: &str) -> bool {
        self.settle_pre_write_cancellation(
            request_id,
            DecisionCancelReason::Dismissed,
            "dismissed",
            DecisionResolvedBy::Tui,
        )
        .is_ok_and(|settled| settled)
    }

    fn check_in_flight_plan_progress(
        &self,
        request_id: &str,
        detected: &DetectedScreenElicitation,
        current_human_seq: Option<u64>,
    ) -> InFlightPlanMatch {
        let progress_slot = {
            let guard = self.state.lock().unwrap();
            guard
                .in_flight
                .get(request_id)
                .map(|inflight| inflight.active_plan_progress.clone())
        };
        let Some(slot) = progress_slot else {
            return InFlightPlanMatch::NotRunning;
        };
        let guard = slot.read().unwrap();
        match guard.as_ref() {
            None => InFlightPlanMatch::NotRunning,
            Some(progress) => {
                if progress.matches(detected, current_human_seq) {
                    InFlightPlanMatch::MatchesOwnedProgress
                } else {
                    InFlightPlanMatch::Drifted
                }
            }
        }
    }

    /// Retire an open request whose adapter can no longer answer it (runtime retired, waiting
    /// task dropped): `state: "dismissed"`, `resolvedBy: "cancelled"`, zero answer writes. A late
    /// Lens reply is refused as already settled.
    pub fn dismiss_by_cancellation(&self, request_id: &str) -> bool {
        self.settle_pre_write_cancellation(
            request_id,
            DecisionCancelReason::Disconnected,
            "dismissed",
            DecisionResolvedBy::Cancelled,
        )
        .is_ok_and(|settled| settled)
    }

    /// The harness resolved `request_id` natively (e.g. answered in its TUI): dismiss its open
    /// offer (`resolvedBy: "tui"`). An offer not yet admitted is refused by its open through the
    /// caller's resolved flag (see [`HookDecisionPort::request_permission_unless_resolved`]),
    /// which the caller sets before this call. Returns `true` when an open offer was settled.
    pub fn dismiss_resolved_natively(&self, request_id: &str) -> bool {
        self.dismiss_by_tui(request_id)
    }

    /// Expire an open request whose advertised deadline elapsed (`state: "expired"`,
    /// `resolvedBy: "timeout"`).
    ///
    /// Returns `true` if this call expired the request, or `false` if already settled.
    pub fn dismiss_by_timeout(&self, request_id: &str) -> bool {
        self.settle_pre_write_cancellation(
            request_id,
            DecisionCancelReason::Timeout,
            "expired",
            DecisionResolvedBy::Timeout,
        )
        .is_ok_and(|settled| settled)
    }

    fn settle_pre_write_cancellation(
        &self,
        request_id: &str,
        reason: DecisionCancelReason,
        state_str: &str,
        resolved_by: DecisionResolvedBy,
    ) -> Result<bool, std::io::Error> {
        let io_guard = self.io_lock.lock().unwrap();
        let res = self.settle_open_pre_write_under_io_lock(
            &io_guard,
            request_id,
            reason,
            state_str,
            resolved_by,
        );
        drop(io_guard);
        match res {
            Ok(Some(event)) => {
                self.publish_settled(event);
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(boxed) => {
                let (err, unknown_event) = *boxed;
                self.publish_settled(unknown_event);
                Err(err)
            }
        }
    }

    fn settle_open_pre_write_under_io_lock(
        &self,
        io_guard: &MutexGuard<'_, ()>,
        request_id: &str,
        reason: DecisionCancelReason,
        state_str: &str,
        resolved_by: DecisionResolvedBy,
    ) -> Result<Option<AcpRequestSettledEvent>, Box<(std::io::Error, AcpRequestSettledEvent)>> {
        let entry = {
            let mut guard = self.state.lock().unwrap();
            if let Some(inflight) = guard.in_flight.get(request_id) {
                inflight.cancel_plan.cancel();
                return Ok(None);
            }
            let Some(entry) = guard.open.remove(request_id) else {
                return Ok(None);
            };
            entry
        };

        let native_question = entry.native_question_resolution();
        let (reason, state_str, resolved_by) = match native_question {
            Some(resolution) => native_question_disposition(resolution),
            None => (reason, state_str, resolved_by),
        };
        let native_evidence = native_question.map(|resolution| resolution.evidence);
        if !entry.responder.retire_before_write() {
            return Ok(None);
        }

        let settled_at_ms = now_ms();
        let outcome = PermissionDecisionOutcome::Cancelled {
            reason,
            answered_by: resolved_by.as_str().to_owned(),
        };
        let mut audit = entry.responder.audit_record(&outcome, settled_at_ms);
        audit.native_evidence = native_evidence;
        let event = AcpRequestSettledEvent {
            request_id: entry.item.request_id.clone(),
            agent_id: entry.item.agent_id.clone(),
            session_id: entry.item.session_id.clone(),
            runtime_id: entry.item.runtime_id.clone(),
            state: state_str.to_string(),
            resolved_by,
            selected_option_id: None,
            settled_at_ms,
            native_evidence,
        };

        match entry.target {
            AnswerBackTarget::Waiter(tx) => {
                let _ = tx.send(outcome);
            }
            AnswerBackTarget::ElicitationWaiter(tx) => {
                let _ = tx.send(ElicitationDecisionOutcome::Cancelled {
                    reason,
                    answered_by: resolved_by.as_str().to_owned(),
                });
            }
            AnswerBackTarget::HeadedScreen { .. }
            | AnswerBackTarget::HeadedScreenElicitation { .. }
            | AnswerBackTarget::Detached { .. } => {}
        }

        let entries = {
            let guard = self.state.lock().unwrap();
            guard.snapshot_journal_entries(Some(&event.request_id), Some(&event))
        };
        if let Err(err) = self.persist_entries_and_audit_under_io_lock(io_guard, &entries, &audit) {
            tracing::warn!(
                target: "nexus::hook_decisions",
                request_id = %event.request_id,
                state = %event.state,
                error = %err,
                "failed to persist pre-write hook decision settlement"
            );
            let mut unknown = event;
            unknown.state = "delivery_unknown".to_string();
            {
                let mut guard = self.state.lock().unwrap();
                guard.record_settled(unknown.clone());
            }
            return Err(Box::new((err, unknown)));
        }

        {
            let mut guard = self.state.lock().unwrap();
            guard.record_settled(event.clone());
        }
        Ok(Some(event))
    }

    /// Apply a Lens reply (`POST /api/v1/sessions/:sessionId/acp-requests/:requestId/respond`).
    pub async fn respond_from_lens(
        &self,
        session_id: &str,
        request_id: &str,
        payload: DecisionReplyPayload,
    ) -> DecisionReplyResult {
        self.respond_from_lens_with_reason(session_id, request_id, payload, None)
            .await
    }

    /// Apply a Lens / PM / policy reply with an optional bounded `reason` rationale recorded on the
    /// audit entry and reply receipt (omitted when absent; backwards-compatible with existing clicks).
    pub async fn respond_from_lens_with_reason(
        &self,
        session_id: &str,
        request_id: &str,
        payload: DecisionReplyPayload,
        reason: Option<String>,
    ) -> DecisionReplyResult {
        let (expected_method, runtime_id, decision_outcome, elicitation_reply, reply_reason) =
            match payload {
                DecisionReplyPayload::Permission {
                    runtime_id,
                    outcome: raw_outcome,
                } => {
                    // Parse standard ACP v1 outcome (`{ outcome: "selected", optionId }` | `{ outcome: "cancelled" }`).
                    let decision_outcome = match raw_outcome.get("outcome").and_then(Value::as_str)
                    {
                        Some("selected") => {
                            let Some(option_id) = raw_outcome
                                .get("optionId")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            else {
                                return DecisionReplyResult::Invalid(
                                    "selected outcome requires non-empty optionId".to_string(),
                                );
                            };
                            PermissionDecisionOutcome::Selected {
                                option_id: option_id.to_string(),
                                answered_by: "lens".to_string(),
                            }
                        }
                        Some("cancelled") => PermissionDecisionOutcome::Cancelled {
                            reason: DecisionCancelReason::Refused,
                            answered_by: "lens".to_string(),
                        },
                        _ => {
                            return DecisionReplyResult::Invalid(
                                "outcome must be 'selected' or 'cancelled'".to_string(),
                            );
                        }
                    };
                    let raw_reason = reason.or_else(|| {
                        raw_outcome
                            .get("reason")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    });
                    (
                        "session/request_permission",
                        runtime_id,
                        decision_outcome,
                        None,
                        sanitize_reply_reason(raw_reason.as_deref()),
                    )
                }
                DecisionReplyPayload::Elicitation {
                    runtime_id,
                    action,
                    content,
                } => {
                    if !matches!(action.as_str(), "accept" | "decline" | "cancel") {
                        return DecisionReplyResult::Invalid(
                            "elicitation action must be 'accept', 'decline', or 'cancel'"
                                .to_string(),
                        );
                    }
                    let decision_outcome = if action == "cancel" {
                        PermissionDecisionOutcome::Cancelled {
                            reason: DecisionCancelReason::Refused,
                            answered_by: "lens".to_string(),
                        }
                    } else {
                        PermissionDecisionOutcome::Selected {
                            option_id: action.clone(),
                            answered_by: "lens".to_string(),
                        }
                    };
                    let elicit_outcome = ElicitationDecisionOutcome::Answered {
                        action,
                        content,
                        answered_by: "lens".to_string(),
                    };
                    (
                        "elicitation/create",
                        runtime_id,
                        decision_outcome,
                        Some(elicit_outcome),
                        sanitize_reply_reason(reason.as_deref()),
                    )
                }
            };

        // Phase 1: Atomically look up & move `open -> in_flight` under `io_lock` -> `state`.
        let (active, plan_cancel, active_plan_progress) = {
            let io_guard = self.io_lock.lock().unwrap();
            enum InitialHookAction {
                Proceed(
                    ActivePending,
                    CancellationToken,
                    Arc<RwLock<Option<ActivePlanProgress>>>,
                ),
                ImmediateReturn(DecisionReplyResult),
                PreWriteRefusal {
                    active: ActivePending,
                    reason: DecisionCancelReason,
                    state_str: &'static str,
                    resolved_by: DecisionResolvedBy,
                    error_code: &'static str,
                    is_detached: bool,
                },
            }

            let action = {
                let mut guard = self.state.lock().unwrap();
                if let Some(prev) = guard.settled.get(request_id) {
                    InitialHookAction::ImmediateReturn(DecisionReplyResult::AlreadySettled(
                        DecisionAlreadySettled {
                            error: "already_settled".to_string(),
                            request_id: prev.request_id.clone(),
                            state: prev.state.clone(),
                            resolved_by: prev.resolved_by.as_str().to_owned(),
                            settled_at_ms: prev.settled_at_ms,
                            native_evidence: prev.native_evidence,
                        },
                    ))
                } else if let Some(inflight) = guard.in_flight.get(request_id) {
                    if let Some(ev) = &inflight.pre_write_cancelled {
                        InitialHookAction::ImmediateReturn(DecisionReplyResult::AlreadySettled(
                            DecisionAlreadySettled {
                                error: "already_settled".to_string(),
                                request_id: ev.request_id.clone(),
                                state: ev.state.clone(),
                                resolved_by: ev.resolved_by.as_str().to_owned(),
                                settled_at_ms: ev.settled_at_ms,
                                native_evidence: ev.native_evidence,
                            },
                        ))
                    } else {
                        InitialHookAction::ImmediateReturn(DecisionReplyResult::AlreadySettled(
                            DecisionAlreadySettled {
                                error: "already_settled".to_string(),
                                request_id: inflight.item.request_id.clone(),
                                state: "delivery_unknown".to_string(),
                                resolved_by: DecisionResolvedBy::Lens.as_str().to_owned(),
                                settled_at_ms: now_ms(),
                                native_evidence: None,
                            },
                        ))
                    }
                } else if let Some(entry) = guard.open.get(request_id) {
                    if entry.item.method != expected_method {
                        InitialHookAction::ImmediateReturn(DecisionReplyResult::Invalid(format!(
                            "reply method '{expected_method}' does not match pending request method '{}'",
                            entry.item.method
                        )))
                    } else if entry.item.session_id != session_id
                        || entry.item.runtime_id != runtime_id
                    {
                        InitialHookAction::ImmediateReturn(DecisionReplyResult::Invalid(
                            "sessionId/runtimeId does not match pending request".to_string(),
                        ))
                    } else if let Some(reason) = match &elicitation_reply {
                        // Refuse form content the offered schema does not allow; the offer stays
                        // open and nothing is written natively.
                        Some(ElicitationDecisionOutcome::Answered {
                            action, content, ..
                        }) => super::elicitation_content::elicitation_content_violation(
                            &entry.item.params,
                            action,
                            content.as_ref(),
                        ),
                        _ => None,
                    } {
                        InitialHookAction::ImmediateReturn(DecisionReplyResult::Invalid(reason))
                    } else if let PermissionDecisionOutcome::Selected { option_id, .. } =
                        &decision_outcome
                    {
                        if !entry.responder.request().has_offered_option(option_id) {
                            InitialHookAction::ImmediateReturn(DecisionReplyResult::Invalid(format!(
                                "optionId '{option_id}' was not offered by request"
                            )))
                        } else {
                            let active = guard.open.remove(request_id).expect("checked above");
                            if active.natively_resolved() {
                                InitialHookAction::PreWriteRefusal {
                                    active,
                                    reason: DecisionCancelReason::Dismissed,
                                    state_str: "dismissed",
                                    resolved_by: DecisionResolvedBy::Tui,
                                    error_code: "already_settled",
                                    is_detached: false,
                                }
                            } else if is_deadline_expired(active.item.deadline_at_ms, now_ms()) {
                                InitialHookAction::PreWriteRefusal {
                                    active,
                                    reason: DecisionCancelReason::Timeout,
                                    state_str: "expired",
                                    resolved_by: DecisionResolvedBy::Timeout,
                                    error_code: "already_settled",
                                    is_detached: false,
                                }
                            } else if matches!(active.target, AnswerBackTarget::Detached { .. }) {
                                InitialHookAction::PreWriteRefusal {
                                    active,
                                    reason: DecisionCancelReason::Disconnected,
                                    state_str: "dismissed",
                                    resolved_by: DecisionResolvedBy::Cancelled,
                                    error_code: "request_detached",
                                    is_detached: true,
                                }
                            } else {
                                let (fingerprint, region_hash, prompt_kind) =
                                    active.fingerprint_region_and_kind();
                                let cancel_plan = CancellationToken::new();
                                let active_plan_progress = Arc::new(RwLock::new(None));
                                guard.in_flight.insert(
                                    request_id.to_string(),
                                    InFlightPending {
                                        item: active.item.clone(),
                                        permission: active.responder.request().clone(),
                                        fingerprint,
                                        region_hash,
                                        prompt_kind,
                                        write_intended: None,
                                        write_admitted: false,
                                        pre_write_cancelled: None,
                                        native_question: active.native_question.clone(),
                                        cancel_plan: cancel_plan.clone(),
                                        active_plan_progress: active_plan_progress.clone(),
                                    },
                                );
                                InitialHookAction::Proceed(active, cancel_plan, active_plan_progress)
                            }
                        }
                    } else {
                        let active = guard.open.remove(request_id).expect("checked above");
                        if active.natively_resolved() {
                            InitialHookAction::PreWriteRefusal {
                                active,
                                reason: DecisionCancelReason::Dismissed,
                                state_str: "dismissed",
                                resolved_by: DecisionResolvedBy::Tui,
                                error_code: "already_settled",
                                is_detached: false,
                            }
                        } else if is_deadline_expired(active.item.deadline_at_ms, now_ms()) {
                            InitialHookAction::PreWriteRefusal {
                                active,
                                reason: DecisionCancelReason::Timeout,
                                state_str: "expired",
                                resolved_by: DecisionResolvedBy::Timeout,
                                error_code: "already_settled",
                                is_detached: false,
                            }
                        } else if matches!(active.target, AnswerBackTarget::Detached { .. }) {
                            InitialHookAction::PreWriteRefusal {
                                active,
                                reason: DecisionCancelReason::Disconnected,
                                state_str: "dismissed",
                                resolved_by: DecisionResolvedBy::Cancelled,
                                error_code: "request_detached",
                                is_detached: true,
                            }
                        } else {
                            let (fingerprint, region_hash, prompt_kind) =
                                active.fingerprint_region_and_kind();
                            let cancel_plan = CancellationToken::new();
                            let active_plan_progress = Arc::new(RwLock::new(None));
                            guard.in_flight.insert(
                                request_id.to_string(),
                                InFlightPending {
                                    item: active.item.clone(),
                                    permission: active.responder.request().clone(),
                                    fingerprint,
                                    region_hash,
                                    prompt_kind,
                                    write_intended: None,
                                    write_admitted: false,
                                    pre_write_cancelled: None,
                                    native_question: active.native_question.clone(),
                                    cancel_plan: cancel_plan.clone(),
                                    active_plan_progress: active_plan_progress.clone(),
                                },
                            );
                            InitialHookAction::Proceed(active, cancel_plan, active_plan_progress)
                        }
                    }
                } else {
                    InitialHookAction::ImmediateReturn(DecisionReplyResult::NotFound)
                }
            };

            match action {
                InitialHookAction::ImmediateReturn(res) => return res,
                InitialHookAction::PreWriteRefusal {
                    active,
                    reason,
                    state_str,
                    resolved_by,
                    error_code,
                    is_detached,
                } => {
                    let (result, broadcast_ev) = self.finish_pre_write_refusal_under_io_lock(
                        &io_guard,
                        active,
                        reason,
                        state_str,
                        resolved_by,
                        error_code,
                        is_detached,
                    );
                    drop(io_guard);
                    if let Some(ev) = broadcast_ev {
                        self.publish_settled(ev);
                    }
                    return result;
                }
                InitialHookAction::Proceed(active, cancel_plan, active_plan_progress) => {
                    (active, cancel_plan, active_plan_progress)
                }
            }
        };

        let is_approve = matches!(
            &decision_outcome,
            PermissionDecisionOutcome::Selected { option_id, .. }
                if option_id == "allow_once" || option_id == "allow_always"
        );

        // Phase 2: Initial best-effort live screen check (and reply-plan validation for headed
        // screen elicitations) outside locks before persisting `WriteIntended`.
        let mut planned_elicitation_steps: Option<Vec<ScreenWriteStep>> = None;
        let mut baseline_human_seq: Option<u64> = None;
        match &active.target {
            AnswerBackTarget::HeadedScreen {
                surface,
                detector,
                prompt_kind,
                fingerprint,
                region_hash,
            } => {
                let before_seq = surface.human_input_seq();
                let current_screen = surface.screen_contents();
                let human_unchanged = human_seq_unchanged(before_seq, surface.human_input_seq());
                baseline_human_seq = before_seq;
                let still_matching = human_unchanged
                    && detector
                        .detect_screen_approval(&current_screen)
                        .is_some_and(|d| {
                            d.prompt_kind == *prompt_kind
                                && d.fingerprint == *fingerprint
                                && d.region_hash == *region_hash
                                && (!is_approve || d.can_approve_directly)
                        });
                if !still_matching {
                    return self.finalize_in_flight_pre_write_refusal(
                        active,
                        DecisionCancelReason::Dismissed,
                        "dismissed",
                        DecisionResolvedBy::Tui,
                        "already_settled",
                    );
                }
            }
            AnswerBackTarget::HeadedScreenElicitation {
                surface,
                detector,
                prompt_kind,
                fingerprint,
                region_hash,
                question_index,
                question_total,
            } => {
                let before_seq = surface.human_input_seq();
                let current_screen = surface.screen_contents();
                let human_unchanged = human_seq_unchanged(before_seq, surface.human_input_seq());
                baseline_human_seq = before_seq;
                let live = if human_unchanged {
                    detector
                        .detect_screen_elicitation(&current_screen)
                        .filter(|d| {
                            d.prompt_kind == *prompt_kind
                                && d.fingerprint == *fingerprint
                                && d.region_hash == *region_hash
                                && d.question_index == *question_index
                                && d.question_total == *question_total
                                && !d.has_saved_answer
                                && d.can_answer_directly
                        })
                } else {
                    None
                };
                let Some(live) = live else {
                    return self.finalize_in_flight_pre_write_refusal(
                        active,
                        DecisionCancelReason::Dismissed,
                        "dismissed",
                        DecisionResolvedBy::Tui,
                        "already_settled",
                    );
                };
                let elicit_outcome = elicitation_reply.clone().unwrap_or_else(|| {
                    ElicitationDecisionOutcome::Cancelled {
                        reason: DecisionCancelReason::Refused,
                        answered_by: "lens".to_string(),
                    }
                });
                match detector.answer_plan_for_elicitation(&live, &elicit_outcome) {
                    Ok(steps) if !steps.is_empty() && steps.len() <= MAX_SCREEN_WRITE_STEPS => {
                        planned_elicitation_steps = Some(steps);
                    }
                    Ok(_) => {
                        return self.restore_in_flight_on_invalid_reply(
                            active,
                            "headed elicitation answer plan was empty or exceeded step bound"
                                .to_string(),
                        );
                    }
                    Err(err) => {
                        return self.restore_in_flight_on_invalid_reply(active, err);
                    }
                }
            }
            AnswerBackTarget::Waiter(_)
            | AnswerBackTarget::ElicitationWaiter(_)
            | AnswerBackTarget::Detached { .. } => {}
        }

        let selected_option_id = match &decision_outcome {
            PermissionDecisionOutcome::Selected { option_id, .. } => Some(option_id.clone()),
            PermissionDecisionOutcome::Cancelled { .. } => None,
        };
        // Cross-layer alignment with Lens (`transport/hook_requests.py`): any reply submitted by
        // Lens (whether `selected` or `cancelled`) attributes `resolvedBy: "lens"` while the audit
        // record preserves `outcome_kind: "cancelled"` / `cancel_reason: Some(Refused)`.
        let resolved_by = DecisionResolvedBy::Lens;

        // Phase 3: Durable `WriteIntended` checkpoint under `io_lock` -> `state`.
        self.fire_checkpoint(
            BrokerCheckpoint::BeforeWriteIntendedLock,
            &active.item.request_id,
        );
        {
            let io_guard = self.io_lock.lock().unwrap();
            // Check whether a concurrent expiry sweep already cancelled this pre-write in-flight entry
            // OR whether `deadline_at_ms` elapsed while waiting for `io_lock`.
            let pre_cancelled = {
                let mut guard = self.state.lock().unwrap();
                guard
                    .in_flight
                    .get(&active.item.request_id)
                    .and_then(|e| e.pre_write_cancelled.clone())
                    .inspect(|_| {
                        guard.in_flight.remove(&active.item.request_id);
                    })
            };
            if let Some(ev) = pre_cancelled {
                drop(io_guard);
                let _ = active.responder.retire_pre_write_refusal();
                notify_waiter_timeout(active.target);
                return DecisionReplyResult::AlreadySettled(DecisionAlreadySettled {
                    error: "already_settled".to_string(),
                    request_id: ev.request_id,
                    state: ev.state,
                    resolved_by: ev.resolved_by.as_str().to_owned(),
                    settled_at_ms: ev.settled_at_ms,
                    native_evidence: ev.native_evidence,
                });
            }

            // Resolved natively after Phase 1 moved it in flight: no remote answer is admitted.
            if active.natively_resolved() {
                let (result, broadcast_ev) = self.finish_pre_write_refusal_under_io_lock(
                    &io_guard,
                    active,
                    DecisionCancelReason::Dismissed,
                    "dismissed",
                    DecisionResolvedBy::Tui,
                    "already_settled",
                    false,
                );
                drop(io_guard);
                if let Some(ev) = broadcast_ev {
                    self.publish_settled(ev);
                }
                return result;
            }

            if is_deadline_expired(active.item.deadline_at_ms, now_ms()) {
                let (result, broadcast_ev) = self.finish_pre_write_refusal_under_io_lock(
                    &io_guard,
                    active,
                    DecisionCancelReason::Timeout,
                    "expired",
                    DecisionResolvedBy::Timeout,
                    "already_settled",
                    false,
                );
                drop(io_guard);
                if let Some(ev) = broadcast_ev {
                    self.publish_settled(ev);
                }
                return result;
            }

            let intended_event = AcpRequestSettledEvent {
                request_id: active.item.request_id.clone(),
                agent_id: active.item.agent_id.clone(),
                session_id: active.item.session_id.clone(),
                runtime_id: active.item.runtime_id.clone(),
                state: "delivery_unknown".to_string(),
                resolved_by,
                selected_option_id: selected_option_id.clone(),
                settled_at_ms: now_ms(),
                native_evidence: None,
            };
            // N1: Persist + fsync `WriteIntended` BEFORE authorizing `responder`. If the pre-write
            // checkpoint fails (zero PTY writes / zero waiter handoffs), restore `active` cleanly
            // from `in_flight` back into `open` under `io_lock` so the original accepted request
            // remains owned, survives concurrent compactions, and stays actionable after recovery.
            if let Err(err) = append_jsonl_synced_locked(
                &self.pending_path,
                &PendingJournalEntry::WriteIntended {
                    event: intended_event.clone(),
                },
                MAX_LINE_BYTES,
            ) {
                let req_id = active.item.request_id.clone();
                {
                    let mut guard = self.state.lock().unwrap();
                    guard.in_flight.remove(&req_id);
                    guard.open.insert(req_id.clone(), active);
                }
                return DecisionReplyResult::PersistenceFailed {
                    request_id: req_id,
                    state: "pending".to_string(),
                    detail: err.to_string(),
                };
            }

            if let Err(err) = active.responder.authorize_single_write(&decision_outcome) {
                let mut guard = self.state.lock().unwrap();
                if let Some(inflight) = guard.in_flight.get_mut(&active.item.request_id) {
                    inflight.write_intended = Some(intended_event);
                }
                return DecisionReplyResult::Invalid(err.to_string());
            }

            // R3: Publish durable `WriteIntended` inside `state.in_flight` BEFORE releasing `io_lock`
            // so EVERY concurrent compaction preserves this crash-honest recovery marker!
            {
                let mut guard = self.state.lock().unwrap();
                if let Some(inflight) = guard.in_flight.get_mut(&active.item.request_id) {
                    inflight.write_intended = Some(intended_event);
                }
            }
        }

        // Phase 4: Final external-write / waiter-handoff admission boundary AFTER `WriteIntended`
        // fsync wait (R2 fix: revalidate deadline + live headed target before ANY PTY write or
        // selected waiter handoff).
        self.fire_checkpoint(
            BrokerCheckpoint::AfterWriteIntendedBeforeExternalWrite,
            &active.item.request_id,
        );

        let live_screen_still_matches = match &active.target {
            AnswerBackTarget::HeadedScreen {
                surface,
                detector,
                prompt_kind,
                fingerprint,
                region_hash,
            } => {
                let before_ok = human_seq_unchanged(baseline_human_seq, surface.human_input_seq());
                let current_screen = surface.screen_contents();
                let after_ok = human_seq_unchanged(baseline_human_seq, surface.human_input_seq());
                before_ok
                    && after_ok
                    && detector
                        .detect_screen_approval(&current_screen)
                        .is_some_and(|d| {
                            d.prompt_kind == *prompt_kind
                                && d.fingerprint == *fingerprint
                                && d.region_hash == *region_hash
                                && (!is_approve || d.can_approve_directly)
                        })
            }
            AnswerBackTarget::HeadedScreenElicitation {
                surface,
                detector,
                prompt_kind,
                fingerprint,
                region_hash,
                question_index,
                question_total,
            } => {
                let before_ok = human_seq_unchanged(baseline_human_seq, surface.human_input_seq());
                let current_screen = surface.screen_contents();
                let after_ok = human_seq_unchanged(baseline_human_seq, surface.human_input_seq());
                before_ok
                    && after_ok
                    && detector
                        .detect_screen_elicitation(&current_screen)
                        .is_some_and(|d| {
                            d.prompt_kind == *prompt_kind
                                && d.fingerprint == *fingerprint
                                && d.region_hash == *region_hash
                                && d.question_index == *question_index
                                && d.question_total == *question_total
                                && !d.has_saved_answer
                                && d.can_answer_directly
                        })
            }
            AnswerBackTarget::Waiter(_)
            | AnswerBackTarget::ElicitationWaiter(_)
            | AnswerBackTarget::Detached { .. } => true,
        };

        enum AdmissionOutcome {
            Admitted,
            AlreadyCancelledBySweep(AcpRequestSettledEvent),
            ExpiredAtBoundary,
            TargetGoneAtBoundary,
        }
        let admission = {
            let mut guard = self.state.lock().unwrap();
            match guard.in_flight.get_mut(&active.item.request_id) {
                Some(inflight) => {
                    if let Some(ev) = inflight.pre_write_cancelled.clone() {
                        guard.in_flight.remove(&active.item.request_id);
                        AdmissionOutcome::AlreadyCancelledBySweep(ev)
                    } else if is_deadline_expired(active.item.deadline_at_ms, now_ms()) {
                        AdmissionOutcome::ExpiredAtBoundary
                    } else if inflight.cancel_plan.is_cancelled()
                        || !live_screen_still_matches
                        || active.natively_resolved()
                    {
                        AdmissionOutcome::TargetGoneAtBoundary
                    } else {
                        inflight.write_admitted = true;
                        AdmissionOutcome::Admitted
                    }
                }
                None => AdmissionOutcome::ExpiredAtBoundary,
            }
        };

        match admission {
            AdmissionOutcome::AlreadyCancelledBySweep(ev) => {
                let _ = active.responder.retire_pre_write_refusal();
                notify_waiter_timeout(active.target);
                return DecisionReplyResult::AlreadySettled(DecisionAlreadySettled {
                    error: "already_settled".to_string(),
                    request_id: ev.request_id,
                    state: ev.state,
                    resolved_by: ev.resolved_by.as_str().to_owned(),
                    settled_at_ms: ev.settled_at_ms,
                    native_evidence: ev.native_evidence,
                });
            }
            AdmissionOutcome::ExpiredAtBoundary => {
                return self.finalize_in_flight_pre_write_refusal(
                    active,
                    DecisionCancelReason::Timeout,
                    "expired",
                    DecisionResolvedBy::Timeout,
                    "already_settled",
                );
            }
            AdmissionOutcome::TargetGoneAtBoundary => {
                return self.finalize_in_flight_pre_write_refusal(
                    active,
                    DecisionCancelReason::Dismissed,
                    "dismissed",
                    DecisionResolvedBy::Tui,
                    "already_settled",
                );
            }
            AdmissionOutcome::Admitted => {}
        }

        // Phase 5: Execute the single external write / waiter handoff outside locks.
        // Note: `active.item.request_id` remains in `state.in_flight` with `write_intended = Some(...)`,
        // so any concurrent compaction preserves its `WriteIntended` recovery record on disk.
        let mut delivery_failed = false;
        match active.target {
            AnswerBackTarget::HeadedScreen {
                surface,
                detector,
                prompt_kind,
                ..
            } => {
                let bytes = detector.answer_bytes_for_decision(&prompt_kind, &decision_outcome);
                if prompt_kind == "generic_needs_you" && bytes.is_empty() {
                    // Generic "⚑ N needs you" attention cards intentionally send zero PTY
                    // keystrokes; dismissing in Lens settles cleanly without mutating the terminal.
                    active.responder.confirm_local_write();
                } else if bytes.is_empty() || surface.write_terminal_bytes(&bytes).is_err() {
                    active.responder.mark_delivery_unknown();
                    delivery_failed = true;
                } else {
                    active.responder.confirm_local_write();
                }
            }
            AnswerBackTarget::HeadedScreenElicitation {
                surface,
                detector,
                prompt_kind,
                fingerprint,
                region_hash,
                question_index,
                question_total,
            } => {
                let steps = planned_elicitation_steps.unwrap_or_default();
                let ctx = ScreenWritePlanContext {
                    surface: surface.as_ref(),
                    detector: detector.as_ref(),
                    prompt_kind: &prompt_kind,
                    fingerprint: &fingerprint,
                    initial_region_hash: &region_hash,
                    question_index,
                    question_total,
                    baseline_human_seq,
                    deadline_at_ms: active.item.deadline_at_ms,
                    cancel: &plan_cancel,
                    active_plan_progress: active_plan_progress.as_ref(),
                };
                let executed_ok = if steps.is_empty() || steps.len() > MAX_SCREEN_WRITE_STEPS {
                    false
                } else {
                    execute_screen_write_plan(&steps, &ctx).await
                };
                if executed_ok {
                    active.responder.confirm_local_write();
                } else {
                    active.responder.mark_delivery_unknown();
                    delivery_failed = true;
                }
            }
            AnswerBackTarget::Waiter(tx) => {
                if tx.send(decision_outcome.clone()).is_err() {
                    active.responder.mark_delivery_unknown();
                    delivery_failed = true;
                }
                // R3: Do NOT promote oneshot handoff to `ResponseWrittenLocally`. Downstream
                // transport owner confirms native flush; audit truthfully records `WriteAuthorized`.
            }
            AnswerBackTarget::ElicitationWaiter(tx) => {
                let elicit_out =
                    elicitation_reply.unwrap_or_else(|| ElicitationDecisionOutcome::Cancelled {
                        reason: DecisionCancelReason::Refused,
                        answered_by: "lens".to_string(),
                    });
                if tx.send(elicit_out).is_err() {
                    active.responder.mark_delivery_unknown();
                    delivery_failed = true;
                }
                // R3: Oneshot handoff stays `WriteAuthorized` (distinct from native local flush).
            }
            AnswerBackTarget::Detached { .. } => {
                unreachable!("Detached target already refused before write authorization");
            }
        }

        let settled_at_ms = now_ms();
        let mut audit = active
            .responder
            .audit_record(&decision_outcome, settled_at_ms);
        audit.reason = reply_reason.clone();
        let state_str = if delivery_failed || audit.state == DecisionLifecycleState::DeliveryUnknown
        {
            "delivery_unknown"
        } else {
            "settled"
        };
        let event = AcpRequestSettledEvent {
            request_id: active.item.request_id.clone(),
            agent_id: active.item.agent_id.clone(),
            session_id: active.item.session_id.clone(),
            runtime_id: active.item.runtime_id.clone(),
            state: state_str.to_string(),
            resolved_by,
            selected_option_id: selected_option_id.clone(),
            settled_at_ms,
            native_evidence: None,
        };

        // Phase 6: Final settlement & compaction atomically under `io_lock` -> `state`.
        self.fire_checkpoint(
            BrokerCheckpoint::BeforeFinalSettlementLock,
            &event.request_id,
        );
        let (result, broadcast_event) = {
            let io_guard = self.io_lock.lock().unwrap();
            let entries = {
                let guard = self.state.lock().unwrap();
                guard.snapshot_journal_entries(Some(&event.request_id), Some(&event))
            };
            match self.persist_entries_and_audit_under_io_lock(&io_guard, &entries, &audit) {
                Ok(()) => {
                    {
                        let mut guard = self.state.lock().unwrap();
                        guard.in_flight.remove(&event.request_id);
                        guard.record_settled(event.clone());
                    }
                    (
                        DecisionReplyResult::Settled(DecisionReplyOk {
                            request_id: event.request_id.clone(),
                            state: event.state.clone(),
                            resolved_by: event.resolved_by.as_str().to_owned(),
                            selected_option_id,
                            settled_at_ms,
                            reason: reply_reason,
                        }),
                        event,
                    )
                }
                Err(err) => {
                    // Post-write persistence failed: preserve crash-honest uncertainty
                    // (`delivery_unknown`) in memory & broadcast; disk still retains `WriteIntended`.
                    active.responder.mark_delivery_unknown();
                    let mut unknown_event = event;
                    unknown_event.state = "delivery_unknown".to_string();
                    {
                        let mut guard = self.state.lock().unwrap();
                        guard.in_flight.remove(&unknown_event.request_id);
                        guard.record_settled(unknown_event.clone());
                    }
                    (
                        DecisionReplyResult::PersistenceFailed {
                            request_id: unknown_event.request_id.clone(),
                            state: unknown_event.state.clone(),
                            detail: err.to_string(),
                        },
                        unknown_event,
                    )
                }
            }
        };

        self.publish_settled(broadcast_event);
        result
    }

    fn restore_in_flight_on_invalid_reply(
        &self,
        active: ActivePending,
        detail: String,
    ) -> DecisionReplyResult {
        let io_guard = self.io_lock.lock().unwrap();
        let req_id = active.item.request_id.clone();
        let already_cancelled = {
            let mut guard = self.state.lock().unwrap();
            if let Some(ev) = guard
                .in_flight
                .get(&req_id)
                .and_then(|e| e.pre_write_cancelled.clone())
            {
                guard.in_flight.remove(&req_id);
                let _ = active.responder.retire_pre_write_refusal();
                Some(ev)
            } else {
                guard.in_flight.remove(&req_id);
                guard.open.insert(req_id, active);
                None
            }
        };
        drop(io_guard);
        if let Some(ev) = already_cancelled {
            return DecisionReplyResult::AlreadySettled(DecisionAlreadySettled {
                error: "already_settled".to_string(),
                request_id: ev.request_id,
                state: ev.state,
                resolved_by: ev.resolved_by.as_str().to_owned(),
                settled_at_ms: ev.settled_at_ms,
                native_evidence: ev.native_evidence,
            });
        }
        DecisionReplyResult::Invalid(detail)
    }

    fn finalize_in_flight_pre_write_refusal(
        &self,
        active: ActivePending,
        reason: DecisionCancelReason,
        state_str: &str,
        resolved_by: DecisionResolvedBy,
        error_code: &str,
    ) -> DecisionReplyResult {
        let io_guard = self.io_lock.lock().unwrap();
        let already_cancelled = {
            let mut guard = self.state.lock().unwrap();
            guard
                .in_flight
                .get(&active.item.request_id)
                .and_then(|e| e.pre_write_cancelled.clone())
                .inspect(|_| {
                    guard.in_flight.remove(&active.item.request_id);
                })
        };
        if let Some(ev) = already_cancelled {
            drop(io_guard);
            let _ = active.responder.retire_pre_write_refusal();
            notify_waiter_timeout(active.target);
            return DecisionReplyResult::AlreadySettled(DecisionAlreadySettled {
                error: "already_settled".to_string(),
                request_id: ev.request_id,
                state: ev.state,
                resolved_by: ev.resolved_by.as_str().to_owned(),
                settled_at_ms: ev.settled_at_ms,
                native_evidence: ev.native_evidence,
            });
        }

        let (result, broadcast_ev) = self.finish_pre_write_refusal_under_io_lock(
            &io_guard,
            active,
            reason,
            state_str,
            resolved_by,
            error_code,
            false,
        );
        drop(io_guard);
        if let Some(ev) = broadcast_ev {
            self.publish_settled(ev);
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_pre_write_refusal_under_io_lock(
        &self,
        io_guard: &MutexGuard<'_, ()>,
        active: ActivePending,
        reason: DecisionCancelReason,
        state_str: &str,
        resolved_by: DecisionResolvedBy,
        error_code: &str,
        is_detached: bool,
    ) -> (DecisionReplyResult, Option<AcpRequestSettledEvent>) {
        let native_question = active.native_question_resolution();
        let (reason, state_str, resolved_by) = match native_question {
            Some(resolution) => native_question_disposition(resolution),
            None => (reason, state_str, resolved_by),
        };
        let native_evidence = native_question.map(|resolution| resolution.evidence);
        let _ = active.responder.retire_pre_write_refusal();
        let settled_at_ms = now_ms();
        let cancel_outcome = PermissionDecisionOutcome::Cancelled {
            reason,
            answered_by: resolved_by.as_str().to_owned(),
        };
        let mut audit = active
            .responder
            .audit_record(&cancel_outcome, settled_at_ms);
        audit.native_evidence = native_evidence;
        let event = AcpRequestSettledEvent {
            request_id: active.item.request_id.clone(),
            agent_id: active.item.agent_id.clone(),
            session_id: active.item.session_id.clone(),
            runtime_id: active.item.runtime_id.clone(),
            state: state_str.to_string(),
            resolved_by,
            selected_option_id: None,
            settled_at_ms,
            native_evidence,
        };
        match active.target {
            AnswerBackTarget::Waiter(tx) => {
                let _ = tx.send(cancel_outcome);
            }
            AnswerBackTarget::ElicitationWaiter(tx) => {
                let _ = tx.send(ElicitationDecisionOutcome::Cancelled {
                    reason,
                    answered_by: resolved_by.as_str().to_owned(),
                });
            }
            AnswerBackTarget::HeadedScreen { .. }
            | AnswerBackTarget::HeadedScreenElicitation { .. }
            | AnswerBackTarget::Detached { .. } => {}
        }

        let entries = {
            let guard = self.state.lock().unwrap();
            guard.snapshot_journal_entries(Some(&event.request_id), Some(&event))
        };
        if let Err(err) = self.persist_entries_and_audit_under_io_lock(io_guard, &entries, &audit) {
            let mut unknown = event;
            unknown.state = "delivery_unknown".to_string();
            {
                let mut guard = self.state.lock().unwrap();
                guard.in_flight.remove(&unknown.request_id);
                guard.record_settled(unknown.clone());
            }
            return (
                DecisionReplyResult::PersistenceFailed {
                    request_id: unknown.request_id.clone(),
                    state: unknown.state.clone(),
                    detail: err.to_string(),
                },
                Some(unknown),
            );
        }

        {
            let mut guard = self.state.lock().unwrap();
            guard.in_flight.remove(&event.request_id);
            guard.record_settled(event.clone());
        }
        let conflict = DecisionAlreadySettled {
            error: error_code.to_string(),
            request_id: event.request_id.clone(),
            state: event.state.clone(),
            resolved_by: event.resolved_by.as_str().to_owned(),
            settled_at_ms: event.settled_at_ms,
            native_evidence: event.native_evidence,
        };
        let res = if is_detached {
            DecisionReplyResult::Detached(conflict)
        } else {
            DecisionReplyResult::AlreadySettled(conflict)
        };
        (res, Some(event))
    }

    fn persist_entries_and_audit_under_io_lock(
        &self,
        _io_guard: &MutexGuard<'_, ()>,
        entries: &[PendingJournalEntry],
        audit: &DecisionAuditRecord,
    ) -> std::io::Result<()> {
        // Persist bounded audit record FIRST so any strict byte-cap or disk error leaves
        // `pending_decisions.jsonl` untouched (retaining `WriteIntended` on post-write failure).
        append_bounded_jsonl_synced_locked(
            &self.audit_path,
            audit,
            self.config.max_audit_records_entries,
            self.config.max_audit_records_bytes,
        )?;
        write_jsonl_entries_atomic(&self.pending_path, entries)
    }

    fn append_hook_record_under_io_lock(
        &self,
        _io_guard: &MutexGuard<'_, ()>,
        record: &HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        let occurrence_id = record.occurrence_id.clone();
        append_bounded_jsonl_synced_locked(
            &self.records_path,
            record,
            self.config.max_hook_records_entries,
            self.config.max_hook_records_bytes,
        )
        .map_err(|e| HookPortError::RecordAppendFailed(e.to_string()))?;
        let sequence = self.record_seq.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(RecordReceipt {
            sequence,
            occurrence_id,
        })
    }
}

fn validate_acp_request(
    request_id: &str,
    method: &str,
    acp_params: &Value,
) -> Result<(), HookPortError> {
    let acp_envelope = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": acp_params,
    });
    let raw_envelope = serde_json::to_string(&acp_envelope)
        .map_err(|e| HookPortError::RecordAppendFailed(e.to_string()))?;
    AcpMessage::parse(1, &raw_envelope)
        .map_err(|e| HookPortError::RecordAppendFailed(format!("invalid ACP v1 params: {e}")))?;
    Ok(())
}

struct ScreenWritePlanContext<'a> {
    surface: &'a dyn HeadedScreenSurface,
    detector: &'a dyn ScreenApprovalDetector,
    prompt_kind: &'a str,
    fingerprint: &'a str,
    initial_region_hash: &'a str,
    question_index: usize,
    question_total: usize,
    baseline_human_seq: Option<u64>,
    deadline_at_ms: Option<u64>,
    cancel: &'a CancellationToken,
    active_plan_progress: &'a RwLock<Option<ActivePlanProgress>>,
}

impl ScreenWritePlanContext<'_> {
    fn human_input_unchanged(&self) -> bool {
        human_seq_unchanged(self.baseline_human_seq, self.surface.human_input_seq())
    }

    fn progress(
        &self,
        from_fence: Option<ScreenElicitationFence>,
        to_fence: ScreenElicitationFence,
    ) -> ActivePlanProgress {
        ActivePlanProgress {
            prompt_kind: self.prompt_kind.to_string(),
            fingerprint: self.fingerprint.to_string(),
            initial_region_hash: self.initial_region_hash.to_string(),
            question_index: self.question_index,
            question_total: self.question_total,
            baseline_human_seq: self.baseline_human_seq,
            from_fence,
            to_fence,
        }
    }
}

struct ActivePlanProgressGuard<'a> {
    slot: &'a RwLock<Option<ActivePlanProgress>>,
}

impl<'a> ActivePlanProgressGuard<'a> {
    fn new(slot: &'a RwLock<Option<ActivePlanProgress>>) -> Self {
        Self { slot }
    }

    fn set(&self, progress: ActivePlanProgress) {
        *self.slot.write().unwrap() = Some(progress);
    }
}

impl Drop for ActivePlanProgressGuard<'_> {
    fn drop(&mut self) {
        *self.slot.write().unwrap() = None;
    }
}

async fn execute_screen_write_plan(
    steps: &[ScreenWriteStep],
    ctx: &ScreenWritePlanContext<'_>,
) -> bool {
    let progress_guard = ActivePlanProgressGuard::new(ctx.active_plan_progress);
    let mut last_confirmed_fence: Option<ScreenElicitationFence> = None;

    for (idx, step) in steps.iter().enumerate() {
        if ctx.cancel.is_cancelled()
            || is_deadline_expired(ctx.deadline_at_ms, now_ms())
            || !ctx.human_input_unchanged()
        {
            return false;
        }
        match step {
            ScreenWriteStep::WriteBytes {
                bytes,
                expected_before,
            } => {
                if bytes.is_empty() || !ctx.human_input_unchanged() {
                    return false;
                }
                let screen = ctx.surface.screen_contents();
                let verified = ctx
                    .detector
                    .detect_screen_elicitation(&screen)
                    .is_some_and(|d| {
                        expected_before.matches(
                            &d,
                            ctx.prompt_kind,
                            ctx.fingerprint,
                            ctx.question_index,
                            ctx.question_total,
                            ctx.initial_region_hash,
                        )
                    });
                if !verified
                    || !ctx.human_input_unchanged()
                    || ctx.cancel.is_cancelled()
                    || is_deadline_expired(ctx.deadline_at_ms, now_ms())
                {
                    return false;
                }
                // Publish expected transition window BEFORE writing so any concurrent tracker
                // poll immediately recognizes our owned transition without a race window.
                let next_expected = match steps.get(idx + 1) {
                    Some(ScreenWriteStep::WaitForState { expected, .. }) => Some(expected.clone()),
                    _ => None,
                };
                match next_expected {
                    Some(to_fence) => {
                        progress_guard.set(ctx.progress(Some(expected_before.clone()), to_fence));
                    }
                    None => {
                        progress_guard.set(ctx.progress(None, expected_before.clone()));
                    }
                }
                last_confirmed_fence = Some(expected_before.clone());
                if ctx.surface.write_terminal_bytes(bytes).is_err() {
                    return false;
                }
            }
            ScreenWriteStep::PauseMs(ms) => {
                if let Some(steady) = &last_confirmed_fence {
                    progress_guard.set(ctx.progress(None, steady.clone()));
                }
                let bounded = (*ms).min(MAX_STEP_PAUSE_MS);
                if bounded > 0 {
                    let wait_ms = match ctx.deadline_at_ms {
                        Some(d) => {
                            let remaining_deadline_ms = d.saturating_sub(now_ms());
                            if remaining_deadline_ms == 0 {
                                return false;
                            }
                            bounded.min(remaining_deadline_ms)
                        }
                        None => bounded,
                    };
                    tokio::select! {
                        biased;
                        _ = ctx.cancel.cancelled() => return false,
                        _ = tokio::time::sleep(Duration::from_millis(wait_ms)) => {}
                    }
                    if ctx.cancel.is_cancelled()
                        || is_deadline_expired(ctx.deadline_at_ms, now_ms())
                        || !ctx.human_input_unchanged()
                    {
                        return false;
                    }
                }
            }
            ScreenWriteStep::WaitForState {
                expected,
                timeout_ms,
            } => {
                progress_guard.set(ctx.progress(last_confirmed_fence.clone(), expected.clone()));
                let bounded_timeout = (*timeout_ms).clamp(1, MAX_STATE_WAIT_MS);
                let step_deadline =
                    tokio::time::Instant::now() + Duration::from_millis(bounded_timeout);
                let mut reached = false;
                loop {
                    if ctx.cancel.is_cancelled()
                        || is_deadline_expired(ctx.deadline_at_ms, now_ms())
                        || !ctx.human_input_unchanged()
                    {
                        return false;
                    }
                    let screen = ctx.surface.screen_contents();
                    if !ctx.human_input_unchanged() {
                        return false;
                    }
                    if let Some(d) = ctx.detector.detect_screen_elicitation(&screen) {
                        if expected.matches(
                            &d,
                            ctx.prompt_kind,
                            ctx.fingerprint,
                            ctx.question_index,
                            ctx.question_total,
                            ctx.initial_region_hash,
                        ) {
                            reached = true;
                            break;
                        }
                        // Definitive target replacement (a different prompt/question now owns
                        // the terminal) or saved answer appeared: abort immediately without
                        // waiting out the timeout.
                        if d.prompt_kind != ctx.prompt_kind
                            || d.fingerprint != ctx.fingerprint
                            || d.question_index != ctx.question_index
                            || d.question_total != ctx.question_total
                            || d.has_saved_answer
                        {
                            return false;
                        }
                    }
                    let now = tokio::time::Instant::now();
                    if now >= step_deadline {
                        break;
                    }
                    let mut sleep_for = step_deadline
                        .saturating_duration_since(now)
                        .min(Duration::from_millis(STATE_WAIT_POLL_INTERVAL_MS));
                    if let Some(d) = ctx.deadline_at_ms {
                        let remaining_req_ms = d.saturating_sub(now_ms());
                        if remaining_req_ms == 0 {
                            return false;
                        }
                        sleep_for = sleep_for.min(Duration::from_millis(remaining_req_ms));
                    }
                    tokio::select! {
                        biased;
                        _ = ctx.cancel.cancelled() => return false,
                        _ = tokio::time::sleep(sleep_for) => {}
                    }
                }
                if !reached {
                    return false;
                }
                last_confirmed_fence = Some(expected.clone());
                progress_guard.set(ctx.progress(None, expected.clone()));
            }
        }
    }
    true
}

fn notify_waiter_timeout(target: AnswerBackTarget) {
    match target {
        AnswerBackTarget::Waiter(tx) => {
            let _ = tx.send(PermissionDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Timeout,
                answered_by: "timeout".to_string(),
            });
        }
        AnswerBackTarget::ElicitationWaiter(tx) => {
            let _ = tx.send(ElicitationDecisionOutcome::Cancelled {
                reason: DecisionCancelReason::Timeout,
                answered_by: "timeout".to_string(),
            });
        }
        AnswerBackTarget::HeadedScreen { .. }
        | AnswerBackTarget::HeadedScreenElicitation { .. }
        | AnswerBackTarget::Detached { .. } => {}
    }
}

async fn wait_for_client_disconnect<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R) {
    loop {
        match reader.fill_buf().await {
            Ok([]) => return,
            Ok(buf) => {
                let len = buf.len();
                reader.consume(len);
            }
            Err(_) => return,
        }
    }
}

#[async_trait]
impl HookRecordPort for HookDecisionBroker {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError> {
        let permit = self
            .record_io_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| HookPortError::RecordAppendFailed("hook record persistence closed".into()))?;
        let broker = self
            .self_weak
            .upgrade()
            .ok_or_else(|| {
                HookPortError::RecordAppendFailed("hook decision broker dropped".into())
            })?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let io_guard = broker.io_lock.lock().unwrap();
            broker.append_hook_record_under_io_lock(&io_guard, &record)
        })
        .await
        .map_err(|err| {
            HookPortError::RecordAppendFailed(format!(
                "hook record persistence task failed: {err}"
            ))
        })?
    }
}

#[async_trait]
impl HookDecisionPort for HookDecisionBroker {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        let agent_id = request.runtime_id.clone();
        self.request_permission_for_agent(&agent_id, request, None)
            .await
    }

    async fn request_permission_unless_resolved(
        &self,
        request: PermissionRequestRecord,
        resolved: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        let agent_id = request.runtime_id.clone();
        self.request_permission_for_agent(&agent_id, request, Some(resolved))
            .await
    }

    fn dismiss_answered_elsewhere(&self, request_id: &str) -> bool {
        self.dismiss_resolved_natively(request_id)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.dismiss_by_cancellation(request_id)
    }
}

struct BrokerHeadedRequestStream {
    rx: broadcast::Receiver<BroadcastWireEvent>,
}

fn to_headed_pending_request(
    item: PendingAcpRequestItem,
) -> super::headed_acp::HeadedPendingRequest {
    super::headed_acp::HeadedPendingRequest {
        request_id: item.request_id,
        method: item.method,
        session_id: item.session_id,
        runtime_id: item.runtime_id,
        params: item.params,
    }
}

#[async_trait]
impl super::headed_acp::HeadedRequestStream for BrokerHeadedRequestStream {
    async fn recv(
        &mut self,
    ) -> Result<super::headed_acp::HeadedRequestEvent, super::headed_acp::HeadedRequestStreamError>
    {
        match self.rx.recv().await {
            Ok(BroadcastWireEvent::Open { item, .. }) => Ok(
                super::headed_acp::HeadedRequestEvent::Opened(to_headed_pending_request(item)),
            ),
            Ok(BroadcastWireEvent::Settled { event, .. }) => {
                Ok(super::headed_acp::HeadedRequestEvent::Settled {
                    request_id: event.request_id,
                    session_id: event.session_id,
                    state: event.state,
                    resolved_by: event.resolved_by.as_str().to_owned(),
                })
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {
                Err(super::headed_acp::HeadedRequestStreamError::Lagged)
            }
            Err(broadcast::error::RecvError::Closed) => {
                Err(super::headed_acp::HeadedRequestStreamError::Closed)
            }
        }
    }
}

#[async_trait]
impl super::headed_acp::HeadedRequestPort for HookDecisionBroker {
    fn subscribe(
        &self,
        session_id: &str,
    ) -> (
        Vec<super::headed_acp::HeadedPendingRequest>,
        Box<dyn super::headed_acp::HeadedRequestStream>,
    ) {
        // Subscribe BEFORE snapshotting so no request opened in between can be missed.
        let rx = self.events_tx.subscribe();
        let initial = self
            .open_pending_for_session(session_id)
            .into_iter()
            .map(to_headed_pending_request)
            .collect();
        (initial, Box::new(BrokerHeadedRequestStream { rx }))
    }

    async fn respond(
        &self,
        session_id: &str,
        request_id: &str,
        reply: super::headed_acp::HeadedRequestReply,
    ) -> super::headed_acp::HeadedRequestReplyOutcome {
        let payload = match reply {
            super::headed_acp::HeadedRequestReply::Permission {
                runtime_id,
                outcome,
            } => DecisionReplyPayload::Permission {
                runtime_id,
                outcome,
            },
            super::headed_acp::HeadedRequestReply::Elicitation {
                runtime_id,
                action,
                content,
            } => DecisionReplyPayload::Elicitation {
                runtime_id,
                action,
                content,
            },
        };
        match self
            .respond_from_lens(session_id, request_id, payload)
            .await
        {
            DecisionReplyResult::Settled(_)
            | DecisionReplyResult::AlreadySettled(_)
            | DecisionReplyResult::NotFound => {
                super::headed_acp::HeadedRequestReplyOutcome::SettledOrGone
            }
            DecisionReplyResult::Invalid(message) => {
                super::headed_acp::HeadedRequestReplyOutcome::Invalid(message)
            }
            DecisionReplyResult::Detached(settled) => {
                super::headed_acp::HeadedRequestReplyOutcome::Failed(format!(
                    "request detached: {}",
                    settled.state
                ))
            }
            DecisionReplyResult::PersistenceFailed { detail, .. } => {
                super::headed_acp::HeadedRequestReplyOutcome::Failed(detail)
            }
        }
    }
}

/// [`HookDecisionPort`] bound to one Nexus agent id (T-473).
///
/// The Gateway matches pending offers to a session subscriber by `agentId`; the generic trait
/// impl only knows the runtime id. Structured adapters that run under a resolved agent (e.g. a
/// headed vendor app-server) receive this port so their offers carry the same agent identity as
/// the headed screen approvals.
pub struct AgentDecisionPort {
    broker: Arc<HookDecisionBroker>,
    agent_id: String,
}

impl AgentDecisionPort {
    pub fn new(broker: Arc<HookDecisionBroker>, agent_id: impl Into<String>) -> Self {
        AgentDecisionPort {
            broker,
            agent_id: agent_id.into(),
        }
    }
}

#[async_trait]
impl ElicitationBrokerPort for HookDecisionBroker {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.request_elicitation_for_agent(request, None).await
    }

    async fn request_elicitation_unless_resolved(
        &self,
        request: ElicitationRequestRecord,
        resolved: NativeElicitationSignal,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.request_elicitation_for_agent(request, Some(resolved))
            .await
    }

    fn settle_native_elicitation(&self, request_id: &str) -> bool {
        self.settle_pre_write_cancellation(
            request_id,
            DecisionCancelReason::Dismissed,
            "dismissed",
            DecisionResolvedBy::Native,
        )
        .is_ok_and(|settled| settled)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.dismiss_by_cancellation(request_id)
    }
}

#[async_trait]
impl HookDecisionPort for AgentDecisionPort {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.broker
            .request_permission_for_agent(&self.agent_id, request, None)
            .await
    }

    async fn request_permission_unless_resolved(
        &self,
        request: PermissionRequestRecord,
        resolved: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.broker
            .request_permission_for_agent(&self.agent_id, request, Some(resolved))
            .await
    }

    fn dismiss_answered_elsewhere(&self, request_id: &str) -> bool {
        self.broker.dismiss_resolved_natively(request_id)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.broker.dismiss_by_cancellation(request_id)
    }

    async fn request_elicitation(
        &self,
        mut request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        if request.agent_id.is_empty() {
            request.agent_id = self.agent_id.clone();
        }
        self.broker.request_elicitation_for_agent(request, None).await
    }
}

/// Static allowlist of Nexus bus MCP tools auto-allowed for daemon-owned headless ACP sessions.
///
/// The general bus tool includes destructive DLQ operations and is deliberately excluded.
pub(crate) const NEXUS_BUS_MCP_AUTO_ALLOW_TOOLS: &[&str] = &[
    "dm", "post", "reply", "publish", "members", "rename", "threads", "history", "read", "search",
    "inbox",
];

fn raw_input_string_field<'a>(
    map: &'a serde_json::Map<String, Value>,
    keys: &[&str],
) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| map.get(*key).and_then(Value::as_str))
}

fn nexus_bus_tool_from_title(title: &str) -> Option<&str> {
    let trimmed = title.trim();
    for prefix in [
        "mcp__nexus_bus__",
        "mcp__nexus-bus__",
        "nexus-bus:",
        "nexus-bus/",
        "mcp__nexus_hub__",
        "mcp__nexus-hub__",
        "nexus-hub:",
        "nexus-hub/",
    ] {
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            let tool = rest.split_whitespace().next().unwrap_or("");
            if NEXUS_BUS_MCP_AUTO_ALLOW_TOOLS.contains(&tool) {
                return Some(tool);
            }
        }
    }
    None
}

fn nexus_bus_mcp_auto_allow_option_id(request: &PermissionRequestRecord) -> Option<String> {
    if request.tool_call_id.starts_with("interaction_") {
        return None;
    }
    let matched_raw_input = request
        .raw_input
        .as_ref()
        .and_then(Value::as_object)
        .is_some_and(|map| {
            let Some(server) = raw_input_string_field(map, &["ServerName", "serverName", "server_name"])
            else {
                return false;
            };
            let is_nexus_server = server == nexus_common::MCP_HUB_ENTRY_NAME
                || server == "nexus-hub"
                || server.starts_with("nexus-hub-");
            if !is_nexus_server {
                return false;
            }
            let Some(tool) = raw_input_string_field(map, &["ToolName", "toolName", "tool_name"])
            else {
                return false;
            };
            NEXUS_BUS_MCP_AUTO_ALLOW_TOOLS.contains(&tool)
        });
    let matched_title = !matched_raw_input
        && request
            .tool_title
            .as_deref()
            .and_then(nexus_bus_tool_from_title)
            .is_some();
    if !matched_raw_input && !matched_title {
        return None;
    }
    request
        .options
        .iter()
        .find(|opt| opt.kind == PermissionOptionKindSpec::AllowOnce)
        .map(|opt| opt.option_id.clone())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum AgySettingsPermissionDecision {
    None,
    Allow(String),
    Deny,
}

fn agy_permission_settings_decision(
    state_dir: Option<&Path>,
    request: &PermissionRequestRecord,
) -> AgySettingsPermissionDecision {
    if request.harness != "agy"
        || request.tool_call_id.starts_with("interaction_")
        || request.tool_call_id.starts_with("agy-needs-you-")
    {
        return AgySettingsPermissionDecision::None;
    }
    let Some(allow_once) = request
        .options
        .iter()
        .find(|opt| opt.kind == PermissionOptionKindSpec::AllowOnce)
        .map(|opt| opt.option_id.clone())
    else {
        return AgySettingsPermissionDecision::None;
    };
    let Some(map) = request.raw_input.as_ref().and_then(Value::as_object) else {
        return AgySettingsPermissionDecision::None;
    };

    let mut allow_rules: Vec<String> = Vec::new();
    let mut deny_rules: Vec<String> = Vec::new();
    let mut collect_from_settings = |path: &Path| {
        let Ok(raw) = std::fs::read_to_string(path) else {
            return;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            return;
        };
        if let Some(perms) = val.get("permissions").and_then(Value::as_object) {
            if let Some(arr) = perms.get("allow").and_then(Value::as_array) {
                for item in arr {
                    if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        allow_rules.push(s.to_string());
                    }
                }
            }
            if let Some(arr) = perms.get("deny").and_then(Value::as_array) {
                for item in arr {
                    if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        deny_rules.push(s.to_string());
                    }
                }
            }
        }
    };

    if let Some(dir) = state_dir {
        let bridge_settings =
            nexus_harness_antigravity::native::bridge::AntigravityNativeBridgePaths::new(
                dir,
                &nexus_contracts::SessionId(request.runtime_id.clone()),
            )
            .settings_path;
        collect_from_settings(&bridge_settings);
    }
    if let Some(user_settings) =
        nexus_harness_antigravity::native::bridge::default_user_settings_path()
    {
        collect_from_settings(&user_settings);
    }
    if allow_rules.is_empty() && deny_rules.is_empty() {
        return AgySettingsPermissionDecision::None;
    }

    let matches_mcp_rule = |rule: &str, server: &str, tool: &str| -> bool {
        let Some(inner) = rule
            .strip_prefix("mcp(")
            .and_then(|s| s.strip_suffix(')'))
            .map(str::trim)
        else {
            return false;
        };
        let Some((rule_server, rule_tool)) = inner.split_once('/') else {
            return false;
        };
        let server_matches = rule_server == server
            || (server == nexus_common::MCP_HUB_ENTRY_NAME
                && rule_server.starts_with("nx-")
                && rule_server.ends_with("_nexus-bus"));
        if !server_matches {
            return false;
        }
        rule_tool == "*" || rule_tool == tool
    };

    let is_simple_single_command = |cmd: &str| -> bool {
        let trimmed = cmd.trim();
        !trimmed.is_empty()
            && !trimmed.contains('\n')
            && !trimmed.contains('\r')
            && !trimmed.contains(';')
            && !trimmed.contains('|')
            && !trimmed.contains('&')
            && !trimmed.contains('`')
            && !trimmed.contains("$(")
            && !trimmed.contains('>')
            && !trimmed.contains('<')
    };

    let matches_command_rule = |rule: &str, cmd: &str| -> bool {
        let Some(prefix) = rule
            .strip_prefix("command(")
            .and_then(|s| s.strip_suffix(')'))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return false;
        };
        if !is_simple_single_command(cmd) {
            return false;
        }
        let trimmed = cmd.trim();
        trimmed == prefix
            || trimmed
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with(char::is_whitespace))
    };

    if let (Some(server), Some(tool)) = (
        raw_input_string_field(map, &["ServerName", "serverName", "server_name"]),
        raw_input_string_field(map, &["ToolName", "toolName", "tool_name"]),
    ) {
        if deny_rules.iter().any(|r| matches_mcp_rule(r, server, tool)) {
            return AgySettingsPermissionDecision::Deny;
        }
        if allow_rules.iter().any(|r| matches_mcp_rule(r, server, tool)) {
            return AgySettingsPermissionDecision::Allow(allow_once);
        }
        return AgySettingsPermissionDecision::None;
    }

    if let Some(cmd) =
        raw_input_string_field(map, &["CommandLine", "commandLine", "command", "cmd"])
    {
        if deny_rules.iter().any(|r| matches_command_rule(r, cmd)) {
            return AgySettingsPermissionDecision::Deny;
        }
        if allow_rules.iter().any(|r| matches_command_rule(r, cmd)) {
            return AgySettingsPermissionDecision::Allow(allow_once);
        }
    }

    AgySettingsPermissionDecision::None
}

/// [`HookDecisionPort`] for daemon-owned headless ACP runtimes (T-663 / T-771 / T-1178).
///
/// Auto-allows Nexus's own static `nexus-bus` MCP bus tools and (for `agy`) explicit
/// `permissions.allow` rules from the agent's headed bridge/user `settings.json` (with
/// `permissions.deny` always taking fail-closed precedence and shell-chained commands never
/// auto-allowed). Every other request delegates directly to [`AgentDecisionPort`] ->
/// [`HookDecisionBroker`].
pub struct HeadlessAcpDecisionPort {
    inner: AgentDecisionPort,
}

impl HeadlessAcpDecisionPort {
    pub fn new(broker: Arc<HookDecisionBroker>, agent_id: impl Into<String>) -> Self {
        Self {
            inner: AgentDecisionPort::new(broker, agent_id),
        }
    }
}

#[async_trait]
impl HookDecisionPort for HeadlessAcpDecisionPort {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.inner.request_permission(request).await
    }

    async fn request_permission_unless_resolved(
        &self,
        request: PermissionRequestRecord,
        resolved: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        self.inner
            .request_permission_unless_resolved(request, resolved)
            .await
    }

    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        self.inner.request_elicitation(request).await
    }

    fn dismiss_answered_elsewhere(&self, request_id: &str) -> bool {
        self.inner.dismiss_answered_elsewhere(request_id)
    }

    fn retire_offer(&self, request_id: &str) -> bool {
        self.inner.retire_offer(request_id)
    }
}

fn select_auto_approve_option_id(request: &PermissionRequestRecord) -> Option<String> {
    // Explicit "allow for session" signal for Codex when offered, avoiding repeated per-call
    // elicitations on the same Codex session.
    if request.harness == "codex" {
        if let Some(session_opt) = request
            .options
            .iter()
            .find(|opt| opt.option_id == "allow_session")
            .map(|opt| opt.option_id.clone())
        {
            return Some(session_opt);
        }
    }
    request
        .options
        .iter()
        .find(|opt| opt.kind == PermissionOptionKindSpec::AllowOnce)
        .map(|opt| opt.option_id.clone())
}

impl HookDecisionBroker {
    /// Evaluate central auto-approve policy for ALL brokered permission paths (headed + headless):
    /// 1. Built-in `nexus-bus` MCP tools (by `rawInput` or unambiguous `tool_title` when `rawInput` is absent).
    /// 2. `agy` explicit `permissions.allow` rules (with `permissions.deny` fail-closed).
    /// 3. Operator-configured `ApprovalMode::SkipAll` for non-question permission requests.
    /// 4. Central per-agent `autoApprovePermissions` toggle (default ON in production, live-togglable
    ///    by operator only; never auto-approves `interaction_*` questions or `ApprovalMode::Ask`).
    async fn evaluate_central_auto_approve_policy(
        &self,
        agent_id: &str,
        request: &PermissionRequestRecord,
    ) -> Option<(String, String)> {
        if request.tool_call_id.starts_with("agy-needs-you-") {
            return None;
        }
        let state_dir = self.records_path.parent().and_then(Path::parent);
        let agy_settings_decision = agy_permission_settings_decision(state_dir, request);
        if agy_settings_decision == AgySettingsPermissionDecision::Deny {
            return None;
        }
        if let Some(option_id) = nexus_bus_mcp_auto_allow_option_id(request) {
            return Some((option_id, "policy:nexus-bus-mcp".to_string()));
        }
        if let AgySettingsPermissionDecision::Allow(option_id) = agy_settings_decision {
            return Some((option_id, "policy:agy-settings".to_string()));
        }
        if !request.tool_call_id.starts_with("interaction_") {
            let mode = self.approval_mode_for_agent(agent_id).await;
            if mode == Some(nexus_contracts::ApprovalMode::SkipAll) {
                if let Some(option_id) = select_auto_approve_option_id(request) {
                    return Some((option_id, "policy:operator-skip-all".to_string()));
                }
            }
            if mode != Some(nexus_contracts::ApprovalMode::Ask)
                && self.auto_approve_enabled_for_agent(agent_id).await
            {
                if let Some(option_id) = select_auto_approve_option_id(request) {
                    return Some((option_id, "policy:auto-approve".to_string()));
                }
            }
        }
        None
    }

    /// Open one waiter-backed `session/request_permission` offer attributed to `agent_id` and wait
    /// for its decision (fail-closed: timeout and closed waiters are errors, never an allow).
    pub async fn request_permission_for_agent(
        &self,
        agent_id: &str,
        request: PermissionRequestRecord,
        resolved_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        if let Some((option_id, answered_by)) = self
            .evaluate_central_auto_approve_policy(agent_id, &request)
            .await
        {
            self.publish_settled(AcpRequestSettledEvent {
                request_id: request.request_id.clone(),
                agent_id: agent_id.to_string(),
                session_id: request.session_id.clone(),
                runtime_id: request.runtime_id.clone(),
                state: "answered".to_string(),
                resolved_by: DecisionResolvedBy::Lens,
                selected_option_id: Some(option_id.clone()),
                settled_at_ms: now_ms(),
                native_evidence: None,
            });
            return Ok(PermissionDecisionOutcome::Selected {
                option_id,
                answered_by,
            });
        }
        let created_at_ms = now_ms();
        let effective_deadline_ms = request.deadline_ms.map(|ms| ms.max(1));
        let options: Vec<Value> = request
            .options
            .iter()
            .map(|opt| {
                let kind = match opt.kind {
                    PermissionOptionKindSpec::AllowOnce => "allow_once",
                    PermissionOptionKindSpec::AllowAlways => "allow_always",
                    PermissionOptionKindSpec::RejectOnce => "reject_once",
                    PermissionOptionKindSpec::RejectAlways => "reject_always",
                    PermissionOptionKindSpec::Other => "allow_once",
                };
                json!({
                    "optionId": opt.option_id,
                    "name": opt.name,
                    "kind": kind,
                })
            })
            .collect();
        let mut params = json!({
            "sessionId": request.session_id,
            "toolCall": {
                "toolCallId": request.tool_call_id,
                "title": request.tool_title.clone().unwrap_or_else(|| "Permission required".to_string()),
                "kind": "other",
                "status": "pending",
            },
            "options": options,
        });
        // Standard ACP `toolCall.rawInput`: the adapter's bounded native request details, so the
        // operator can inspect exactly what an allow grants (T-473).
        if let Some(raw_input) = request.raw_input.clone() {
            params["toolCall"]["rawInput"] = raw_input;
        }
        let item = PendingAcpRequestItem {
            request_id: request.request_id.clone(),
            method: "session/request_permission".to_string(),
            agent_id: agent_id.to_string(),
            session_id: request.session_id.clone(),
            runtime_id: request.runtime_id.clone(),
            harness: request.harness.clone(),
            created_at_ms,
            deadline_at_ms: effective_deadline_ms.map(|ms| created_at_ms.saturating_add(ms)),
            deadline_ms: effective_deadline_ms,
            params,
        };
        let opened_entry = PendingJournalEntry::Opened {
            item: Box::new(item.clone()),
            permission: Box::new(request.clone()),
            fingerprint: None,
            region_hash: None,
            prompt_kind: None,
        };

        let (tx, rx) = oneshot::channel();
        self.fire_checkpoint(BrokerCheckpoint::BeforeOpenLock, &request.request_id);
        let expired_events = {
            let io_guard = self.io_lock.lock().unwrap();
            self.fire_checkpoint(
                BrokerCheckpoint::AfterOpenLockBeforeWrite,
                &request.request_id,
            );
            // Resolved natively before it could open: never becomes actionable (T-473). Checked
            // under `io_lock`; the resolver sets the flag before taking `io_lock` to dismiss, so
            // every interleaving ends refused here or dismissed after insertion.
            if resolved_flag
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::SeqCst))
            {
                return Ok(PermissionDecisionOutcome::Cancelled {
                    reason: DecisionCancelReason::Dismissed,
                    answered_by: "tui".to_string(),
                });
            }
            let expired = self.sweep_expired_under_io_lock(&io_guard);

            {
                let guard = self.state.lock().unwrap();
                if guard.active_obligation_count() >= self.config.max_open_entries {
                    drop(guard);
                    drop(io_guard);
                    for ev in expired {
                        self.publish_settled(ev);
                    }
                    return Err(HookPortError::DecisionUnavailable(
                        "max open pending decisions reached".into(),
                    ));
                }
            }

            append_jsonl_synced_locked(&self.pending_path, &opened_entry, MAX_LINE_BYTES)
                .map_err(|e| HookPortError::RecordAppendFailed(e.to_string()))?;

            {
                let mut guard = self.state.lock().unwrap();
                guard.open.insert(
                    request.request_id.clone(),
                    ActivePending {
                        item: item.clone(),
                        responder: OneShotPermissionResponder::new(request.clone()),
                        target: AnswerBackTarget::Waiter(tx),
                        native_resolved: resolved_flag.clone(),
                        native_question: None,
                    },
                );
            }
            expired
        };

        for ev in expired_events {
            self.publish_settled(ev);
        }
        self.emit_open_event(item);

        match effective_deadline_ms {
            Some(ms) => {
                let deadline = Duration::from_millis(ms);
                match tokio::time::timeout(deadline, rx).await {
                    Ok(Ok(outcome)) => Ok(outcome),
                    Ok(Err(_)) => Err(HookPortError::DecisionUnavailable(
                        "decision waiter channel closed".into(),
                    )),
                    Err(_) => {
                        let _ = self.sweep_expired();
                        let _ = self.dismiss_by_timeout(&request.request_id);
                        Err(HookPortError::DecisionTimeout { deadline_ms: ms })
                    }
                }
            }
            None => match rx.await {
                Ok(outcome) => Ok(outcome),
                Err(_) => Err(HookPortError::DecisionUnavailable(
                    "decision waiter channel closed".into(),
                )),
            },
        }
    }
}

struct ActiveScreenPrompt {
    method: &'static str,
    prompt_kind: String,
    fingerprint: String,
    region_hash: String,
    request_id: String,
}

/// Stateful per-runtime tracker that polls a headed terminal screen via a harness-supplied
/// [`ScreenApprovalDetector`], deduplicates identical waiting approval/elicitation prompt
/// incarnations, rebinds verified restored requests on restart, opens new requests record-first,
/// enforces expiry sweeps, and dismisses when cleared or modified in the terminal.
pub struct ScreenApprovalTracker {
    broker: Arc<HookDecisionBroker>,
    agent_id: String,
    session_id: String,
    runtime_id: String,
    surface: Arc<dyn HeadedScreenSurface>,
    detector: Arc<dyn ScreenApprovalDetector>,
    deadline_ms: Option<u64>,
    cwd: Option<String>,
    active: Option<ActiveScreenPrompt>,
}

impl ScreenApprovalTracker {
    pub fn new(
        broker: Arc<HookDecisionBroker>,
        agent_id: String,
        session_id: String,
        runtime_id: String,
        surface: Arc<dyn HeadedScreenSurface>,
        detector: Arc<dyn ScreenApprovalDetector>,
    ) -> Self {
        Self {
            broker,
            agent_id,
            session_id,
            runtime_id,
            surface,
            detector,
            deadline_ms: None,
            cwd: None,
            active: None,
        }
    }

    /// Attach the session working directory so emitted ACP `toolCall.rawInput.cwd` is populated
    /// for policy/PM evaluation (`T-538`) while `HarnessHookRecord` remains strictly body-free.
    pub fn with_cwd(mut self, cwd: Option<String>) -> Self {
        self.cwd = cwd.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        self
    }

    /// Override the advertised/enforced deadline budget for prompts opened by this tracker.
    pub fn with_deadline_ms(mut self, deadline_ms: u64) -> Self {
        self.deadline_ms = Some(deadline_ms.max(1));
        self
    }

    /// Explicitly set or clear the advertised/enforced deadline budget for prompts opened by this tracker.
    pub fn with_optional_deadline_ms(mut self, deadline_ms: Option<u64>) -> Self {
        self.deadline_ms = deadline_ms.map(|ms| ms.max(1));
        self
    }

    /// Inspect the current screen once: sweep expired requests, dedupe unchanged incarnations,
    /// rebind verified restored requests, open new approvals or elicitations, or dismiss cleared
    /// or terminal-edited ones.
    pub async fn poll_once(&mut self) {
        self.broker.sweep_expired();
        let screen = self.surface.screen_contents();

        // 1. Check live approval chrome first.
        if let Some(detected) = self.detector.detect_screen_approval(&screen) {
            if !detected.can_approve_directly {
                self.dismiss_active_and_detached();
                return;
            }
            if let Some(active) = &self.active {
                if active.method == "session/request_permission"
                    && active.prompt_kind == detected.prompt_kind
                    && active.fingerprint == detected.fingerprint
                    && active.region_hash == detected.region_hash
                {
                    return;
                }
                let old = self.active.take().unwrap();
                let _ = self.broker.dismiss_by_tui(&old.request_id);
            }

            if let Some(rebound_id) = self.broker.try_reattach_headed_screen(
                &self.session_id,
                &self.runtime_id,
                &detected,
                self.surface.clone(),
                self.detector.clone(),
            ) {
                self.active = Some(ActiveScreenPrompt {
                    method: "session/request_permission",
                    prompt_kind: detected.prompt_kind,
                    fingerprint: detected.fingerprint,
                    region_hash: detected.region_hash,
                    request_id: rebound_id,
                });
                return;
            }

            match self
                .broker
                .open_headed_screen_approval_with_cwd(
                    &self.agent_id,
                    &self.session_id,
                    &self.runtime_id,
                    &detected,
                    self.surface.clone(),
                    self.detector.clone(),
                    self.deadline_ms,
                    self.cwd.as_deref(),
                )
                .await
            {
                Ok(item) => {
                    self.active = Some(ActiveScreenPrompt {
                        method: "session/request_permission",
                        prompt_kind: detected.prompt_kind,
                        fingerprint: detected.fingerprint,
                        region_hash: detected.region_hash,
                        request_id: item.request_id,
                    });
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::hook_decisions",
                        session = %self.session_id,
                        error = %error,
                        "failed to open headed approval request (record-first failed closed)"
                    );
                }
            }
            return;
        }

        // 2. Check live interactive elicitation/question chrome next.
        if let Some(detected) = self.detector.detect_screen_elicitation(&screen) {
            let current_human_seq = self.surface.human_input_seq();
            if !detected.can_answer_directly {
                if let Some(active) = &self.active {
                    if active.method == "elicitation/create"
                        && self.broker.check_in_flight_plan_progress(
                            &active.request_id,
                            &detected,
                            current_human_seq,
                        ) == InFlightPlanMatch::MatchesOwnedProgress
                    {
                        return;
                    }
                }
                self.dismiss_active_and_detached();
                return;
            }
            if let Some(active) = &self.active {
                if active.method == "elicitation/create"
                    && active.prompt_kind == detected.prompt_kind
                    && active.fingerprint == detected.fingerprint
                    && active.region_hash == detected.region_hash
                {
                    if self.broker.check_in_flight_plan_progress(
                        &active.request_id,
                        &detected,
                        current_human_seq,
                    ) == InFlightPlanMatch::Drifted
                    {
                        let old = self.active.take().unwrap();
                        let _ = self.broker.dismiss_by_tui(&old.request_id);
                        return;
                    }
                    return;
                }
                let old = self.active.take().unwrap();
                let _ = self.broker.dismiss_by_tui(&old.request_id);
            }

            if let Some(rebound_id) = self.broker.try_reattach_headed_screen_elicitation(
                &self.session_id,
                &self.runtime_id,
                &detected,
                self.surface.clone(),
                self.detector.clone(),
            ) {
                self.active = Some(ActiveScreenPrompt {
                    method: "elicitation/create",
                    prompt_kind: detected.prompt_kind,
                    fingerprint: detected.fingerprint,
                    region_hash: detected.region_hash,
                    request_id: rebound_id,
                });
                return;
            }

            match self
                .broker
                .open_headed_screen_elicitation(
                    &self.agent_id,
                    &self.session_id,
                    &self.runtime_id,
                    &detected,
                    self.surface.clone(),
                    self.detector.clone(),
                    self.deadline_ms,
                )
                .await
            {
                Ok(item) => {
                    self.active = Some(ActiveScreenPrompt {
                        method: "elicitation/create",
                        prompt_kind: detected.prompt_kind,
                        fingerprint: detected.fingerprint,
                        region_hash: detected.region_hash,
                        request_id: item.request_id,
                    });
                }
                Err(error) => {
                    tracing::warn!(
                        target: "nexus::hook_decisions",
                        session = %self.session_id,
                        error = %error,
                        "failed to open headed elicitation request (record-first failed closed)"
                    );
                }
            }
            return;
        }

        // 3. Neither approval nor elicitation is active -> dismiss any tracked or detached prompt.
        self.dismiss_active_and_detached();
    }

    fn dismiss_active_and_detached(&mut self) {
        if let Some(old) = self.active.take() {
            let _ = self.broker.dismiss_by_tui(&old.request_id);
        }
        let _ = self.broker.dismiss_detached_headed_for_runtime(
            self.detector.harness_id(),
            &self.session_id,
            &self.runtime_id,
        );
    }

    /// Explicitly dismiss any active prompt (e.g., when `PostToolUse` or `Stop` arrives in `hooks.jsonl`).
    pub fn notify_tui_progress(&mut self) {
        if let Some(old) = self.active.take() {
            let _ = self.broker.dismiss_by_tui(&old.request_id);
        }
    }
}

/// Handle owning the authenticated local socket or pipe listener for the hook decision broker.
pub struct HookDecisionServerHandle {
    endpoint: HookDecisionEndpoint,
    manifest_path: PathBuf,
    shutdown: CancellationToken,
    shutdown_grace: Duration,
    task: Option<JoinHandle<()>>,
}

impl HookDecisionServerHandle {
    pub fn endpoint(&self) -> &HookDecisionEndpoint {
        &self.endpoint
    }

    /// Cancel listener + all client connections and await bounded teardown.
    pub async fn shutdown(self) {
        let budget = self.shutdown_grace.saturating_add(Duration::from_secs(1));
        self.shutdown_with_budget(budget).await;
    }

    /// Bounded hook-decision server shutdown sharing the daemon's global shutdown deadline.
    pub async fn shutdown_with_budget(mut self, max_budget: Duration) {
        self.shutdown.cancel();
        if let Some(mut task) = self.task.take() {
            let budget = self
                .shutdown_grace
                .saturating_add(Duration::from_secs(1))
                .min(max_budget);
            if budget.is_zero() || tokio::time::timeout(budget, &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        cleanup_service_address(&self.endpoint.socket_path);
        let _ = std::fs::remove_file(&self.manifest_path);
    }
}

impl Drop for HookDecisionServerHandle {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
        cleanup_service_address(&self.endpoint.socket_path);
        let _ = std::fs::remove_file(&self.manifest_path);
    }
}

/// Service address for one listener. Kept as a pure platform contract so every CI host checks both
/// shapes: Unix uses a socket file next to the manifest, Windows a local named pipe. A pipe name is
/// machine-wide, so it is unique per listener and clients always learn it from the manifest.
#[doc(hidden)]
pub fn service_address(dir: &Path, windows: bool) -> PathBuf {
    if windows {
        return PathBuf::from(format!(
            r"\\.\pipe\nexus-hook-decisions-{}",
            Uuid::new_v4().simple()
        ));
    }
    dir.join(SOCKET_FILE)
}

#[cfg(unix)]
fn cleanup_service_address(path: &Path) {
    let _ = std::fs::remove_file(path);
}

/// A named pipe disappears with its last server handle; there is no file to remove.
#[cfg(not(unix))]
fn cleanup_service_address(_path: &Path) {}

#[cfg(unix)]
struct ServiceListener(UnixListener);

#[cfg(unix)]
impl ServiceListener {
    fn bind(address: &Path) -> std::io::Result<Self> {
        use std::os::unix::fs::PermissionsExt as _;
        cleanup_service_address(address);
        let listener = UnixListener::bind(address)?;
        std::fs::set_permissions(address, std::fs::Permissions::from_mode(0o600))?;
        Ok(Self(listener))
    }

    async fn accept(&mut self) -> std::io::Result<tokio::net::UnixStream> {
        self.0.accept().await.map(|(stream, _)| stream)
    }
}

/// Byte-mode local pipe restricted to the current user SID: remote clients are rejected, and each
/// request must carry the manifest token.
#[cfg(windows)]
struct ServiceListener {
    name: String,
    /// The instance the next client connects to. `None` only after a failed create.
    waiting: Option<NamedPipeServer>,
}

#[cfg(windows)]
impl ServiceListener {
    fn bind(address: &Path) -> std::io::Result<Self> {
        let name = address.to_string_lossy().into_owned();
        let first = crate::daemon::win_pipe_security::create_owner_only_pipe(&name, true)?;
        Ok(Self {
            name,
            waiting: Some(first),
        })
    }

    fn next_instance(&self) -> std::io::Result<NamedPipeServer> {
        crate::daemon::win_pipe_security::create_owner_only_pipe(&self.name, false)
    }

    /// Cancel-safe: the waiting instance stays in `self` until a client is connected.
    async fn accept(&mut self) -> std::io::Result<NamedPipeServer> {
        if self.waiting.is_none() {
            self.waiting = Some(self.next_instance()?);
        }
        if let Some(server) = self.waiting.as_ref() {
            if let Err(error) = server.connect().await {
                // The client left before the connection completed. Replace only this instance.
                self.waiting = self.next_instance().ok();
                return Err(error);
            }
        }
        // Create the next instance before handing this one over, so the name never disappears.
        let next = self.next_instance().ok();
        std::mem::replace(&mut self.waiting, next)
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotConnected))
    }
}

/// Bind the daemon-owned authenticated local service and publish its address under
/// `<state_dir>/hook-decisions/`.
pub fn spawn_hook_decision_server(
    broker: Arc<HookDecisionBroker>,
    state_dir: &Path,
) -> std::io::Result<HookDecisionServerHandle> {
    spawn_hook_decision_server_with_config(broker, state_dir, HookDecisionServerConfig::default())
}

/// Bind the daemon-owned authenticated local service with explicit I/O & shutdown bounds.
pub fn spawn_hook_decision_server_with_config(
    broker: Arc<HookDecisionBroker>,
    state_dir: &Path,
    config: HookDecisionServerConfig,
) -> std::io::Result<HookDecisionServerHandle> {
    let dir = state_dir.join(HOOK_DECISIONS_DIR);
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }

    let socket_path = service_address(&dir, cfg!(windows));
    let mut listener = ServiceListener::bind(&socket_path)?;

    let endpoint = HookDecisionEndpoint {
        version: 1,
        socket_path: socket_path.clone(),
        token: Uuid::new_v4().to_string(),
        stream_incarnation: broker.stream_incarnation().to_string(),
    };
    let manifest_path = dir.join(ENDPOINT_MANIFEST_FILE);
    let body = serde_json::to_string_pretty(&endpoint)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    std::fs::write(&manifest_path, format!("{body}\n"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&manifest_path, std::fs::Permissions::from_mode(0o600))?;
    }

    let shutdown = CancellationToken::new();
    let token = endpoint.token.clone();
    let sd = shutdown.clone();
    let max_conns = config.max_connections.max(1);
    let sweep_period = config.expiry_sweep_interval.max(Duration::from_millis(10));
    let task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        let mut sweep_tick = tokio::time::interval(sweep_period);
        sweep_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let accepted = tokio::select! {
                _ = sd.cancelled() => break,
                _ = sweep_tick.tick() => {
                    broker.sweep_expired();
                    continue;
                }
                _ = conns.join_next(), if !conns.is_empty() => continue,
                res = listener.accept(), if conns.len() < max_conns => res,
            };
            let stream = match accepted {
                Ok(stream) => stream,
                #[cfg(not(windows))]
                Err(_) => break,
                // One failed pipe instance must not end the service: requests would then wait
                // forever for an answer nobody can give.
                #[cfg(windows)]
                Err(error) => {
                    tracing::warn!(%error, "hook decision pipe accept failed; retrying");
                    tokio::select! {
                        _ = sd.cancelled() => break,
                        _ = tokio::time::sleep(PIPE_ACCEPT_RETRY_DELAY) => {}
                    }
                    continue;
                }
            };
            let broker = broker.clone();
            let token = token.clone();
            let conn_sd = sd.clone();
            conns.spawn(async move {
                if let Err(error) = serve_client(stream, broker, token, conn_sd, config).await {
                    tracing::warn!(%error, "hook decision client connection failed");
                }
            });
        }
        let drain = async { while conns.join_next().await.is_some() {} };
        if tokio::time::timeout(config.shutdown_grace, drain)
            .await
            .is_err()
        {
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        }
    });

    Ok(HookDecisionServerHandle {
        endpoint,
        manifest_path,
        shutdown,
        shutdown_grace: config.shutdown_grace,
        task: Some(task),
    })
}

enum BoundedLineRead {
    Line(String),
    Eof,
    TooLarge,
    Cancelled,
    TimedOut,
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
    shutdown: &CancellationToken,
    timeout: Duration,
) -> std::io::Result<BoundedLineRead> {
    let mut buf = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(BoundedLineRead::TimedOut);
        }
        let available = tokio::select! {
            _ = shutdown.cancelled() => return Ok(BoundedLineRead::Cancelled),
            res = tokio::time::timeout(remaining, reader.fill_buf()) => match res {
                Ok(Ok(bytes)) => bytes,
                Ok(Err(err)) => return Err(err),
                Err(_) => return Ok(BoundedLineRead::TimedOut),
            }
        };
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(BoundedLineRead::Eof);
            }
            let s = String::from_utf8(buf)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            return Ok(BoundedLineRead::Line(s));
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            let take = nl_pos + 1;
            if buf.len().saturating_add(take) > max_bytes {
                reader.consume(take);
                return Ok(BoundedLineRead::TooLarge);
            }
            buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            let s = String::from_utf8(buf)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            return Ok(BoundedLineRead::Line(s));
        }
        let avail_len = available.len();
        if buf.len().saturating_add(avail_len) > max_bytes {
            reader.consume(avail_len);
            return Ok(BoundedLineRead::TooLarge);
        }
        buf.extend_from_slice(available);
        reader.consume(avail_len);
    }
}

fn build_snapshot_envelope(broker: &HookDecisionBroker, session_filter: Option<&str>) -> Value {
    let items = match session_filter {
        Some(sid) => broker.open_pending_for_session(sid),
        None => broker.open_pending_all(),
    };
    let (snap_agent, snap_session, snap_runtime) = items.first().map_or_else(
        || {
            let fallback = session_filter.unwrap_or_default().to_string();
            (String::new(), fallback.clone(), fallback)
        },
        |i| {
            (
                i.agent_id.clone(),
                i.session_id.clone(),
                i.runtime_id.clone(),
            )
        },
    );
    json!({
        "t": "acp.requests.snapshot",
        "agentId": snap_agent,
        "sessionId": snap_session,
        "runtimeId": snap_runtime,
        "streamIncarnation": broker.stream_incarnation(),
        "seq": 0,
        "items": items,
    })
}

async fn serve_client<S>(
    stream: S,
    broker: Arc<HookDecisionBroker>,
    expected_token: String,
    shutdown: CancellationToken,
    config: HookDecisionServerConfig,
) -> std::io::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + 'static,
{
    let (read_half, mut write_half) = tokio::io::split(stream);
    let mut reader = BufReader::with_capacity(8192, read_half);
    let line = match read_bounded_line(
        &mut reader,
        config.max_line_bytes,
        &shutdown,
        config.read_timeout,
    )
    .await?
    {
        BoundedLineRead::Line(line) => line,
        BoundedLineRead::TooLarge => {
            let _ = write_line_bounded(
                &mut write_half,
                &json!({"error": "line_too_large"}),
                &shutdown,
                config.write_timeout,
            )
            .await;
            return Ok(());
        }
        BoundedLineRead::Eof | BoundedLineRead::Cancelled | BoundedLineRead::TimedOut => {
            return Ok(());
        }
    };

    let req: Value = match serde_json::from_str(&line) {
        Ok(v) => v,
        Err(_) => {
            let _ = write_line_bounded(
                &mut write_half,
                &json!({"error": "invalid_json"}),
                &shutdown,
                config.write_timeout,
            )
            .await;
            return Ok(());
        }
    };
    if req.get("token").and_then(Value::as_str) != Some(expected_token.as_str()) {
        let _ = write_line_bounded(
            &mut write_half,
            &json!({"error": "unauthorized"}),
            &shutdown,
            config.write_timeout,
        )
        .await;
        return Ok(());
    }

    match req.get("op").and_then(Value::as_str) {
        Some("subscribe") => {
            let session_filter = req
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::to_string);
            let mut rx = broker.events_tx.subscribe();
            let snapshot = build_snapshot_envelope(&broker, session_filter.as_deref());
            write_line_bounded(&mut write_half, &snapshot, &shutdown, config.write_timeout).await?;

            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    ev = rx.recv() => {
                        match ev {
                            Ok(BroadcastWireEvent::Open { seq, item }) => {
                                if session_filter.as_deref().is_some_and(|s| s != item.session_id) {
                                    continue;
                                }
                                let mut wire = json!({
                                    "t": "acp.request",
                                    "streamIncarnation": broker.stream_incarnation(),
                                    "seq": seq,
                                    "requestId": item.request_id,
                                    "method": item.method,
                                    "agentId": item.agent_id,
                                    "sessionId": item.session_id,
                                    "runtimeId": item.runtime_id,
                                    "harness": item.harness,
                                    "createdAtMs": item.created_at_ms,
                                    "params": item.params,
                                });
                                if let (Some(deadline_at_ms), Some(deadline_ms)) =
                                    normalize_deadline_pair(item.deadline_at_ms, item.deadline_ms)
                                {
                                    wire["deadlineAtMs"] = json!(deadline_at_ms);
                                    wire["deadlineMs"] = json!(deadline_ms);
                                }
                                if write_line_bounded(&mut write_half, &wire, &shutdown, config.write_timeout).await.is_err() {
                                    break;
                                }
                            }
                            Ok(BroadcastWireEvent::Settled { seq, event }) => {
                                if session_filter.as_deref().is_some_and(|s| s != event.session_id) {
                                    continue;
                                }
                                let mut wire = json!({
                                    "t": "acp.request.settled",
                                    "streamIncarnation": broker.stream_incarnation(),
                                    "seq": seq,
                                    "requestId": event.request_id,
                                    "agentId": event.agent_id,
                                    "sessionId": event.session_id,
                                    "runtimeId": event.runtime_id,
                                    "state": event.state,
                                    "resolvedBy": event.resolved_by,
                                    "settledAtMs": event.settled_at_ms,
                                });
                                if let Some(opt) = event.selected_option_id {
                                    wire["selectedOptionId"] = Value::String(opt);
                                }
                                if let Some(evidence) = event.native_evidence {
                                    wire["nativeEvidence"] = json!(evidence);
                                }
                                if write_line_bounded(&mut write_half, &wire, &shutdown, config.write_timeout).await.is_err() {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                let resync = build_snapshot_envelope(&broker, session_filter.as_deref());
                                if write_line_bounded(&mut write_half, &resync, &shutdown, config.write_timeout).await.is_err() {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        }
        Some("list") => {
            let items = match req.get("sessionId").and_then(Value::as_str) {
                Some(sid) => broker.open_pending_for_session(sid),
                None => broker.open_pending_all(),
            };
            write_line_bounded(
                &mut write_half,
                &json!({ "items": items }),
                &shutdown,
                config.write_timeout,
            )
            .await?;
        }
        Some("respond") => {
            let Some(session_id) = req.get("sessionId").and_then(Value::as_str) else {
                write_line_bounded(
                    &mut write_half,
                    &json!({"error": "missing_session_id"}),
                    &shutdown,
                    config.write_timeout,
                )
                .await?;
                return Ok(());
            };
            let Some(request_id) = req.get("requestId").and_then(Value::as_str) else {
                write_line_bounded(
                    &mut write_half,
                    &json!({"error": "missing_request_id"}),
                    &shutdown,
                    config.write_timeout,
                )
                .await?;
                return Ok(());
            };
            let raw_body = req.get("body").cloned().unwrap_or(Value::Null);
            let reason = raw_body
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_string);
            let Ok(payload) = serde_json::from_value::<DecisionReplyPayload>(raw_body) else {
                write_line_bounded(
                    &mut write_half,
                    &json!({"error": "invalid_reply_body"}),
                    &shutdown,
                    config.write_timeout,
                )
                .await?;
                return Ok(());
            };
            let resp = match broker
                .respond_from_lens_with_reason(session_id, request_id, payload, reason)
                .await
            {
                DecisionReplyResult::Settled(ok) => json!({ "status": 200, "body": ok }),
                DecisionReplyResult::AlreadySettled(conflict) => {
                    json!({ "status": 409, "body": conflict })
                }
                DecisionReplyResult::Detached(conflict) => {
                    json!({ "status": 503, "body": conflict })
                }
                DecisionReplyResult::PersistenceFailed {
                    request_id,
                    state,
                    detail,
                } => json!({
                    "status": 503,
                    "body": {
                        "error": "persistence_failed",
                        "requestId": request_id,
                        "state": state,
                        "detail": detail,
                    }
                }),
                DecisionReplyResult::NotFound => {
                    json!({ "status": 404, "body": { "error": "not_found" } })
                }
                DecisionReplyResult::Invalid(msg) => {
                    json!({ "status": 400, "body": { "error": msg } })
                }
            };
            write_line_bounded(&mut write_half, &resp, &shutdown, config.write_timeout).await?;
        }
        Some("hook_request") => {
            let harness = req
                .get("harness")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("");
            let Some(translator) = HarnessId::new(harness).ok().and_then(|id| {
                crate::harness_registry::harness_registry_by_id(&id).synchronous_hook_translator()
            }) else {
                tracing::warn!(
                    harness = %harness,
                    "synchronous hook request rejected: unsupported harness"
                );
                write_line_bounded(
                    &mut write_half,
                    &json!({ "fallback": true, "error": "unsupported_harness" }),
                    &shutdown,
                    config.write_timeout,
                )
                .await?;
                return Ok(());
            };
            let event = req.get("event").and_then(Value::as_str).unwrap_or("");
            let agent_id = req
                .get("agentId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("unknown");
            let session_id = req
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("unknown");
            let runtime_id = req
                .get("runtimeId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(session_id);
            let deadline_ms = req
                .get("deadlineMs")
                .and_then(Value::as_u64)
                .filter(|&ms| ms > 0)
                .map(|ms| ms.clamp(1, MAX_SYNCHRONOUS_HOOK_DEADLINE_MS));
            let payload = req.get("payload").cloned().unwrap_or_else(|| json!({}));
            let deadline = deadline_ms.map(Duration::from_millis);

            let opened = match broker
                .open_synchronous_hook_request_inner(
                    translator.as_ref(),
                    event,
                    agent_id,
                    session_id,
                    runtime_id,
                    &payload,
                    deadline_ms,
                )
                .await
            {
                Ok(opened) => opened,
                Err(OpenSyncHookError::Bypass(reason)) => {
                    tracing::debug!(
                        harness = %harness,
                        event = %event,
                        agent_id = %agent_id,
                        session_id = %session_id,
                        runtime_id = %runtime_id,
                        reason = %reason,
                        "synchronous hook request bypassed"
                    );
                    write_line_bounded(
                        &mut write_half,
                        &json!({ "fallback": true, "bypassed": true, "reason": reason }),
                        &shutdown,
                        config.write_timeout,
                    )
                    .await?;
                    return Ok(());
                }
                Err(OpenSyncHookError::Port(err)) => {
                    let msg = err.to_string();
                    tracing::warn!(
                        harness = %harness,
                        event = %event,
                        agent_id = %agent_id,
                        session_id = %session_id,
                        runtime_id = %runtime_id,
                        error = %msg,
                        "synchronous hook request fell back"
                    );
                    write_line_bounded(
                        &mut write_half,
                        &json!({ "fallback": true, "error": msg }),
                        &shutdown,
                        config.write_timeout,
                    )
                    .await?;
                    return Ok(());
                }
            };

            match opened {
                OpenedHookWaiter::Permission { item, rx } => {
                    wait_for_hook_reply(
                        rx,
                        &item.request_id,
                        deadline,
                        &mut reader,
                        &mut write_half,
                        &broker,
                        &shutdown,
                        config.write_timeout,
                        |outcome| translator.format_permission_output(event, &payload, outcome),
                    )
                    .await?;
                }
                OpenedHookWaiter::Elicitation { item, rx } => {
                    wait_for_hook_reply(
                        rx,
                        &item.request_id,
                        deadline,
                        &mut reader,
                        &mut write_half,
                        &broker,
                        &shutdown,
                        config.write_timeout,
                        |outcome| translator.format_elicitation_output(event, &payload, outcome),
                    )
                    .await?;
                }
            }
        }
        _ => {
            write_line_bounded(
                &mut write_half,
                &json!({"error": "unknown_op"}),
                &shutdown,
                config.write_timeout,
            )
            .await?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_hook_reply<T, R, W, F>(
    rx: oneshot::Receiver<T>,
    request_id: &str,
    deadline: Option<Duration>,
    reader: &mut R,
    write_half: &mut W,
    broker: &HookDecisionBroker,
    shutdown: &CancellationToken,
    write_timeout: Duration,
    format: F,
) -> std::io::Result<()>
where
    R: tokio::io::AsyncBufRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
    F: FnOnce(&T) -> Option<Value>,
{
    let sleep_fut = async {
        if let Some(d) = deadline {
            tokio::time::sleep(d).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        res = rx => {
            match res {
                Ok(outcome) => {
                    if let Some(wrapped) = format(&outcome) {
                        let wire = if let Some(hso) = wrapped.get("hookSpecificOutput") {
                            json!({ "requestId": request_id, "hookSpecificOutput": hso })
                        } else {
                            json!({ "requestId": request_id, "hookOutput": wrapped })
                        };
                        write_line_bounded(
                            write_half,
                            &wire,
                            shutdown,
                            write_timeout,
                        )
                        .await?;
                    } else {
                        tracing::warn!(
                            request_id = %request_id,
                            "synchronous hook reply formatting returned none; falling back"
                        );
                        write_line_bounded(
                            write_half,
                            &json!({ "requestId": request_id, "fallback": true }),
                            shutdown,
                            write_timeout,
                        )
                        .await?;
                    }
                }
                Err(_) => {
                    tracing::warn!(
                        request_id = %request_id,
                        "synchronous hook decision waiter dropped; falling back"
                    );
                    let _ = broker.dismiss_by_tui(request_id);
                    write_line_bounded(
                        write_half,
                        &json!({ "requestId": request_id, "fallback": true }),
                        shutdown,
                        write_timeout,
                    )
                    .await?;
                }
            }
        }
        _ = wait_for_client_disconnect(reader) => {
            // Bridge disconnected (e.g. vendor hook process exited or TUI closed): never auto-deny;
            // retire the remote offer as terminal-authoritative (`dismissed`/`tui`).
            tracing::warn!(
                request_id = %request_id,
                "synchronous hook client disconnected before reply"
            );
            let _ = broker.dismiss_by_tui(request_id);
        }
        _ = sleep_fut, if deadline.is_some() => {
            tracing::warn!(
                request_id = %request_id,
                "synchronous hook request timed out waiting for reply; falling back"
            );
            let _ = broker.sweep_expired();
            let _ = broker.dismiss_by_timeout(request_id);
            write_line_bounded(
                write_half,
                &json!({ "requestId": request_id, "fallback": true, "reason": "timeout" }),
                shutdown,
                write_timeout,
            )
            .await?;
        }
        _ = shutdown.cancelled() => {
            let _ = broker.dismiss_by_tui(request_id);
        }
    }
    Ok(())
}

async fn write_line_bounded<W: tokio::io::AsyncWrite + Unpin>(
    writer: &mut W,
    value: &Value,
    shutdown: &CancellationToken,
    timeout: Duration,
) -> std::io::Result<()> {
    let raw = serde_json::to_string(value)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let mut framed = Vec::with_capacity(raw.len() + 1);
    framed.extend_from_slice(raw.as_bytes());
    framed.push(b'\n');
    let write_fut = async {
        writer.write_all(&framed).await?;
        writer.flush().await
    };
    tokio::select! {
        _ = shutdown.cancelled() => Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "server shutting down",
        )),
        res = tokio::time::timeout(timeout, write_fut) => match res {
            Ok(inner) => inner,
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "socket write timed out",
            )),
        },
    }
}

/// Hard byte-bounded synchronous JSONL line reader (R4: rejects oversized lines BEFORE unbounded
/// heap allocation).
fn read_bounded_sync_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<String>> {
    let max_bytes = max_bytes.max(1);
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            let s = String::from_utf8(buf)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            return Ok(Some(s));
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            let take = nl_pos + 1;
            if buf.len().saturating_add(take) > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("journal line exceeds strict byte cap ({max_bytes} bytes)"),
                ));
            }
            buf.extend_from_slice(&available[..nl_pos]);
            reader.consume(take);
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            let s = String::from_utf8(buf)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            return Ok(Some(s));
        }
        let avail_len = available.len();
        if buf.len().saturating_add(avail_len) > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("journal line exceeds strict byte cap ({max_bytes} bytes)"),
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(avail_len);
    }
}

fn validate_single_record_byte_cap<T: Serialize>(
    value: &T,
    max_bytes: u64,
) -> std::io::Result<String> {
    let line = serde_json::to_string(value)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let line_bytes = (line.len() + 1) as u64;
    if line_bytes > max_bytes {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("serialized record ({line_bytes} bytes) exceeds strict byte cap ({max_bytes} bytes)"),
        ));
    }
    Ok(line)
}

fn append_jsonl_synced_locked<T: Serialize>(
    path: &Path,
    value: &T,
    max_line_bytes: usize,
) -> std::io::Result<()> {
    let line = validate_single_record_byte_cap(value, max_line_bytes as u64)?;
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    writeln!(file, "{line}")?;
    file.flush()?;
    file.sync_data()
}

fn append_bounded_jsonl_synced_locked<T: Serialize>(
    path: &Path,
    value: &T,
    max_entries: usize,
    max_bytes: u64,
) -> std::io::Result<()> {
    // R4 strict single-record byte cap: reject BEFORE opening/appending to disk.
    let line = validate_single_record_byte_cap(value, max_bytes)?;
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    writeln!(file, "{line}")?;
    file.flush()?;
    file.sync_data()?;
    drop(file);

    let needs_compact = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0) > max_bytes
        || count_jsonl_lines_bounded(path, max_entries.saturating_add(1), max_bytes as usize)?
            > max_entries;
    if needs_compact {
        let _ = compact_bounded_jsonl_file(path, max_entries, max_bytes)?;
    }
    Ok(())
}

fn compact_bounded_jsonl_file(
    path: &Path,
    max_entries: usize,
    max_bytes: u64,
) -> std::io::Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let max_entries = max_entries.max(1);
    let max_bytes = max_bytes.max(1);
    let max_line = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    let file = File::open(path)?;
    let mut reader = StdBufReader::with_capacity(8192, file);
    let mut ring: VecDeque<String> = VecDeque::with_capacity(max_entries.min(1024));
    let mut ring_bytes: u64 = 0;
    let mut total_seen: usize = 0;
    let mut total_bytes: u64 = 0;

    while let Some(line) = read_bounded_sync_line(&mut reader, max_line)? {
        if line.trim().is_empty() {
            continue;
        }
        let line_bytes = (line.len() + 1) as u64;
        if line_bytes > max_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("journal record ({line_bytes} bytes) exceeds strict byte cap ({max_bytes} bytes)"),
            ));
        }
        total_seen += 1;
        total_bytes = total_bytes.saturating_add(line_bytes);
        ring.push_back(line);
        ring_bytes = ring_bytes.saturating_add(line_bytes);
        // R4 strict byte bound: NEVER retain a record violating `max_bytes`.
        while ring.len() > max_entries || ring_bytes > max_bytes {
            if let Some(evicted) = ring.pop_front() {
                ring_bytes = ring_bytes.saturating_sub((evicted.len() + 1) as u64);
            } else {
                break;
            }
        }
    }

    if total_seen > max_entries || total_bytes > max_bytes {
        write_raw_lines_atomic(path, ring.iter().map(String::as_str))?;
    }
    Ok(ring.len())
}

fn write_jsonl_entries_atomic<T: Serialize>(path: &Path, entries: &[T]) -> std::io::Result<()> {
    let mut lines = Vec::with_capacity(entries.len());
    for entry in entries {
        let line = validate_single_record_byte_cap(entry, MAX_LINE_BYTES as u64)?;
        lines.push(line);
    }
    write_raw_lines_atomic(path, lines.iter().map(String::as_str))
}

fn write_raw_lines_atomic<'a, I>(path: &Path, lines: I) -> std::io::Result<()>
where
    I: IntoIterator<Item = &'a str>,
{
    let tmp_name = format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("journal"),
        Uuid::new_v4().simple()
    );
    let tmp_path = path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(tmp_name);
    let write_result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))?;
        }
        for line in lines {
            writeln!(file, "{line}")?;
        }
        file.flush()?;
        file.sync_all()?;
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    write_result
}

fn read_jsonl<T: for<'de> Deserialize<'de>>(
    path: &Path,
    max_line_bytes: usize,
) -> std::io::Result<Vec<T>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let mut reader = StdBufReader::with_capacity(8192, file);
    let mut out = Vec::new();
    while let Some(line) = read_bounded_sync_line(&mut reader, max_line_bytes)? {
        if line.trim().is_empty() {
            continue;
        }
        let item: T = serde_json::from_str(&line)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        out.push(item);
    }
    Ok(out)
}

fn count_jsonl_lines_bounded(
    path: &Path,
    limit: usize,
    max_line_bytes: usize,
) -> std::io::Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let file = File::open(path)?;
    let mut reader = StdBufReader::with_capacity(8192, file);
    let mut count = 0usize;
    while let Some(line) = read_bounded_sync_line(&mut reader, max_line_bytes)? {
        if !line.trim().is_empty() {
            count += 1;
            if count >= limit {
                return Ok(count);
            }
        }
    }
    Ok(count)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}
