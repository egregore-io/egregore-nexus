//! Shared harness hook-capability, record-first, and one-shot permission decision contracts.
//!
//! This module defines the single hook contract shared across harness adapters (`T-341`) and
//! permission forwarding (`T-118`) alongside [`crate::Harness`] and `nexus_agent::adapter::Adapter`:
//!
//! - **Two base kinds + 8 total contracts:** every hook is fundamentally either a [`HookBaseKind::Request`]
//!   (needs an answer and waits) or a [`HookBaseKind::Listener`] (observes events), refined into
//!   the eight harness hook kinds ([`HookKind`]).
//! - **Explicit capability matrix:** every `(harness, mode, vendor_version, kind, event)` entry is
//!   honestly declared as [`CapabilitySupport::Native`], [`CapabilitySupport::Emulated`],
//!   [`CapabilitySupport::Impossible`], or [`CapabilitySupport::Unavailable`]. Undeclared
//!   capabilities default to `Unavailable` and cause zero subprocesses, keypresses, or writes.
//! - **Standard ACP v1 only:** client-facing mappings use standard ACP v1 methods
//!   (`session/request_permission`, `elicitation/create`, `session/update`) — never custom
//!   `_nexus/*` extensions.
//! - **Record-first (`T-209`):** [`HookRecordPort::append_record`] persists/records before publish;
//!   an append failure fails visibly and never produces a positive receipt.
//! - **One-shot fail-closed decisions (`T-118`):** [`OneShotPermissionResponder`] enforces the
//!   single-write invariant, validates selected options against the request's actual offered
//!   options, emits body-free [`DecisionAuditRecord`]s, and never allows on timeout or error.

use std::sync::Mutex;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// Current schema version for [`HarnessHookCapabilities`] and [`HarnessHookRecord`].
pub const HOOK_CONTRACT_SCHEMA_VERSION: u16 = 1;

/// Default bounded deadline (300 s) for operator/policy permission decisions (T-209 §3 / v5 §2.4).
pub const DEFAULT_PERMISSION_DEADLINE_MS: u64 = 300_000;

/// Default bounded deadline (25 s) for synchronous harness request hooks before falling back to TUI.
pub const DEFAULT_SYNCHRONOUS_HOOK_DEADLINE_MS: u64 = 25_000;

/// Longest safe finite synchronous hook timeout in milliseconds (`2_147_483` seconds, ~24.85 days,
/// staying strictly below 32-bit signed int millisecond overflow in Node/Bun `setTimeout`).
pub const MAX_SYNCHRONOUS_HOOK_DEADLINE_MS: u64 = 2_147_483_000;

/// Owner's two fundamental hook shapes: either it sends something to a person/policy and waits,
/// or it only listens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookBaseKind {
    /// Needs an answer (permission, question, plan approval, terminal request) and waits.
    Request,
    /// Observes an event without controlling the triggering operation.
    Listener,
}

/// The eight hook contracts identified across coding harnesses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookKind {
    /// Human request or approval (`session/request_permission` / `elicitation/create`).
    Request,
    /// Lifecycle, progress, or output observation (`session/update`).
    Listener,
    /// Synchronous policy gate or interceptor that can veto or escalate an action.
    Gate,
    /// Context injection before prompt or inference.
    Injector,
    /// Input, result, or display transform.
    Transformer,
    /// Loop control, retry, or turn continuation.
    LoopControl,
    /// Model selection, inference parameters, or transport override.
    ModelTransport,
    /// Delegated execution or provider callback (dynamic tool, worktree, auth).
    DelegatedExecution,
}

impl HookKind {
    /// Collapse any hook kind to its fundamental wait-for-answer vs listen-only shape.
    pub const fn base_kind(self) -> HookBaseKind {
        match self {
            Self::Listener => HookBaseKind::Listener,
            Self::Request
            | Self::Gate
            | Self::Injector
            | Self::Transformer
            | Self::LoopControl
            | Self::ModelTransport
            | Self::DelegatedExecution => HookBaseKind::Request,
        }
    }
}

/// Execution mode for a harness runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessMode {
    /// Interactive headed terminal/PTY runtime with native hooks or plugin bridge.
    Headed,
    /// Headless ACP JSON-RPC stdio runtime.
    HeadlessAcp,
    /// Structured vendor app-server JSON-RPC runtime (e.g., Codex app-server).
    AppServer,
}

/// Honest support level for one `(harness, mode, kind, event)` capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "support", rename_all = "snake_case")]
pub enum CapabilitySupport {
    /// Backed by a real, verified vendor hook or protocol operation.
    Native,
    /// Emulated strictly at a named Nexus-owned boundary (never silent screen scraping).
    Emulated { boundary: String },
    /// Architecturally impossible on this harness/mode path.
    Impossible,
    /// Plausible upstream or unproved/unwired at this pin; advertised as unavailable.
    Unavailable { reason: String },
}

impl CapabilitySupport {
    pub fn is_native(&self) -> bool {
        matches!(self, Self::Native)
    }

    pub fn is_available(&self) -> bool {
        matches!(self, Self::Native | Self::Emulated { .. })
    }
}

/// Standard ACP v1 client-facing wire method (100% standard ACP v1; zero custom extensions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpMapping {
    /// Standard ACP v1 `session/request_permission`.
    SessionRequestPermission,
    /// Standard ACP v1 `elicitation/create` (+ `elicitation/complete`) when negotiated.
    ElicitationCreate,
    /// Standard ACP v1 `session/update`.
    SessionUpdate,
    /// No standard ACP v1 client representation; remains SDK/internal or unavailable.
    None,
}

impl AcpMapping {
    /// Exact standard ACP v1 JSON-RPC method string, when representable.
    pub const fn acp_method(self) -> Option<&'static str> {
        match self {
            Self::SessionRequestPermission => Some("session/request_permission"),
            Self::ElicitationCreate => Some("elicitation/create"),
            Self::SessionUpdate => Some("session/update"),
            Self::None => None,
        }
    }
}

/// One declared capability entry for a harness/mode/event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookCapabilityEntry {
    pub kind: HookKind,
    /// Native event name or scope token (e.g. `"SessionStart"`, `"session/request_permission"`).
    pub event: String,
    pub support: CapabilitySupport,
    pub acp_mapping: AcpMapping,
}

/// Versioned capability descriptor emitted by a [`crate::Harness`] for a specific [`HarnessMode`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessHookCapabilities {
    pub schema_version: u16,
    pub harness: String,
    pub mode: HarnessMode,
    /// Pinned vendor version this declaration was verified against, if known.
    pub vendor_version: Option<String>,
    pub entries: Vec<HookCapabilityEntry>,
}

impl HarnessHookCapabilities {
    /// Fail-closed default: zero declared capabilities; every lookup returns `Unavailable`.
    pub fn unavailable(harness: impl Into<String>, mode: HarnessMode) -> Self {
        Self {
            schema_version: HOOK_CONTRACT_SCHEMA_VERSION,
            harness: harness.into(),
            mode,
            vendor_version: None,
            entries: Vec::new(),
        }
    }

    /// Look up the declared support for `(kind, event)`. Undeclared pairs return `Unavailable`.
    pub fn support_for(&self, kind: HookKind, event: &str) -> CapabilitySupport {
        self.entries
            .iter()
            .find(|entry| entry.kind == kind && entry.event == event)
            .map(|entry| entry.support.clone())
            .unwrap_or_else(|| CapabilitySupport::Unavailable {
                reason: format!("undeclared capability ({kind:?}, {event})"),
            })
    }

    /// Look up the standard ACP v1 mapping for `(kind, event)`.
    pub fn acp_mapping_for(&self, kind: HookKind, event: &str) -> AcpMapping {
        self.entries
            .iter()
            .find(|entry| entry.kind == kind && entry.event == event)
            .map(|entry| entry.acp_mapping)
            .unwrap_or(AcpMapping::None)
    }
}

/// One normalized hook record produced by a per-harness adapter before publication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HarnessHookRecord {
    pub schema_version: u16,
    /// Stable occurrence identity preserved from the native source (never invented downstream).
    pub occurrence_id: String,
    pub harness: String,
    pub mode: HarnessMode,
    pub kind: HookKind,
    pub event: String,
    pub session_id: String,
    pub runtime_id: String,
    pub recorded_at_ms: u64,
    pub acp_mapping: AcpMapping,
    /// Structured adapter metadata; callers must obey private-data rules before persistence.
    pub payload: Value,
}

/// Receipt returned only after a [`HookRecordPort`] durably/visibly appends a record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordReceipt {
    pub sequence: u64,
    pub occurrence_id: String,
}

/// Errors returned by [`HookRecordPort`] and [`HookDecisionPort`].
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum HookPortError {
    #[error("hook record append failed: {0}")]
    RecordAppendFailed(String),
    #[error("hook decision unavailable: {0}")]
    DecisionUnavailable(String),
    #[error("hook decision timed out after {deadline_ms} ms")]
    DecisionTimeout { deadline_ms: u64 },
    #[error("hook decision option `{option_id}` was not offered by the request")]
    InvalidOption { option_id: String },
    #[error("hook responder already settled in state {state:?}")]
    AlreadySettled { state: DecisionLifecycleState },
}

/// Record-first port (`T-209`): adapters append hook records here before publishing downstream.
#[async_trait]
pub trait HookRecordPort: Send + Sync {
    async fn append_record(
        &self,
        record: HarnessHookRecord,
    ) -> Result<RecordReceipt, HookPortError>;
}

/// Standard ACP v1 permission option kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionOptionKindSpec {
    AllowOnce,
    AllowAlways,
    RejectOnce,
    RejectAlways,
    Other,
}

/// One offered option on a standard ACP v1 `session/request_permission` request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOptionSpec {
    pub option_id: String,
    pub name: String,
    pub kind: PermissionOptionKindSpec,
}

/// Normalized permission request handed to a [`HookDecisionPort`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequestRecord {
    pub request_id: String,
    pub session_id: String,
    pub runtime_id: String,
    pub harness: String,
    pub mode: HarnessMode,
    pub tool_call_id: String,
    pub tool_title: Option<String>,
    pub options: Vec<PermissionOptionSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    /// Bounded, faithful native request details for the operator, emitted as standard ACP
    /// `toolCall.rawInput`. `None` when the adapter has none to disclose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_input: Option<serde_json::Value>,
}

impl PermissionRequestRecord {
    /// Returns `true` iff `option_id` matches one of the options actually offered on this request.
    pub fn has_offered_option(&self, option_id: &str) -> bool {
        self.options.iter().any(|opt| opt.option_id == option_id)
    }
}

/// Reason a permission request settled as `Cancelled` (fail-closed; never auto-allow).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionCancelReason {
    Timeout,
    Refused,
    Disconnected,
    RecordWriteFailed,
    InvalidOption,
    Unsupported,
    /// Dismissed because the prompt was answered or closed elsewhere (e.g. TUI `PostToolUse`/`Stop`).
    Dismissed,
}

/// Outcome returned by a [`HookDecisionPort`] for one permission request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PermissionDecisionOutcome {
    Selected {
        option_id: String,
        /// Server-derived attribution (e.g. `"operator:<principal>"` or `"policy:<ruleId>"`).
        answered_by: String,
    },
    Cancelled {
        reason: DecisionCancelReason,
        answered_by: String,
    },
}

/// Honest transport lifecycle state for a one-shot permission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionLifecycleState {
    /// Request received from harness; no response write attempted yet.
    Observed,
    /// Claimed by one operator or policy evaluator; no response write attempted yet.
    Claimed,
    /// Single response write authorized/admitted for the pinned transport; local write/flush
    /// confirmation is still pending. Once entered, no second write may ever be authorized.
    WriteAuthorized,
    /// JSON-RPC response write and flush confirmed locally on the pinned transport
    /// (not source acceptance proof).
    ResponseWrittenLocally,
    /// Write was attempted (or left uncertain) and flush/transport failed; never send a second
    /// write (not even cancel).
    DeliveryUnknown,
    /// Closed/expired/detached or refused BEFORE any write attempt; zero writes sent to a
    /// vanished runtime.
    RetiredUnattributed,
}

/// Body-free decision audit record (never carries prompt/question/answer bodies or credentials).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionAuditRecord {
    pub request_id: String,
    pub session_id: String,
    pub runtime_id: String,
    pub harness: String,
    pub tool_call_id: String,
    pub answered_by: String,
    pub outcome_kind: String,
    pub selected_option_id: Option<String>,
    pub cancel_reason: Option<DecisionCancelReason>,
    pub state: DecisionLifecycleState,
    pub recorded_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_evidence: Option<nexus_contracts::hook_decisions::NativeResolutionEvidence>,
    /// Optional bounded operator/PM/policy rationale attached to the reply (never prompt bodies).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Enforces the single-write invariant and offered-option validation for one permission request.
///
/// Once any response write is attempted (`begin_write`), no second write (not even `Cancelled`)
/// can ever be authorized for the same request.
pub struct OneShotPermissionResponder {
    request: PermissionRequestRecord,
    state: Mutex<DecisionLifecycleState>,
}

impl OneShotPermissionResponder {
    pub fn new(request: PermissionRequestRecord) -> Self {
        Self {
            request,
            state: Mutex::new(DecisionLifecycleState::Observed),
        }
    }

    pub fn request(&self) -> &PermissionRequestRecord {
        &self.request
    }

    pub fn state(&self) -> DecisionLifecycleState {
        *self.state.lock().unwrap()
    }

    /// Claim the request before dispatching a decision. Fails if already claimed or settled.
    pub fn claim(&self) -> Result<(), HookPortError> {
        let mut state = self.state.lock().unwrap();
        match *state {
            DecisionLifecycleState::Observed => {
                *state = DecisionLifecycleState::Claimed;
                Ok(())
            }
            other => Err(HookPortError::AlreadySettled { state: other }),
        }
    }

    /// Authorize the single transport write for `outcome`.
    ///
    /// Validates `Selected { option_id }` against the request's actual offered options.
    /// Transitions into [`DecisionLifecycleState::WriteAuthorized`] (NOT
    /// [`DecisionLifecycleState::ResponseWrittenLocally`], which requires an explicit
    /// [`Self::confirm_local_write`] after the pinned transport confirms write/flush).
    /// Rejects any second write attempt once a write has been authorized or the request has retired.
    pub fn authorize_single_write(
        &self,
        outcome: &PermissionDecisionOutcome,
    ) -> Result<(), HookPortError> {
        if let PermissionDecisionOutcome::Selected { option_id, .. } = outcome {
            if !self.request.has_offered_option(option_id) {
                return Err(HookPortError::InvalidOption {
                    option_id: option_id.clone(),
                });
            }
        }
        let mut state = self.state.lock().unwrap();
        match *state {
            DecisionLifecycleState::Observed | DecisionLifecycleState::Claimed => {
                *state = DecisionLifecycleState::WriteAuthorized;
                Ok(())
            }
            other => Err(HookPortError::AlreadySettled { state: other }),
        }
    }

    /// Confirm that the authorized single write was actually written and flushed locally on the
    /// pinned transport. Only transitions from [`DecisionLifecycleState::WriteAuthorized`].
    pub fn confirm_local_write(&self) -> DecisionLifecycleState {
        let mut state = self.state.lock().unwrap();
        if *state == DecisionLifecycleState::WriteAuthorized {
            *state = DecisionLifecycleState::ResponseWrittenLocally;
        }
        *state
    }

    /// Transition an authorized/attempted write whose flush or transport outcome failed or is
    /// uncertain into [`DecisionLifecycleState::DeliveryUnknown`]. Never allows a retry or second
    /// write.
    pub fn mark_delivery_unknown(&self) -> DecisionLifecycleState {
        let mut state = self.state.lock().unwrap();
        if matches!(
            *state,
            DecisionLifecycleState::WriteAuthorized
                | DecisionLifecycleState::ResponseWrittenLocally
        ) {
            *state = DecisionLifecycleState::DeliveryUnknown;
        }
        *state
    }

    /// Retire a request that closed/detached BEFORE any write authorization.
    /// Returns `true` if retired, or `false` if a write was already authorized/settled.
    pub fn retire_before_write(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        match *state {
            DecisionLifecycleState::Observed | DecisionLifecycleState::Claimed => {
                *state = DecisionLifecycleState::RetiredUnattributed;
                true
            }
            _ => false,
        }
    }

    /// Retire a request whose transport admission was definitively refused BEFORE any bytes were
    /// written to the transport (e.g. connection already disconnected or queued write drained
    /// before emission). Never overrides a confirmed write or attempted-write uncertainty, and
    /// preserves the single-write rule (no second write can ever be authorized afterward).
    pub fn retire_pre_write_refusal(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        match *state {
            DecisionLifecycleState::Observed
            | DecisionLifecycleState::Claimed
            | DecisionLifecycleState::WriteAuthorized => {
                *state = DecisionLifecycleState::RetiredUnattributed;
                true
            }
            _ => false,
        }
    }

    /// Build a strictly body-free [`DecisionAuditRecord`] for this request's outcome.
    pub fn audit_record(
        &self,
        outcome: &PermissionDecisionOutcome,
        recorded_at_ms: u64,
    ) -> DecisionAuditRecord {
        let state = self.state();
        match outcome {
            PermissionDecisionOutcome::Selected {
                option_id,
                answered_by,
            } => DecisionAuditRecord {
                request_id: self.request.request_id.clone(),
                session_id: self.request.session_id.clone(),
                runtime_id: self.request.runtime_id.clone(),
                harness: self.request.harness.clone(),
                tool_call_id: self.request.tool_call_id.clone(),
                answered_by: answered_by.clone(),
                outcome_kind: "selected".to_string(),
                selected_option_id: Some(option_id.clone()),
                cancel_reason: None,
                state,
                recorded_at_ms,
                native_evidence: None,
                reason: None,
            },
            PermissionDecisionOutcome::Cancelled {
                reason,
                answered_by,
            } => DecisionAuditRecord {
                request_id: self.request.request_id.clone(),
                session_id: self.request.session_id.clone(),
                runtime_id: self.request.runtime_id.clone(),
                harness: self.request.harness.clone(),
                tool_call_id: self.request.tool_call_id.clone(),
                answered_by: answered_by.clone(),
                outcome_kind: "cancelled".to_string(),
                selected_option_id: None,
                cancel_reason: Some(*reason),
                state,
                recorded_at_ms,
                native_evidence: None,
                reason: None,
            },
        }
    }
}

/// Decision port owned by the SDK/plugin/controller boundary for permission requests (`T-118`).
///
/// The daemon enforces bounds, deadlines, record-first ordering, and fail-closed `Cancelled`
/// defaults; policy decisions (operator prompt, auto-allow rule, refusal) live behind this port.
#[async_trait]
pub trait HookDecisionPort: Send + Sync {
    async fn request_permission(
        &self,
        request: PermissionRequestRecord,
    ) -> Result<PermissionDecisionOutcome, HookPortError>;

    /// [`request_permission`](Self::request_permission) for a request the harness may resolve
    /// natively at any moment (T-473). The port must refuse to open the offer once `resolved` is
    /// set, checking it atomically with its open admission, so a natively resolved request never
    /// becomes actionable. The caller sets `resolved` before calling
    /// [`dismiss_answered_elsewhere`](Self::dismiss_answered_elsewhere). The default ignores the
    /// flag (ports without remote offers).
    async fn request_permission_unless_resolved(
        &self,
        request: PermissionRequestRecord,
        resolved: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<PermissionDecisionOutcome, HookPortError> {
        let _ = resolved;
        self.request_permission(request).await
    }

    /// The native harness reports that `request_id` was answered or closed elsewhere (e.g. in the
    /// local TUI) before the operator chose. Retire the remote offer as dismissed; the harness
    /// adapter writes no response for it. Returns `true` when this call settled the offer.
    fn dismiss_answered_elsewhere(&self, _request_id: &str) -> bool {
        false
    }

    /// The adapter can no longer answer `request_id` (its runtime was retired or the waiting task
    /// was dropped). Retire the remote offer without any answer so a late operator choice is
    /// refused instead of reported as delivered. Returns `true` when this call settled the offer.
    fn retire_offer(&self, _request_id: &str) -> bool {
        false
    }
}

/// Harness-agnostic representation of a live approval prompt detected on a headed terminal screen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedScreenApproval {
    /// Harness token owning this prompt (e.g. `"agy"`).
    pub harness: String,
    /// Harness-defined prompt chrome family (e.g. `"subagent_card"` or `"direct_menu"`).
    pub prompt_kind: String,
    /// Optional subject/actor requesting approval.
    pub subject: Option<String>,
    /// Tool name requested for approval (e.g. `"Bash"`, `"Edit"`).
    pub tool: String,
    /// Bounded display summary of the command or tool arguments, if visible.
    pub command: Option<String>,
    /// 1-based focused menu option index when the prompt is an interactive option menu.
    pub selected_option: Option<usize>,
    /// Whether an `allow_once` keystroke can be dispatched safely without selecting an unintended option.
    pub can_approve_directly: bool,
    /// Optional structured elevation reason when the prompt requests elevated privileges
    /// (e.g. `"sandbox_bypass"`, `"admin_elevation"`, `"remote_debugging"`).
    pub elevation_reason: Option<String>,
    /// Deterministic hex fingerprint over the prompt identity (prompt kind, subject, tool, raw command).
    pub fingerprint: String,
    /// Deterministic hex hash over the active prompt region (excluding volatile timers).
    pub region_hash: String,
}

/// Harness-agnostic representation of a live interactive question/elicitation prompt detected on
/// a headed terminal screen (e.g. a numbered choice/write-in menu rendered above the status bar).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedScreenElicitation {
    /// Harness token owning this prompt.
    pub harness: String,
    /// Harness-defined prompt chrome family (e.g. `"ask_question"`).
    pub prompt_kind: String,
    /// 1-based current question index (`1 <= question_index <= question_total`).
    pub question_index: usize,
    /// Total number of questions in this elicitation flow (`>= 1`).
    pub question_total: usize,
    /// Extracted question text shown to the operator.
    pub question: String,
    /// Ordered selectable option labels (`1..=K`, excluding any write-in row).
    pub options: Vec<String>,
    /// Whether multiple options can be toggled simultaneously before submission.
    pub multi_select: bool,
    /// Whether a trailing write-in row (`K+1`) is present for custom free-text entry.
    pub has_write_in: bool,
    /// 1-based currently focused row (`1..=K+1`).
    pub focused_option: usize,
    /// 1-based sorted indices of currently checked options (multi-select).
    pub checked_options: Vec<usize>,
    /// Whether the prompt is currently in free-text write-in editing mode (e.g. `Your answer:`).
    pub editing_write_in: bool,
    /// Exact single-line visible text inside the active write-in editing buffer when
    /// `editing_write_in == true` and the edit area is unambiguously readable (`Some("")` when
    /// visibly empty, `Some(text)` when visibly populated, `None` when not editing or when the
    /// edit area is multi-line/scrolled/truncated/ambiguous).
    pub write_in_text: Option<String>,
    /// Whether any option row carries a previously-answered marker (`✓ `) or the write-in row
    /// carries a saved/non-default label.
    pub has_saved_answer: bool,
    /// Whether automated PTY answer-back can safely dispatch from the current pristine screen state.
    pub can_answer_directly: bool,
    /// Deterministic hex fingerprint over the prompt identity (prompt kind, page index/total,
    /// question text, multi-select mode, options, write-in presence).
    pub fingerprint: String,
    /// Deterministic hex hash over the active prompt region (header through nav footer).
    pub region_hash: String,
}

/// Expected live terminal elicitation state that MUST hold before a fenced PTY step executes.
///
/// The daemon broker re-verifies the live screen against this fence (together with `prompt_kind`,
/// `fingerprint`, `question_index`, `question_total`, `!has_saved_answer`, and request
/// deadline/cancellation) before writing bytes or advancing past an awaited pause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScreenElicitationFence {
    /// Expected 1-based focused row (`1..=K+1`).
    pub focused_option: usize,
    /// Expected sorted 1-based checked option indices (multi-select).
    pub checked_options: Vec<usize>,
    /// Expected write-in editing mode (`true` iff inside the free-text editing sub-view).
    pub editing_write_in: bool,
    /// When `Some(expected)`, requires `detected.editing_write_in == true` AND an exact verbatim
    /// match against `detected.write_in_text` (`Some(expected)`). Fails closed when `write_in_text`
    /// is `None` (unreadable/multi-line/truncated) or differs.
    pub expected_write_in_text: Option<String>,
    /// When `true`, also requires the prompt to remain in its pristine initial state
    /// (`can_answer_directly == true` and unchanged initial `region_hash`).
    pub require_pristine: bool,
}

impl ScreenElicitationFence {
    /// Pristine initial prompt fence prior to the first PTY write.
    pub fn pristine() -> Self {
        Self {
            focused_option: 1,
            checked_options: Vec::new(),
            editing_write_in: false,
            expected_write_in_text: None,
            require_pristine: true,
        }
    }

    /// Intermediate non-editing prompt fence after our own cursor/toggle progression.
    pub fn intermediate(focused_option: usize, checked_options: Vec<usize>) -> Self {
        Self {
            focused_option,
            checked_options,
            editing_write_in: false,
            expected_write_in_text: None,
            require_pristine: false,
        }
    }

    /// Write-in editing sub-view fence (`editing_write_in == true`) requiring the visible edit
    /// buffer to be strictly empty (`write_in_text == Some("")`) before free-text entry.
    pub fn editing_empty(focused_option: usize, checked_options: Vec<usize>) -> Self {
        Self {
            focused_option,
            checked_options,
            editing_write_in: true,
            expected_write_in_text: Some(String::new()),
            require_pristine: false,
        }
    }

    /// Write-in editing sub-view fence (`editing_write_in == true`) requiring the visible edit
    /// buffer to match `expected_text` verbatim (`write_in_text == Some(expected_text)`) before
    /// final Enter submission.
    pub fn editing_with_text(
        focused_option: usize,
        checked_options: Vec<usize>,
        expected_text: impl Into<String>,
    ) -> Self {
        Self {
            focused_option,
            checked_options,
            editing_write_in: true,
            expected_write_in_text: Some(expected_text.into()),
            require_pristine: false,
        }
    }

    /// Returns `true` iff `detected` belongs to the exact same prompt incarnation and satisfies
    /// every expected cursor/checkbox/editing/write-in-buffer/pristine invariant.
    pub fn matches(
        &self,
        detected: &DetectedScreenElicitation,
        expected_prompt_kind: &str,
        expected_fingerprint: &str,
        expected_question_index: usize,
        expected_question_total: usize,
        initial_region_hash: &str,
    ) -> bool {
        detected.prompt_kind == expected_prompt_kind
            && detected.fingerprint == expected_fingerprint
            && detected.question_index == expected_question_index
            && detected.question_total == expected_question_total
            && !detected.has_saved_answer
            && detected.focused_option == self.focused_option
            && detected.checked_options == self.checked_options
            && detected.editing_write_in == self.editing_write_in
            && match &self.expected_write_in_text {
                Some(expected) => {
                    detected.editing_write_in
                        && detected.write_in_text.as_deref() == Some(expected.as_str())
                }
                None => true,
            }
            && (!self.require_pristine
                || (detected.can_answer_directly && detected.region_hash == initial_region_hash))
    }
}

/// One deterministic step in a multi-step headed terminal answer-back plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScreenWriteStep {
    /// Re-verify `expected_before` (plus prompt incarnation and deadline/cancellation) against
    /// the live terminal screen immediately before writing `bytes` to the headed PTY.
    WriteBytes {
        bytes: Vec<u8>,
        expected_before: ScreenElicitationFence,
    },
    /// Pause for a bounded duration (ms) between terminal keystrokes so the TUI processes input,
    /// aborting immediately if the request deadline elapses or cancellation is signalled.
    PauseMs(u64),
    /// Poll the headed terminal screen (respecting `timeout_ms`, request deadline, and
    /// cancellation) until the live prompt reaches `expected` for the exact same prompt
    /// incarnation, or fail closed on timeout or target replacement.
    WaitForState {
        expected: ScreenElicitationFence,
        timeout_ms: u64,
    },
}

/// One live subagent row parsed from a headed terminal screen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveScreenSubagentRow {
    pub who: String,
    pub model: Option<String>,
}

/// Snapshot of live screen-visible subagent chrome for a headed runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveScreenSubagentSnapshot {
    pub kind: nexus_contracts::RuntimeSubagentKind,
    pub active_count: Option<usize>,
    pub rows: Vec<LiveScreenSubagentRow>,
}

/// Per-harness headed terminal approval prompt detector and answer-back keystroke translator.
///
/// Concrete harness crates implement this trait so the daemon broker (`hook_decisions`) stays
/// strictly harness-agnostic behind `nexus-harness-core`.
pub trait ScreenApprovalDetector: Send + Sync {
    /// Stable harness identifier owned by this detector.
    fn harness_id(&self) -> &'static str;

    /// Inspect visible terminal text and return a verified live approval prompt, if present.
    fn detect_screen_approval(&self, screen: &str) -> Option<DetectedScreenApproval>;

    /// Translate a detected prompt into a body-free [`HarnessHookRecord`], a normalized
    /// [`PermissionRequestRecord`], and standard ACP v1 `session/request_permission` `params`.
    fn to_acp_records(
        &self,
        detected: &DetectedScreenApproval,
        session_id: &str,
        runtime_id: &str,
        request_id: &str,
        recorded_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> (HarnessHookRecord, PermissionRequestRecord, Value);

    /// Return the exact terminal bytes to send for `outcome` on a verified live `prompt_kind`.
    /// Returning an empty `Vec` refuses delivery safely.
    fn answer_bytes_for_decision(
        &self,
        prompt_kind: &str,
        outcome: &PermissionDecisionOutcome,
    ) -> Vec<u8>;

    /// Inspect visible terminal text and return a verified live interactive elicitation prompt,
    /// if present.
    fn detect_screen_elicitation(&self, _screen: &str) -> Option<DetectedScreenElicitation> {
        None
    }

    /// Translate a detected screen elicitation into a body-free [`HarnessHookRecord`], a
    /// normalized [`PermissionRequestRecord`], and standard ACP v1 `elicitation/create` `params`.
    #[allow(clippy::too_many_arguments)]
    fn elicitation_to_acp_records(
        &self,
        _detected: &DetectedScreenElicitation,
        _session_id: &str,
        _runtime_id: &str,
        _request_id: &str,
        _recorded_at_ms: u64,
        _deadline_ms: Option<u64>,
    ) -> Option<(HarnessHookRecord, PermissionRequestRecord, Value)> {
        None
    }

    /// Build a bounded, fail-closed multi-step PTY answer plan for a verified live screen
    /// elicitation and operator [`ElicitationDecisionOutcome`].
    fn answer_plan_for_elicitation(
        &self,
        _live: &DetectedScreenElicitation,
        _outcome: &ElicitationDecisionOutcome,
    ) -> Result<Vec<ScreenWriteStep>, String> {
        Err("screen elicitation answer-back unsupported for harness".to_string())
    }

    /// Inspect visible terminal text for live subagent footer/row chrome, when supported.
    fn detect_live_subagents(&self, _screen: &str) -> Option<LiveScreenSubagentSnapshot> {
        None
    }
}

/// One structured-harness question form (`elicitation/create`, mode `form`) for the operator
/// (T-465). Built by the harness adapter; the broker admits it record-first and answers with an
/// [`ElicitationDecisionOutcome`]. `acp_params` carries the prompt bodies: never log or persist it
/// outside the broker's own open-offer state.
#[derive(Clone)]
pub struct ElicitationRequestRecord {
    /// Body-free hook record appended before the offer opens.
    pub hook_record: HarnessHookRecord,
    /// Identity, offered actions (`accept`/`decline`/`cancel`) and deadline of the offer.
    pub permission_record: PermissionRequestRecord,
    /// Standard ACP v1 `elicitation/create` params (`mode: "form"`).
    pub acp_params: Value,
    /// Nexus agent the offer is attributed to (the Gateway matches subscribers on it).
    pub agent_id: String,
}

impl std::fmt::Debug for ElicitationRequestRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Prompt bodies stay out of logs.
        f.debug_struct("ElicitationRequestRecord")
            .field("request_id", &self.permission_record.request_id)
            .field("session_id", &self.permission_record.session_id)
            .field("runtime_id", &self.permission_record.runtime_id)
            .field("agent_id", &self.agent_id)
            .finish_non_exhaustive()
    }
}

/// Key-only history for one live terminal incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperatorInputObservation {
    Unavailable,
    Observed {
        incarnation: u64,
        last_key_input_at: Option<std::time::Instant>,
    },
}

/// Observe a runtime's terminal. Daemon writes never count as attached key input.
pub type OperatorInputProbe =
    std::sync::Arc<dyn Fn(&str) -> OperatorInputObservation + Send + Sync>;

/// Native question settlement and its body-free evidence. This also vetoes a Lens write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeElicitationResolution {
    /// True only with a causally specific native signal that the vendor's own timer dismissed
    /// the question. Codex's protocol carries none today, so its producer never sets it.
    pub gave_up: bool,
    pub evidence: nexus_contracts::hook_decisions::NativeResolutionEvidence,
}

/// Publish the native settlement and the write veto together for a single offer.
pub type NativeElicitationSignal = std::sync::Arc<Mutex<Option<NativeElicitationResolution>>>;

/// Operator decision port for structured-harness question forms (T-465). A timeout, dismissal or
/// retirement is an error or a `Cancelled` outcome, never a fabricated answer.
#[async_trait]
pub trait ElicitationBrokerPort: Send + Sync {
    async fn request_elicitation(
        &self,
        request: ElicitationRequestRecord,
    ) -> Result<ElicitationDecisionOutcome, HookPortError>;

    /// As [`request_elicitation`](Self::request_elicitation), refusing to open (or admit an
    /// answer for) the offer once the harness resolved the request natively and set `resolved`.
    async fn request_elicitation_unless_resolved(
        &self,
        request: ElicitationRequestRecord,
        resolved: NativeElicitationSignal,
    ) -> Result<ElicitationDecisionOutcome, HookPortError> {
        let _ = resolved;
        self.request_elicitation(request).await
    }

    /// The harness resolved `request_id` natively; dismiss its open offer. Returns `true` when
    /// this call settled it.
    fn settle_native_elicitation(&self, _request_id: &str) -> bool {
        false
    }

    /// The adapter can no longer answer `request_id`; retire its offer without an answer.
    fn retire_offer(&self, _request_id: &str) -> bool {
        false
    }
}

/// Outcome delivered to a blocking elicitation hook waiter (`elicitation/create`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ElicitationDecisionOutcome {
    Answered {
        action: String,
        content: Option<Value>,
        answered_by: String,
    },
    Cancelled {
        reason: DecisionCancelReason,
        answered_by: String,
    },
}

/// Translated synchronous hook request ready for durable broker admission.
#[derive(Debug, Clone)]
pub enum TranslatedHookRequest {
    Permission {
        hook_record: HarnessHookRecord,
        permission_record: PermissionRequestRecord,
        acp_params: Value,
    },
    Elicitation {
        hook_record: HarnessHookRecord,
        permission_record: PermissionRequestRecord,
        acp_params: Value,
    },
}

/// Per-harness synchronous request-hook translator (`PermissionRequest`, `Elicitation`, etc.).
///
/// Concrete harness crates implement this trait so the daemon broker (`hook_decisions`) stays
/// strictly harness-agnostic behind `nexus-harness-core`.
pub trait SynchronousHookTranslator: Send + Sync {
    /// Stable harness identifier owned by this translator (e.g. `"claude"`).
    fn harness_id(&self) -> &'static str;

    /// Translate one synchronous hook `(event, payload)` into a strictly body-free
    /// [`HarnessHookRecord`], a normalized [`PermissionRequestRecord`], and standard ACP v1
    /// `params` (zero `_nexus/*` extensions).
    #[allow(clippy::too_many_arguments)]
    fn translate_request(
        &self,
        event: &str,
        payload: &Value,
        session_id: &str,
        runtime_id: &str,
        request_id: &str,
        recorded_at_ms: u64,
        deadline_ms: Option<u64>,
    ) -> Result<TranslatedHookRequest, String>;

    /// Format a settled permission outcome into the harness's native stdout hook output JSON
    /// (e.g. `{"hookSpecificOutput": ...}`), or `None` for empty-stdout terminal fallback.
    fn format_permission_output(
        &self,
        event: &str,
        original_payload: &Value,
        outcome: &PermissionDecisionOutcome,
    ) -> Option<Value>;

    /// Format a settled elicitation outcome into the harness's native stdout hook output JSON
    /// (e.g. `{"hookSpecificOutput": ...}`), or `None` for empty-stdout terminal fallback.
    fn format_elicitation_output(
        &self,
        event: &str,
        original_payload: &Value,
        outcome: &ElicitationDecisionOutcome,
    ) -> Option<Value>;
}
