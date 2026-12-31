//! Turn-completion rendezvous for headed Codex app-server sessions.
//!
//! `turn/start` returns a `TurnStartResponse`, but headed Codex inbox delivery is not complete
//! until the harness turn reaches `turn/completed` or `error`. Bus batches wait on this rendezvous
//! before the realtime loop marks stored rows delivered. Direct operator prompts return after
//! `turn/start` acceptance; the notification forwarder still owns progress/completion for observe
//! consumers. Direct operator prompts return after `turn/start` acceptance, while native active
//! turn ids keep the daemon's durable prompt boundary queue held until completion. Explicit steer
//! requests use the same runtime ids through a separate control path.

use nexus_common::input_receipt::{
    exact_normalized_match, matches_input_with_kind, normalize_line_endings,
    row_is_fresh_for_pending, sha256_hex_parts, InputReceiptKind, RowIdentityFence, RowTimestamp,
};

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use nexus_contracts::events::WsEvent;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{AgentUpdateKind, TurnObservation, TurnObservationStamp, TurnState};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::jsonrpc::{CodexRpcError, Notification};
use super::protocol::method;
use super::provider_limit::turn_error_will_retry;

const RECENT_COMPLETIONS_LIMIT: usize = 128;
const RECENT_RECEIPTS_LIMIT: usize = 128;
const ACCEPTED_ECHO_LIMIT: usize = 128;
const ACCEPTED_INPUT_RECEIPT_LIMIT: usize = 128;

type TurnKey = (String, String);
type AcceptedInputKey = (String, String, InputKey);

#[derive(Clone, Eq, Hash, PartialEq)]
enum InputKey {
    Bus(Vec<String>),
    Exact(String),
}

impl InputKey {
    fn new(kind: &InputReceiptKind, text: &str) -> Self {
        match kind {
            InputReceiptKind::BusEnvelope { expected_ids } if !expected_ids.is_empty() => {
                Self::Bus(expected_ids.clone())
            }
            InputReceiptKind::BusEnvelope { .. } | InputReceiptKind::ExactPrompt => {
                Self::Exact(normalize_line_endings(text).into_owned())
            }
        }
    }
}

/// One user-message entry (`user_message` or `item_completed` `UserMessage`) read from Codex's
/// rollout `.jsonl`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RolloutUserMessageRow {
    pub id: Option<String>,
    pub text: String,
    pub raw_timestamp: Option<String>,
    pub timestamp: Option<RowTimestamp>,
    pub end_offset: u64,
    pub file_id: Option<String>,
    pub(super) turn_id: Option<String>,
    pub(super) thread_id: Option<String>,
}

impl RolloutUserMessageRow {
    fn fresh_for_input(
        &self,
        file_id: Option<&str>,
        offset: u64,
        registered_ns: i128,
        kind: &InputReceiptKind,
    ) -> bool {
        if row_is_fresh_for_pending(
            file_id,
            offset,
            registered_ns,
            self.file_id.as_deref(),
            self.end_offset,
            self.timestamp,
        ) {
            return true;
        }
        // A native append stamped .123Z can follow registration at .123875Z.
        // Compare at the written precision only for an identified append. The
        // tracker checks the thread and binds the explicit turn before credit.
        matches!(kind, InputReceiptKind::ExactPrompt)
            && file_id.is_some()
            && file_id == self.file_id.as_deref()
            && self.end_offset > offset
            && self.thread_id.is_some()
            && self.turn_id.is_some()
            && self.raw_timestamp.as_deref().is_some_and(|raw| {
                raw.split_once('.').is_some_and(|(_, fraction)| {
                    fraction.bytes().take_while(u8::is_ascii_digit).count() == 3
                })
            })
            && self.timestamp.is_some_and(|ts| {
                ts.unix_ns.div_euclid(1_000_000) == registered_ns.div_euclid(1_000_000)
            })
    }

    fn row_identity(&self) -> String {
        if self.id.is_some() || self.raw_timestamp.is_some() {
            sha256_hex_parts(&[
                "codex-row",
                self.id.as_deref().unwrap_or(""),
                self.raw_timestamp.as_deref().unwrap_or(""),
                normalize_line_endings(&self.text).as_ref(),
            ])
        } else {
            sha256_hex_parts(&[
                "codex-pos",
                self.file_id.as_deref().unwrap_or("none"),
                &self.end_offset.to_string(),
                normalize_line_endings(&self.text).as_ref(),
            ])
        }
    }
}

#[derive(Default)]
struct Inner {
    phase: OwnerPhase,
    // Close new input admission without discarding the native facts/authority needed to stop it.
    retiring: bool,
    // Independent of optional model overrides: an admitted start may outlive its caller.
    queued_start_unsettled: bool,
    telemetry: super::telemetry::State,
    model_switch: super::model_switch::State,
    account_telemetry: super::account_telemetry::State,
    native_revision: u64,
    fact_revision: u64,
    disconnected: bool,
    idle_threads: HashSet<String>,
    /// Latest native active turn observed for each Codex thread. This is routing authority for
    /// explicit `turn/steer`; UI run ids and daemon prompt rows never populate it.
    active_turn_ids: HashMap<String, String>,
    /// Bounded recent native terminals. Responses can arrive after more than one terminal;
    /// serial receipt settlement must neither replace these facts nor revive their turns.
    native_terminals: HashSet<TurnKey>,
    native_terminal_order: VecDeque<TurnKey>,
    waiters: HashMap<TurnKey, Vec<oneshot::Sender<CodexTurnCompletion>>>,
    completed: HashMap<TurnKey, CodexTurnCompletion>,
    completed_order: VecDeque<TurnKey>,
    // Projected terminals, after all earlier native input records have been processed. Raw
    // reader terminals are too early: an input receipt can still be behind a blocked sink.
    input_closed_turns: HashSet<TurnKey>,
    input_closed_order: VecDeque<TurnKey>,
    receipt_waiters: HashMap<TurnKey, Vec<oneshot::Sender<CodexTurnCompletion>>>,
    receipts: HashMap<TurnKey, CodexTurnCompletion>,
    receipt_order: VecDeque<TurnKey>,
    next_accepted_id: u64,
    accepted_events: HashMap<String, VecDeque<AcceptedEvent>>,
    accepted_user_input_echo_queue: HashMap<String, VecDeque<PendingAcceptedUserInputEcho>>,
    accepted_user_input_echoes: HashMap<String, VecDeque<AcceptedUserInputEcho>>,
    cancelled_user_input_echo_queue: HashMap<String, VecDeque<CancelledQueuedUserInputEcho>>,
    cancelled_user_input_echoes: HashMap<String, VecDeque<CancelledUserInputEcho>>,
    rollout_sources: HashMap<String, (Option<PathBuf>, Option<PathBuf>)>,
    rollout_row_fences: HashMap<String, RowIdentityFence>,
    rollout_wake: Arc<tokio::sync::Notify>,
    next_accepted_input_receipt_waiter_id: u64,
    accepted_input_receipt_waiters: HashMap<AcceptedInputKey, Vec<AcceptedInputReceiptWaiter>>,
    accepted_input_receipts: HashMap<AcceptedInputKey, ()>,
    accepted_input_receipt_order: VecDeque<AcceptedInputKey>,
    model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(reporting) = self.model_reporting.take() {
            reporting.sink().revoke();
        }
    }
}

#[derive(Default)]
enum OwnerPhase {
    #[default]
    Legacy,
    Provisional(Option<String>),
    Published(String),
    Revoked,
}

#[derive(Default)]
struct Registry {
    legacy: Inner,
    next_owner: u64,
    owners: HashMap<u64, Inner>,
    on_account_updated: Option<Arc<dyn Fn(&str) + Send + Sync>>,
}

struct OwnerLease {
    id: u64,
    observation_id: String,
    registry: Weak<Mutex<Registry>>,
    revoked: CancellationToken,
}

impl Drop for OwnerLease {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let mut registry = registry.lock().unwrap();
            registry.owners.remove(&self.id);
        }
    }
}

struct TrackerGuard<'a> {
    registry: MutexGuard<'a, Registry>,
    owner: Option<u64>,
}

impl Deref for TrackerGuard<'_> {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        match self.owner {
            Some(id) => &self.registry.owners[&id],
            None => &self.registry.legacy,
        }
    }
}

impl DerefMut for TrackerGuard<'_> {
    fn deref_mut(&mut self) -> &mut Inner {
        match self.owner {
            Some(id) => self.registry.owners.get_mut(&id).unwrap(),
            None => &mut self.registry.legacy,
        }
    }
}

struct AcceptedEvent {
    id: u64,
    events: Arc<dyn EventSink>,
    event: WsEvent,
    boundary: AcceptedEventBoundary,
    input: Option<InputKey>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AcceptedEventBoundary {
    AnyTurnNotification,
    NativeUserInput,
}

struct AcceptedUserInputEcho {
    turn_id: String,
    text: String,
    receipt_kind: InputReceiptKind,
    rollout_after_offset: u64,
    rollout_file_id: Option<String>,
    registered_at_ns: i128,
    rollout_confirmed: bool,
    notification_suppressed: bool,
}

struct CancelledUserInputEcho {
    turn_id: String,
    text: String,
    receipt_kind: InputReceiptKind,
}

struct CancelledQueuedUserInputEcho {
    text: String,
    receipt_kind: InputReceiptKind,
}

struct PendingAcceptedUserInputEcho {
    id: u64,
    text: String,
    receipt_kind: InputReceiptKind,
    rollout_after_offset: u64,
    rollout_file_id: Option<String>,
    registered_at_ns: i128,
    rollout_confirmed: bool,
    /// Explicit native `(turn_id, row_identity)` pairs observed on fresh matching rollout rows
    /// while this entry was still unbound (before RPC response). None of these credit delivery,
    /// fence the row, or consume the queued `accepted_event` until binding reconciles `turn_id`.
    preconfirmed_turn_rows: Vec<(String, String)>,
    notification_suppressed: bool,
}

struct AcceptedInputReceiptWaiter {
    id: u64,
    tx: oneshot::Sender<()>,
}

struct AcceptedInputReceiptRegistration {
    tracker: CodexTurnTracker,
    key: AcceptedInputKey,
    id: u64,
    rx: oneshot::Receiver<()>,
}

impl Drop for AcceptedInputReceiptRegistration {
    fn drop(&mut self) {
        self.tracker
            .remove_accepted_input_receipt_waiter(&self.key, self.id);
    }
}

/// Shared tracker that lets the app-server transport wait for forwarder-observed turn completion.
#[derive(Clone)]
pub struct CodexTurnTracker {
    inner: Arc<Mutex<Registry>>,
    owner: Option<Arc<OwnerLease>>,
}

impl Default for CodexTurnTracker {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Registry::default())),
            owner: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CodexTurnFailure {
    pub thread_id: String,
    pub turn_id: String,
    pub params: Value,
}

#[derive(Debug, Clone, PartialEq)]
enum CodexTurnCompletion {
    Completed,
    Failed(CodexTurnFailure),
}

/// Error returned when a headed Codex turn does not report successful completion.
#[derive(Debug, Clone, PartialEq)]
pub enum CodexTurnWaitError {
    InputReceiptUnavailable {
        thread_id: String,
        turn_id: String,
    },
    Timeout {
        thread_id: String,
        turn_id: String,
        timeout: Duration,
    },
    Failed(CodexTurnFailure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedAcceptedEvent {
    thread_id: String,
    id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueuedAcceptedUserInputEcho {
    thread_id: String,
    id: u64,
}

impl std::fmt::Display for CodexTurnWaitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::InputReceiptUnavailable { thread_id, turn_id } => format!(
                    "codex input receipt unavailable for {thread_id}/{turn_id}; delivery is unconfirmed"
                ),
                Self::Timeout {
                    thread_id,
                    turn_id,
                    timeout,
                } => format!(
                    "timed out waiting for codex turn {thread_id}/{turn_id} to complete after {}s",
                    timeout.as_secs()
                ),
                Self::Failed(failure) => format!(
                    "codex turn {}/{} failed",
                    failure.thread_id, failure.turn_id
                ),
            }
        )
    }
}

impl std::error::Error for CodexTurnWaitError {}

impl CodexTurnTracker {
    fn lock(&self, thread_id: &str) -> TrackerGuard<'_> {
        let registry = self.inner.lock().unwrap();
        let owner = self.owner.as_ref().map(|owner| owner.id).or_else(|| {
            let mut matches = registry.owners.iter().filter_map(|(id, state)| {
                matches!(&state.phase, OwnerPhase::Published(thread) if thread == thread_id)
                    .then_some(*id)
            });
            let first = matches.next()?;
            matches.next().is_none().then_some(first)
        });
        TrackerGuard { registry, owner }
    }

    pub(super) fn new_owner_with_reporting(
        &self,
        thread: Option<String>,
        model_reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> Self {
        let mut registry = self.inner.lock().unwrap();
        registry.next_owner += 1;
        let id = registry.next_owner;
        let mut inner = Inner::default();
        inner.phase = OwnerPhase::Provisional(thread);
        inner.model_reporting = model_reporting;
        registry.owners.insert(id, inner);
        Self {
            inner: self.inner.clone(),
            owner: Some(Arc::new(OwnerLease {
                id,
                observation_id: nexus_common::new_binding_id(),
                registry: Arc::downgrade(&self.inner),
                revoked: CancellationToken::new(),
            })),
        }
    }

    pub(super) fn same_owner(&self, other: &Self) -> bool {
        match (&self.owner, &other.owner) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    pub(super) fn publish_owner(&self, thread: &str) -> bool {
        let mut inner = self.lock(thread);
        if inner.disconnected {
            return false;
        }
        match &inner.phase {
            OwnerPhase::Provisional(expected)
                if expected.as_deref().is_none_or(|id| id == thread) => {}
            _ => return false,
        }
        if let Some(reporting) = inner.model_reporting.as_ref() {
            if !reporting.sink().bind_native_root(thread) {
                return false;
            }
        }
        inner.active_turn_ids.retain(|id, _| id == thread);
        inner.idle_threads.retain(|id| id == thread);
        inner.native_terminals.retain(|(id, _)| id == thread);
        inner.native_terminal_order.retain(|(id, _)| id == thread);
        inner.phase = OwnerPhase::Published(thread.to_string());
        inner.fact_revision += 1;
        true
    }

    pub(super) fn revoke_owner(&self) {
        if let Some(owner) = &self.owner {
            let mut inner = self.lock("");
            if !matches!(inner.phase, OwnerPhase::Revoked) {
                inner.phase = OwnerPhase::Revoked;
                inner.fact_revision += 1;
            }
            owner.revoked.cancel();
            if let Some(reporting) = &inner.model_reporting {
                reporting.sink().revoke();
            }
        }
    }

    /// Check the captured model/native pair while native revocation remains excluded.
    pub(super) fn with_model_binding<T>(
        &self,
        thread: &str,
        reporting: &nexus_agent::adapter::NativeModelReporting,
        f: impl FnOnce(&str) -> T,
    ) -> Option<T> {
        let _owner = self.owner.as_ref()?;
        let inner = self.lock(thread);
        if !inner.model_reporting.as_ref()?.same_owner(reporting) {
            return None;
        }
        if inner.disconnected
            || !matches!(&inner.phase, OwnerPhase::Published(current) if current == thread)
        {
            return None;
        }
        if !reporting
            .sink()
            .accepts_profile(reporting.profile().identity())
        {
            return None;
        }
        Some(f(thread))
    }

    /// Re-attach a fresh model observer to a still-live published Codex thread ONLY when its prior
    /// observer is absent or closed. Never replaces an already-active observer.
    pub(super) fn reattach_model_reporting(
        &self,
        thread: &str,
        reporting: nexus_agent::adapter::NativeModelReporting,
    ) -> bool {
        if self.owner.is_none() {
            return false;
        }
        let mut inner = self.lock(thread);
        if inner.disconnected
            || !matches!(&inner.phase, OwnerPhase::Published(current) if current == thread)
        {
            return false;
        }
        if inner.model_reporting.as_ref().is_some_and(|existing| {
            existing
                .sink()
                .accepts_profile(existing.profile().identity())
        }) {
            return false;
        }
        if !reporting.sink().bind_native_root(thread) {
            return false;
        }
        inner.model_reporting = Some(reporting);
        true
    }

    /// A setup or post-publish deferred-reconciliation response belongs only to the
    /// live provisional or published owner for `thread` (never a revoked or foreign owner).
    pub(super) fn observe_reconcile_model(&self, thread: &str, result: &Value) -> bool {
        let mut inner = self.lock(thread);
        let phase_ok = matches!(
            &inner.phase,
            OwnerPhase::Provisional(expected) if expected.as_deref().is_none_or(|id| id == thread)
        ) || matches!(&inner.phase, OwnerPhase::Published(root) if root == thread);
        if inner.disconnected || !phase_ok {
            return false;
        }
        if result.pointer("/thread/id").and_then(Value::as_str) == Some(thread) {
            inner.model_switch.model_provider = result["modelProvider"]
                .as_str()
                .filter(|provider| !provider.trim().is_empty())
                .map(str::to_owned);
        }
        let Some(value) = super::model_reporting::decode_configured(result, thread) else {
            return inner.model_reporting.is_none();
        };
        if let nexus_contracts::model_report::ModelEvidenceValue::Observed(observation) = &value {
            inner
                .model_switch
                .observe(observation, result["reasoningEffort"].as_str());
        }
        let Some(reporting) = inner.model_reporting.as_ref() else {
            return true;
        };
        reporting.sink().bind_native_root(thread)
            && reporting
                .sink()
                .observe(nexus_contracts::model_report::NativeModelUpdate {
                    native_session_id: thread.into(),
                    field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                    value,
                })
    }

    /// A setup response belongs only to the provisional connection that submitted it.
    pub(super) fn observe_setup_model(&self, thread: &str, result: &Value) -> bool {
        let mut inner = self.lock(thread);
        if inner.disconnected
            || !matches!(&inner.phase, OwnerPhase::Provisional(expected) if expected.as_deref().is_none_or(|id| id == thread))
        {
            return false;
        }
        if result.pointer("/thread/id").and_then(Value::as_str) == Some(thread) {
            inner.model_switch.model_provider = result["modelProvider"]
                .as_str()
                .filter(|provider| !provider.trim().is_empty())
                .map(str::to_owned);
        }
        let Some(value) = super::model_reporting::decode_configured(result, thread) else {
            return inner.model_reporting.is_none();
        };
        if let nexus_contracts::model_report::ModelEvidenceValue::Observed(observation) = &value {
            inner
                .model_switch
                .observe(observation, result["reasoningEffort"].as_str());
        }
        let Some(reporting) = inner.model_reporting.as_ref() else {
            return true;
        };
        reporting.sink().bind_native_root(thread)
            && reporting
                .sink()
                .observe(nexus_contracts::model_report::NativeModelUpdate {
                    native_session_id: thread.into(),
                    field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                    value,
                })
    }

    pub(super) fn is_revoked(&self) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.revoked.is_cancelled())
    }

    pub(super) async fn revoked(&self) {
        match &self.owner {
            Some(owner) => owner.revoked.cancelled().await,
            None => std::future::pending().await,
        }
    }

    pub(super) fn begin_retirement(&self) -> bool {
        let mut inner = self.lock("");
        if self.owner.is_none() || !matches!(inner.phase, OwnerPhase::Published(_)) {
            return false;
        }
        inner.retiring = true;
        true
    }

    pub(super) fn queued_start_settled(&self) -> bool {
        !self.lock("").queued_start_unsettled
    }

    /// Preserve ambiguous admission on cancellation/unknown acknowledgement. A matching native
    /// turn ID is installed before clearing this fence, including when retirement is underway.
    pub(super) fn finish_queued_start(
        &self,
        thread: &str,
        result: &Result<Option<String>, CodexRpcError>,
    ) {
        let mut inner = self.lock(thread);
        match result {
            Ok(Some(turn)) if !turn.is_empty() => {
                if !matches!(inner.phase, OwnerPhase::Revoked)
                    && !inner
                        .native_terminals
                        .contains(&(thread.to_owned(), turn.clone()))
                    && !inner.active_turn_ids.contains_key(thread)
                {
                    record_active(&mut inner, thread, turn);
                }
                inner.queued_start_unsettled = false;
            }
            Err(CodexRpcError::Rpc { .. }) => inner.queued_start_unsettled = false,
            _ => {}
        }
    }

    pub(super) fn admit_interrupt<T>(
        &self,
        thread: &str,
        turn: &str,
        submit: impl FnOnce() -> Result<T, CodexRpcError>,
    ) -> Result<T, CodexRpcError> {
        let inner = self.lock(thread);
        if inner.disconnected
            || !matches!(&inner.phase, OwnerPhase::Published(root) if root == thread)
        {
            return Err(CodexRpcError::Closed);
        }
        if inner.active_turn_ids.get(thread).map(String::as_str) != Some(turn) {
            return Err(CodexRpcError::NotAdmitted(
                "native turn is no longer active",
            ));
        }
        submit()
    }

    pub(super) fn admit<T>(
        &self,
        submit: impl FnOnce() -> Result<T, CodexRpcError>,
    ) -> Result<T, CodexRpcError> {
        let inner = self.lock("");
        if inner.retiring || inner.disconnected || !matches!(inner.phase, OwnerPhase::Published(_))
        {
            return Err(CodexRpcError::Closed);
        }
        // start_send is local SplitSink admission, not a wire or native acknowledgement.
        submit()
    }

    pub(super) fn admit_setup<T>(
        &self,
        submit: impl FnOnce() -> Result<T, CodexRpcError>,
    ) -> Result<T, CodexRpcError> {
        let inner = self.lock("");
        if !matches!(inner.phase, OwnerPhase::Provisional(_)) {
            return Err(CodexRpcError::Closed);
        }
        submit()
    }

    /// Admit a launch-config reconciliation RPC (`thread/loaded/list`, `thread/resume`,
    /// `thread/archive`, `thread/unarchive`) on either a provisional setup owner or a live
    /// published owner bound to the exact target thread (T-997 R2). Revoked or disconnected
    /// owners fail closed with [`CodexRpcError::Closed`].
    pub(super) fn admit_reconcile<T>(
        &self,
        thread: Option<&str>,
        submit: impl FnOnce() -> Result<T, CodexRpcError>,
    ) -> Result<T, CodexRpcError> {
        let inner = self.lock(thread.unwrap_or(""));
        let phase_ok = match &inner.phase {
            OwnerPhase::Provisional(expected) => thread
                .zip(expected.as_deref())
                .is_none_or(|(t, exp)| t == exp),
            OwnerPhase::Published(root) => {
                !inner.disconnected && thread.is_none_or(|t| root == t)
            }
            OwnerPhase::Revoked | OwnerPhase::Legacy => false,
        };
        if !phase_ok {
            return Err(CodexRpcError::Closed);
        }
        submit()
    }

    pub(super) fn with_switch_state<T>(
        &self,
        thread: &str,
        f: impl FnOnce(&mut super::model_switch::State) -> T,
    ) -> Option<T> {
        Some(f(&mut self.published_state(thread)?.model_switch))
    }

    fn published_state(&self, thread: &str) -> Option<TrackerGuard<'_>> {
        let inner = self.lock(thread);
        if inner.disconnected
            || !matches!(&inner.phase,OwnerPhase::Published(root) if root == thread)
        {
            return None;
        }
        Some(inner)
    }

    pub(super) fn admit_queued_start(
        &self,
        thread: &str,
        params: Value,
        submit: &mut dyn FnMut(&Value) -> Result<(), CodexRpcError>,
    ) -> Result<Option<super::model_switch::Request>, CodexRpcError> {
        let mut inner = self.published_state(thread).ok_or(CodexRpcError::Closed)?;
        if inner.retiring || inner.queued_start_unsettled {
            return Err(CodexRpcError::NotAdmitted(
                "Codex binding is retiring or a prior native start remains unsettled",
            ));
        }
        // A TUI can open a native turn after the initial boundary check while our writer waits.
        let active = inner.active_turn_ids.contains_key(thread);
        let selected = inner.model_switch.admit_start(params, active, submit)?;
        inner.queued_start_unsettled = true;
        Ok(selected)
    }

    pub(super) fn admit_settings_update(
        &self,
        thread: &str,
        id: u64,
        submit: &mut dyn FnMut(&Value) -> Result<(), CodexRpcError>,
    ) -> Result<(), CodexRpcError> {
        let mut inner = self.published_state(thread).ok_or(CodexRpcError::Closed)?;
        if inner.retiring {
            return Err(CodexRpcError::Closed);
        }
        if inner.queued_start_unsettled
            || inner.active_turn_ids.contains_key(thread)
            || !inner.idle_threads.contains(thread)
        {
            return Err(CodexRpcError::NotAdmitted(
                super::transport::SETTINGS_WAIT_IDLE,
            ));
        }
        inner.model_switch.admit_settings(id, thread, submit)
    }

    pub(super) fn confirm_settings_update(
        &self,
        thread: &str,
        id: u64,
        fence: u64,
        result: &Value,
    ) -> bool {
        let Some((observation, effort)) =
            super::model_reporting::decode_configured_readback(result, thread)
        else {
            return false;
        };
        let Some(mut inner) = self.published_state(thread) else {
            return false;
        };
        if inner.retiring
            || !inner
                .model_switch
                .confirm_settings(id, fence, &observation, effort.as_deref())
        {
            return false;
        }
        if let Some(reporting) = inner.model_reporting.as_ref() {
            reporting
                .sink()
                .observe(nexus_contracts::model_report::NativeModelUpdate {
                    native_session_id: thread.into(),
                    field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                    value: nexus_contracts::model_report::ModelEvidenceValue::Observed(observation),
                });
        }
        true
    }

    pub(super) fn capture_configured_readback(
        &self,
        thread: &str,
        request: &super::model_switch::Request,
        native_turn: &str,
    ) -> Option<super::model_switch::ConfiguredReadback> {
        self.published_state(thread)?
            .model_switch
            .capture_configured_readback(request, native_turn)
    }

    pub(super) fn admit_configured_readback(
        &self,
        thread: &str,
        snapshot: &super::model_switch::ConfiguredReadback,
        submit: &mut dyn FnMut() -> Result<(), CodexRpcError>,
    ) -> Result<(), CodexRpcError> {
        let inner = self.published_state(thread).ok_or(CodexRpcError::Closed)?;
        if !inner.model_switch.readback_is_current(snapshot) {
            return Err(CodexRpcError::Closed);
        }
        submit()
    }

    pub(super) fn finish_configured_readback(
        &self,
        thread: &str,
        snapshot: &super::model_switch::ConfiguredReadback,
        result: Option<&Value>,
    ) {
        let decoded = result
            .and_then(|value| super::model_reporting::decode_configured_readback(value, thread));
        let Some(mut inner) = self.published_state(thread) else {
            return;
        };
        let Some((observation, effort)) = decoded else {
            inner.model_switch.retire_configured_readback(snapshot);
            return;
        };
        if !inner.model_switch.observe_configured_readback(
            snapshot,
            &observation,
            effort.as_deref(),
        ) {
            inner.model_switch.retire_configured_readback(snapshot);
            return;
        }
        if let Some(reporting) = inner.model_reporting.as_ref() {
            reporting
                .sink()
                .observe(nexus_contracts::model_report::NativeModelUpdate {
                    native_session_id: thread.into(),
                    field: nexus_contracts::model_report::ModelEvidenceField::Configured,
                    value: nexus_contracts::model_report::ModelEvidenceValue::Observed(observation),
                });
        }
    }

    pub(super) fn native_revision(&self) -> u64 {
        self.lock("").native_revision
    }

    /// Snapshot this incarnation's native facts, separate from request-admission revisions.
    pub(super) fn observe_turn(&self, thread: &str) -> TurnObservation {
        let Some(owner) = &self.owner else {
            return TurnObservation::default();
        };
        let inner = self.lock(thread);
        TurnObservation {
            state: if inner.disconnected {
                TurnState::Unavailable
            } else {
                match &inner.phase {
                    OwnerPhase::Revoked => TurnState::Unavailable,
                    OwnerPhase::Published(expected) if expected == thread => {
                        if inner.active_turn_ids.contains_key(thread) {
                            TurnState::NativeOpen
                        } else if inner.idle_threads.contains(thread) {
                            TurnState::VerifiedIdle
                        } else {
                            TurnState::Unknown
                        }
                    }
                    _ => TurnState::Unknown,
                }
            },
            stamp: Some(TurnObservationStamp {
                owner: owner.observation_id.clone(),
                revision: inner.fact_revision,
            }),
            ..Default::default()
        }
    }

    pub(super) fn observe_disconnect(&self) {
        let mut inner = self.lock("");
        if !inner.disconnected {
            inner.disconnected = true;
            inner.fact_revision += 1;
        }
        if let Some(reporting) = &inner.model_reporting {
            reporting.sink().revoke();
        }
    }

    /// A validated matching resume or successful fresh thread creation can prove idle only
    /// if no newer native notification arrived while that setup request was pending.
    pub(super) fn seed_idle(&self, thread: &str, before: u64) {
        let mut inner = self.lock(thread);
        let phase_ok = matches!(inner.phase, OwnerPhase::Provisional(_))
            || (!inner.disconnected
                && matches!(&inner.phase, OwnerPhase::Published(root) if root == thread));
        if !thread.is_empty()
            && phase_ok
            && inner.native_revision == before
            && !inner.active_turn_ids.contains_key(thread)
            && inner.idle_threads.insert(thread.to_string())
        {
            inner.fact_revision += 1;
        }
    }

    pub(super) fn apply_steer_response(&self, thread: &str, turn: Option<&str>, before: u64) {
        let mut inner = self.lock(thread);
        if matches!(inner.phase, OwnerPhase::Revoked) || inner.native_revision != before {
            return;
        }
        match turn {
            Some(turn)
                if !inner
                    .native_terminals
                    .contains(&(thread.to_string(), turn.to_string())) =>
            {
                record_active(&mut inner, thread, turn);
            }
            None => {
                clear_authority(&mut inner, thread);
            }
            _ => {}
        }
    }

    pub(super) fn select_thread(&self, thread: &str) -> bool {
        let mut inner = self.lock(thread);
        match &inner.phase {
            OwnerPhase::Provisional(expected)
                if expected.as_deref().is_none_or(|id| id == thread) =>
            {
                inner.phase = OwnerPhase::Provisional(Some(thread.to_string()));
                true
            }
            _ => false,
        }
    }

    pub(super) fn seed_resume(&self, thread: &str, turn: Option<&str>, before: u64) {
        let mut inner = self.lock(thread);
        let phase_ok = matches!(inner.phase, OwnerPhase::Provisional(_))
            || (!inner.disconnected
                && matches!(&inner.phase, OwnerPhase::Published(root) if root == thread));
        if phase_ok && inner.native_revision == before {
            if let Some(turn) = turn {
                if !inner
                    .native_terminals
                    .contains(&(thread.to_string(), turn.to_string()))
                {
                    if !inner.active_turn_ids.contains_key(thread) {
                        record_active(&mut inner, thread, turn);
                    }
                }
            }
        }
    }

    pub fn set_account_updated_hook(&self, hook: Arc<dyn Fn(&str) + Send + Sync>) {
        self.inner.lock().unwrap().on_account_updated = Some(hook);
    }

    pub(super) fn ingest_native(&self, note: &Notification) {
        if note.id.is_some() {
            return;
        }
        if matches!(
            note.method.as_str(),
            "account/rateLimits/updated" | "account/updated"
        ) {
            // These native account-wide notifications have no threadId. They belong to this
            // connection's captured reporter, never to a late/current registry lookup or turn.
            if note.params.get("threadId").is_some() {
                return;
            }
            let mut inner = self.lock("");
            let root = match &inner.phase {
                OwnerPhase::Published(root) if !inner.disconnected => root.clone(),
                _ => return,
            };
            let mut account_hook = None;
            if note.method == "account/updated" {
                inner.model_switch.account_updated();
                account_hook = inner.registry.on_account_updated.clone();
            }
            if let Some(reporting) = inner.model_reporting.clone() {
                inner.account_telemetry.ingest(note, &root, &reporting);
            }
            drop(inner);
            if let Some(hook) = account_hook {
                hook(&root);
            }
            return;
        }
        let Some(thread) = note.params.get("threadId").and_then(Value::as_str) else {
            return;
        };
        let mut inner = self.lock(thread);
        match &inner.phase {
            OwnerPhase::Revoked => return,
            OwnerPhase::Published(expected) if expected != thread => return,
            OwnerPhase::Provisional(Some(expected)) if expected != thread => return,
            _ => {}
        }
        if matches!(&inner.phase, OwnerPhase::Published(expected) if expected == thread)
            && !inner.disconnected
        {
            match note.method.as_str() {
                "thread/settings/updated" => {
                    if let Some(observation) = super::model_switch::State::settings(note, thread) {
                        inner.model_switch.observe(
                            &observation,
                            note.params
                                .pointer("/threadSettings/effort")
                                .and_then(Value::as_str),
                        );
                        if let Some(reporting) = inner.model_reporting.as_ref() {
                            reporting
                                .sink()
                                .observe(nexus_contracts::model_report::NativeModelUpdate {
                                native_session_id: thread.into(),
                                field:
                                    nexus_contracts::model_report::ModelEvidenceField::Configured,
                                value: nexus_contracts::model_report::ModelEvidenceValue::Observed(
                                    observation,
                                ),
                            });
                        }
                    }
                    return;
                }
                "model/rerouted" => {
                    inner.model_switch.reroute(note);
                    return;
                }
                _ => {}
            }
            if let Some(reporting) = inner.model_reporting.clone() {
                inner.telemetry.ingest(note, thread, &reporting);
            }
        }
        // Thread-level status and teardown notifications carry no turnId but authoritatively
        // close any tracked active turn (for example `systemError` after cyber_policy, or
        // `notLoaded` / `thread/archived` / `thread/closed` during cold reload).
        match note.method.as_str() {
            method::THREAD_STATUS_CHANGED => {
                match note.params.pointer("/status/type").and_then(Value::as_str) {
                    Some("idle") => {
                        inner.native_revision = inner.native_revision.wrapping_add(1);
                        if let Some(active) = inner.active_turn_ids.get(thread).cloned() {
                            self.record_native_terminal(&mut inner, thread, &active);
                        } else if inner.idle_threads.insert(thread.to_string()) {
                            inner.fact_revision += 1;
                        }
                    }
                    Some("systemError" | "notLoaded") => {
                        inner.native_revision = inner.native_revision.wrapping_add(1);
                        let active = inner.active_turn_ids.get(thread).cloned();
                        clear_active_for_non_active_thread(&mut inner, thread, active.as_deref());
                    }
                    _ => {}
                }
                return;
            }
            method::THREAD_ARCHIVED | method::THREAD_CLOSED => {
                inner.native_revision = inner.native_revision.wrapping_add(1);
                let active = inner.active_turn_ids.get(thread).cloned();
                clear_active_for_non_active_thread(&mut inner, thread, active.as_deref());
                return;
            }
            _ => {}
        }
        // Token metadata is not native turn-start/status authority, including legacy owners.
        if note.method == method::TOKEN_USAGE_UPDATED {
            return;
        }
        let is_terminal = note.method == method::TURN_COMPLETED
            || note.method == method::LEGACY_TASK_COMPLETE
            || note.method == method::LEGACY_TURN_ABORTED
            || (note.method == method::TURN_FAILED && !turn_error_will_retry(&note.params));
        let turn = note
            .params
            .get("turnId")
            .and_then(Value::as_str)
            .or_else(|| note.params.get("turn")?.get("id")?.as_str())
            .or_else(|| note.params.get("turn_id").and_then(Value::as_str))
            .or_else(|| note.params.get("msg")?.get("turn_id")?.as_str())
            .filter(|id| !id.is_empty());
        let Some(turn) = turn else {
            if is_terminal {
                inner.native_revision = inner.native_revision.wrapping_add(1);
                if let Some(active) = inner.active_turn_ids.get(thread).cloned() {
                    self.record_native_terminal(&mut inner, thread, &active);
                }
            }
            return;
        };
        if matches!(&inner.phase,OwnerPhase::Published(root) if root == thread)
            && !inner.disconnected
            && super::provider_limit::model_not_found(note)
        {
            let error = if note.method == "turn/completed" {
                &note.params["turn"]
            } else {
                &note.params
            };
            let model = super::provider_limit::refusal_model(error);
            inner.model_switch.model_error(turn, model.as_deref());
        }
        // Fresh setup retains compact per-thread summaries until thread/start identifies its owner.
        if !inner.active_turn_ids.contains_key(thread)
            && inner.active_turn_ids.len() >= RECENT_COMPLETIONS_LIMIT
        {
            // A bounded provisional summary cannot turn dropped native-open evidence into idle.
            // Fail this candidate closed; a later attempt may establish its own complete summary.
            inner.phase = OwnerPhase::Revoked;
            inner.fact_revision += 1;
            if let Some(owner) = &self.owner {
                owner.revoked.cancel();
            }
            return;
        }
        inner.native_revision = inner.native_revision.wrapping_add(1);
        if is_terminal {
            self.record_native_terminal(&mut inner, thread, turn);
        } else if !inner
            .native_terminals
            .contains(&(thread.to_string(), turn.to_string()))
        {
            record_active(&mut inner, thread, turn);
        }
    }

    /// Native active turn currently observed for `thread_id`.
    pub fn active_turn_id(&self, thread_id: &str) -> Option<String> {
        let inner = self.lock(thread_id);
        if matches!(inner.phase, OwnerPhase::Revoked) || (
            self.owner.is_none() && inner.registry.owners.values().filter(|state|
                matches!(&state.phase, OwnerPhase::Published(thread) if thread == thread_id)
            ).count() > 1
        ) { return None; }
        inner.active_turn_ids.get(thread_id).cloned()
    }

    /// Apply consumed native terminal evidence to routing authority without settling receipts.
    /// Display/storage I/O may still be pending; it must not keep this exact turn busy or allow
    /// a late start response to resurrect it. A newer active turn is never cleared here.
    pub(super) fn observe_terminal_turn(&self, thread_id: &str, turn_id: &str) {
        let mut inner = self.lock(thread_id);
        if !matches!(inner.phase, OwnerPhase::Revoked) {
            self.record_native_terminal(&mut inner, thread_id, turn_id);
        }
    }

    fn record_native_terminal(&self, inner: &mut Inner, thread: &str, turn: &str) {
        // Only the current published owner's exact active turn yields a timing pair.
        // Sibling, stale, provisional and duplicate terminals remain ordinary tracker facts.
        let matched_current = !inner.disconnected
            && matches!(&inner.phase, OwnerPhase::Published(root) if root == thread)
            && inner.active_turn_ids.get(thread).map(String::as_str) == Some(turn);
        record_terminal(inner, thread, turn);
        if matched_current {
            if let Some(owner) = &self.owner {
                tracing::info!(
                    phase = "stop.codex_native_terminal",
                    at_ms = nexus_common::now(),
                    observation_owner = %owner.observation_id,
                    observation_revision = inner.fact_revision,
                    native_thread_id = %thread,
                    native_turn_id = %turn,
                    "Matched current native Codex terminal"
                );
            }
        }
    }

    /// Record runtime evidence that `turn_id` is active for `thread_id`.
    ///
    /// `turn/started` is the primary source. Non-terminal item/delta notifications also call this
    /// to recover authority when Nexus attaches after the start notification or loses a race with
    /// a TUI-originated turn.
    pub fn observe_active_turn(&self, thread_id: &str, turn_id: &str) {
        let mut inner = self.lock(thread_id);
        if matches!(inner.phase, OwnerPhase::Revoked)
            || inner
                .native_terminals
                .contains(&(thread_id.to_string(), turn_id.to_string()))
        {
            return;
        }
        record_active(&mut inner, thread_id, turn_id);
    }

    /// Seed an idle tracker from a successful `turn/start` response without overwriting newer
    /// notification evidence. `turn/start` can itself steer, so an existing native id always wins.
    pub fn record_turn_start_acceptance(&self, thread_id: &str, turn_id: &str) {
        let mut inner = self.lock(thread_id);
        if matches!(inner.phase, OwnerPhase::Revoked)
            || inner
                .native_terminals
                .contains(&(thread_id.to_string(), turn_id.to_string()))
        {
            return;
        }
        if !inner.active_turn_ids.contains_key(thread_id) {
            record_active(&mut inner, thread_id, turn_id);
        }
    }

    /// Clear all active-turn authority for a thread after Codex reports there is no active turn.
    pub fn clear_active_turn(&self, thread_id: &str) {
        clear_authority(&mut self.lock(thread_id), thread_id);
    }

    /// Clear a stale `expected_turn` only if no newer native notification arrived since `before`.
    /// Records the cleared turn in `native_terminals` so a late `turn/start` cannot resurrect it.
    pub(super) fn clear_stale_active_turn_if_unchanged(
        &self,
        thread_id: &str,
        expected_turn: &str,
        before: u64,
    ) -> bool {
        let mut inner = self.lock(thread_id);
        if matches!(inner.phase, OwnerPhase::Revoked)
            || inner.native_revision != before
            || inner.active_turn_ids.get(thread_id).map(String::as_str) != Some(expected_turn)
        {
            return false;
        }
        clear_active_for_non_active_thread(&mut inner, thread_id, Some(expected_turn));
        true
    }

    /// Queue a session-visible accepted event for the next Codex turn notification on `thread_id`.
    ///
    /// Codex app-server can stream notifications before the `turn/start` response. The transport
    /// queues the event before sending `turn/start`; the forwarder emits it before the first turn
    /// notification if the stream wins the race, otherwise the transport emits it after a
    /// successful response.
    pub fn queue_accepted_event(
        &self,
        thread_id: &str,
        events: Arc<dyn EventSink>,
        event: WsEvent,
    ) -> QueuedAcceptedEvent {
        self.queue_accepted_event_at_boundary(
            thread_id,
            events,
            event,
            AcceptedEventBoundary::AnyTurnNotification,
            None,
        )
    }

    /// Queue an accepted event that may publish only when the exact native user-message receipt
    /// arrives. Restarted Codex threads can replay unrelated turn notifications before a new
    /// prompt reaches context; those notifications must not claim the prompt's visible echo.
    pub fn queue_accepted_event_on_native_user_input(
        &self,
        thread_id: &str,
        events: Arc<dyn EventSink>,
        event: WsEvent,
        text: &str,
    ) -> QueuedAcceptedEvent {
        self.queue_accepted_event_on_native_user_input_with_kind(
            thread_id,
            events,
            event,
            &InputReceiptKind::exact_prompt(),
            text,
        )
    }

    pub fn queue_accepted_event_on_native_user_input_with_kind(
        &self,
        thread_id: &str,
        events: Arc<dyn EventSink>,
        event: WsEvent,
        receipt_kind: &InputReceiptKind,
        text: &str,
    ) -> QueuedAcceptedEvent {
        self.queue_accepted_event_at_boundary(
            thread_id,
            events,
            event,
            AcceptedEventBoundary::NativeUserInput,
            Some(InputKey::new(receipt_kind, text)),
        )
    }

    fn queue_accepted_event_at_boundary(
        &self,
        thread_id: &str,
        events: Arc<dyn EventSink>,
        event: WsEvent,
        boundary: AcceptedEventBoundary,
        input: Option<InputKey>,
    ) -> QueuedAcceptedEvent {
        let mut inner = self.lock(thread_id);
        let id = inner.next_accepted_id;
        inner.next_accepted_id += 1;
        inner
            .accepted_events
            .entry(thread_id.to_string())
            .or_default()
            .push_back(AcceptedEvent {
                id,
                events,
                event,
                boundary,
                input,
            });
        QueuedAcceptedEvent {
            thread_id: thread_id.to_string(),
            id,
        }
    }

    /// Record the Codex rollout location (`CODEX_HOME/sessions` and optional rollout file path)
    /// used to snapshot pre-paste byte offsets and read committed `user_message` entries.
    pub fn set_rollout_source(
        &self,
        thread_id: &str,
        rollout_root: Option<PathBuf>,
        rollout_path: Option<PathBuf>,
    ) {
        let wake = {
            let mut inner = self.lock(thread_id);
            let entry = inner
                .rollout_sources
                .entry(thread_id.to_string())
                .or_default();
            if rollout_root.is_some() {
                entry.0 = rollout_root;
            }
            if rollout_path.is_some() {
                entry.1 = rollout_path;
            }
            inner.rollout_wake.clone()
        };
        wake.notify_one();
    }

    pub(super) fn rollout_source(&self, thread_id: &str) -> (Option<PathBuf>, Option<PathBuf>) {
        self.lock(thread_id)
            .rollout_sources
            .get(thread_id)
            .cloned()
            .unwrap_or((None, None))
    }

    pub(super) fn rollout_wake(&self, thread_id: &str) -> Arc<tokio::sync::Notify> {
        self.lock(thread_id).rollout_wake.clone()
    }

    pub(super) fn has_pending_rollout_receipt(&self, thread_id: &str) -> bool {
        let inner = self.lock(thread_id);
        inner
            .accepted_user_input_echo_queue
            .get(thread_id)
            .is_some_and(|queue| queue.iter().any(|echo| !echo.rollout_confirmed))
            || inner
                .accepted_user_input_echoes
                .get(thread_id)
                .is_some_and(|queue| queue.iter().any(|echo| !echo.rollout_confirmed))
    }

    pub(super) fn min_pending_rollout_snapshot(
        &self,
        thread_id: &str,
    ) -> Option<(u64, Option<String>)> {
        let inner = self.lock(thread_id);
        let pending = inner
            .accepted_user_input_echo_queue
            .get(thread_id)
            .into_iter()
            .flat_map(|queue| queue.iter())
            .filter(|echo| !echo.rollout_confirmed)
            .map(|echo| (echo.rollout_after_offset, echo.rollout_file_id.as_deref()));
        let bound = inner
            .accepted_user_input_echoes
            .get(thread_id)
            .into_iter()
            .flat_map(|queue| queue.iter())
            .filter(|echo| !echo.rollout_confirmed)
            .map(|echo| (echo.rollout_after_offset, echo.rollout_file_id.as_deref()));
        pending
            .chain(bound)
            .min_by_key(|(offset, _)| *offset)
            .map(|(offset, file_id)| (offset, file_id.map(str::to_owned)))
    }

    fn snapshot_rollout_position(&self, thread_id: &str) -> (u64, Option<String>) {
        let (root, path) = self.rollout_source(thread_id);
        let resolved_path = path.or_else(|| {
            let found = root
                .as_deref()
                .and_then(|r| super::bridge::rollout_with_thread_id(r, thread_id));
            if let Some(ref p) = found {
                self.set_rollout_source(thread_id, None, Some(p.clone()));
            }
            found
        });
        let Some(path) = resolved_path else {
            return (0, None);
        };
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            return (0, None);
        };
        if !meta.file_type().is_file() {
            return (0, None);
        }
        (
            meta.len(),
            Some(super::bridge::rollout_file_identity(&meta)),
        )
    }

    /// Queue a direct-prompt accepted input marker for the next Codex turn on `thread_id`.
    ///
    /// Snapshots the live rollout byte offset and file identity strictly before `turn/start` or
    /// `turn/steer` so only rollout `user_message` entries written after submission can confirm it.
    pub fn queue_accepted_user_input_echo(
        &self,
        thread_id: &str,
        text: String,
    ) -> QueuedAcceptedUserInputEcho {
        self.queue_accepted_user_input_echo_with_kind(
            thread_id,
            text,
            InputReceiptKind::exact_prompt(),
        )
    }

    pub fn queue_bus_accepted_user_input_echo(
        &self,
        thread_id: &str,
        text: String,
    ) -> QueuedAcceptedUserInputEcho {
        let kind = InputReceiptKind::bus_from_envelope(&text);
        self.queue_accepted_user_input_echo_with_kind(thread_id, text, kind)
    }

    pub fn queue_accepted_user_input_echo_with_kind(
        &self,
        thread_id: &str,
        text: String,
        receipt_kind: InputReceiptKind,
    ) -> QueuedAcceptedUserInputEcho {
        let (rollout_after_offset, rollout_file_id) = self.snapshot_rollout_position(thread_id);
        let registered_at_ns = nexus_common::time::now_ns();
        let (id, wake) = {
            let mut inner = self.lock(thread_id);
            let id = inner.next_accepted_id;
            inner.next_accepted_id += 1;
            inner
                .accepted_user_input_echo_queue
                .entry(thread_id.to_string())
                .or_default()
                .push_back(PendingAcceptedUserInputEcho {
                    id,
                    text,
                    receipt_kind,
                    rollout_after_offset,
                    rollout_file_id,
                    registered_at_ns,
                    rollout_confirmed: false,
                    preconfirmed_turn_rows: Vec::new(),
                    notification_suppressed: false,
                });
            (id, inner.rollout_wake.clone())
        };
        wake.notify_one();
        QueuedAcceptedUserInputEcho {
            thread_id: thread_id.to_string(),
            id,
        }
    }

    /// Emit the queued accepted event matching `queued`, if it has not already been emitted by the
    /// forwarder.
    pub async fn emit_accepted_event(
        &self,
        queued: &QueuedAcceptedEvent,
        turn_id: Option<&str>,
    ) -> bool {
        let Some(mut accepted) = self.take_accepted_event(&queued.thread_id, Some(queued.id))
        else {
            return false;
        };
        ensure_accepted_user_input_id(&mut accepted.event);
        let accepted_text = accepted_user_input_text(&accepted.event).map(str::to_string);
        accepted.events.emit(accepted.event).await;
        if let (Some(turn_id), Some(text)) = (turn_id, accepted_text) {
            self.record_accepted_user_input_echo(&queued.thread_id, turn_id, text);
        }
        true
    }

    /// Emit the next accepted event for `thread_id`, used by the notification forwarder before it
    /// forwards Codex assistant output for the same turn.
    pub async fn emit_next_accepted_event_for_thread(
        &self,
        thread_id: &str,
        turn_id: Option<&str>,
    ) -> bool {
        let Some(mut accepted) = self.take_next_accepted_event(
            thread_id,
            AcceptedEventBoundary::AnyTurnNotification,
            None,
        ) else {
            return false;
        };
        ensure_accepted_user_input_id(&mut accepted.event);
        let accepted_text = accepted_user_input_text(&accepted.event).map(str::to_string);
        accepted.events.emit(accepted.event).await;
        if let (Some(turn_id), Some(text)) = (turn_id, accepted_text) {
            self.record_accepted_user_input_echo(thread_id, turn_id, text);
        }
        true
    }

    /// Publish one prompt event only at its exact native user-message boundary.
    pub async fn emit_native_user_input_accepted_event(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
    ) -> bool {
        self.emit_native_user_input_accepted_event_with_kind(
            thread_id,
            turn_id,
            &InputReceiptKind::exact_prompt(),
            text,
        )
        .await
    }

    pub async fn emit_native_user_input_accepted_event_with_kind(
        &self,
        thread_id: &str,
        _turn_id: &str,
        receipt_kind: &InputReceiptKind,
        text: &str,
    ) -> bool {
        let Some(mut accepted) = self.take_next_accepted_event(
            thread_id,
            AcceptedEventBoundary::NativeUserInput,
            Some((receipt_kind, text)),
        ) else {
            return false;
        };
        ensure_accepted_user_input_id(&mut accepted.event);
        accepted.events.emit(accepted.event).await;
        true
    }

    /// Cancel a queued accepted event after `turn/start` fails before any turn notification claimed
    /// the event.
    pub fn cancel_accepted_event(&self, queued: &QueuedAcceptedEvent) -> bool {
        self.take_accepted_event(&queued.thread_id, Some(queued.id))
            .is_some()
    }

    /// Cancel a queued direct-prompt echo marker after `turn/start` fails before notifications
    /// claimed it.
    pub fn cancel_accepted_user_input_echo(&self, queued: &QueuedAcceptedUserInputEcho) -> bool {
        self.take_queued_user_input_echo(&queued.thread_id, Some(queued.id))
            .is_some()
    }

    /// Cancel a prompt wait without allowing its late native user-message echo to repaint as
    /// unowned input. The tombstone is consumed by the exact next native receipt and is bounded
    /// by the same ceiling as accepted echo markers.
    pub fn tombstone_cancelled_user_input_echo(
        &self,
        queued: &QueuedAcceptedUserInputEcho,
        turn_id: Option<&str>,
        text: &str,
    ) -> bool {
        let mut inner = self.lock(&queued.thread_id);
        let mut removed_kind: Option<InputReceiptKind> = None;

        if let Some(turn_id) = turn_id {
            let mut remove_queue = false;
            if let Some(queue) = inner.accepted_user_input_echoes.get_mut(&queued.thread_id) {
                if let Some(pos) = queue
                    .iter()
                    .position(|echo| echo.turn_id == turn_id && echo.text == text)
                {
                    removed_kind = queue.remove(pos).map(|echo| echo.receipt_kind);
                }
                remove_queue = queue.is_empty();
            }
            if remove_queue {
                inner.accepted_user_input_echoes.remove(&queued.thread_id);
            }
        }

        if removed_kind.is_none() {
            let mut remove_queue = false;
            if let Some(queue) = inner
                .accepted_user_input_echo_queue
                .get_mut(&queued.thread_id)
            {
                if let Some(pos) = queue.iter().position(|echo| echo.id == queued.id) {
                    removed_kind = queue.remove(pos).map(|echo| echo.receipt_kind);
                }
                remove_queue = queue.is_empty();
            }
            if remove_queue {
                inner
                    .accepted_user_input_echo_queue
                    .remove(&queued.thread_id);
            }
        }

        let Some(receipt_kind) = removed_kind else {
            return false;
        };
        if let Some(turn_id) = turn_id {
            let queue = inner
                .cancelled_user_input_echoes
                .entry(queued.thread_id.clone())
                .or_default();
            queue.push_back(CancelledUserInputEcho {
                turn_id: turn_id.to_string(),
                text: text.to_string(),
                receipt_kind,
            });
            while queue.len() > ACCEPTED_ECHO_LIMIT {
                queue.pop_front();
            }
        } else {
            let queue = inner
                .cancelled_user_input_echo_queue
                .entry(queued.thread_id.clone())
                .or_default();
            queue.push_back(CancelledQueuedUserInputEcho {
                text: text.to_string(),
                receipt_kind,
            });
            while queue.len() > ACCEPTED_ECHO_LIMIT {
                queue.pop_front();
            }
        }
        true
    }

    /// Consume an exact cancellation tombstone. A match suppresses the late native echo but does
    /// not publish the cancelled Nexus accepted event or satisfy its dropped waiter.
    pub fn take_cancelled_user_input_echo(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
    ) -> bool {
        let mut inner = self.lock(thread_id);
        let mut matched = false;
        let mut remove_bound_queue = false;
        if let Some(queue) = inner.cancelled_user_input_echoes.get_mut(thread_id) {
            if let Some(pos) = queue.iter().position(|echo| {
                echo.turn_id == turn_id
                    && matches_input_with_kind(&echo.receipt_kind, &echo.text, text)
            }) {
                queue.remove(pos);
                matched = true;
            }
            remove_bound_queue = queue.is_empty();
        }
        if remove_bound_queue {
            inner.cancelled_user_input_echoes.remove(thread_id);
        }
        if matched {
            return true;
        }

        let mut remove_pending_queue = false;
        if let Some(queue) = inner.cancelled_user_input_echo_queue.get_mut(thread_id) {
            if let Some(pos) = queue.iter().position(|pending| {
                matches_input_with_kind(&pending.receipt_kind, &pending.text, text)
            }) {
                queue.remove(pos);
                matched = true;
            }
            remove_pending_queue = queue.is_empty();
        }
        if remove_pending_queue {
            inner.cancelled_user_input_echo_queue.remove(thread_id);
        }
        matched
    }

    fn take_accepted_event(&self, thread_id: &str, id: Option<u64>) -> Option<AcceptedEvent> {
        let mut inner = self.lock(thread_id);
        let queue = inner.accepted_events.get_mut(thread_id)?;
        let accepted = match id {
            Some(id) => {
                let pos = queue.iter().position(|event| event.id == id)?;
                queue.remove(pos)
            }
            None => queue.pop_front(),
        };
        if queue.is_empty() {
            inner.accepted_events.remove(thread_id);
        }
        accepted
    }

    fn take_next_accepted_event(
        &self,
        thread_id: &str,
        boundary: AcceptedEventBoundary,
        expected: Option<(&InputReceiptKind, &str)>,
    ) -> Option<AcceptedEvent> {
        let mut inner = self.lock(thread_id);
        let queue = inner.accepted_events.get_mut(thread_id)?;
        let pos = queue.iter().position(|accepted| {
            accepted.boundary == boundary
                && expected.is_none_or(|(kind, text)| {
                    accepted.input.as_ref() == Some(&InputKey::new(kind, text))
                })
        })?;
        let accepted = queue.remove(pos)?;
        if queue.is_empty() {
            inner.accepted_events.remove(thread_id);
        }
        Some(accepted)
    }

    fn take_queued_user_input_echo(
        &self,
        thread_id: &str,
        id: Option<u64>,
    ) -> Option<PendingAcceptedUserInputEcho> {
        take_pending_echo(&mut self.lock(thread_id), thread_id, id)
    }

    fn bind_queued_user_input_echo_inner(
        &self,
        queued: &QueuedAcceptedUserInputEcho,
        turn_id: &str,
    ) -> Option<Option<(InputReceiptKind, String, bool)>> {
        let mut inner = self.lock(&queued.thread_id);
        let pending = take_pending_echo(&mut inner, &queued.thread_id, Some(queued.id))?;
        let mut rollout_confirmed = pending.rollout_confirmed;
        let mut emit_accepted_event = false;
        if !rollout_confirmed {
            let entry_is_bus = pending.receipt_kind.is_bus();
            let matching_row_identity = {
                let fence = inner.rollout_row_fences.get(&queued.thread_id);
                pending
                    .preconfirmed_turn_rows
                    .iter()
                    .find(|(row_turn, row_identity)| {
                        row_turn == turn_id
                            && !fence.is_some_and(|f| {
                                if entry_is_bus {
                                    f.is_bus_consumed(row_identity)
                                } else {
                                    f.is_exact_consumed(row_identity)
                                }
                            })
                    })
                    .map(|(_, row_identity)| row_identity.clone())
            };
            if let Some(row_identity) = matching_row_identity {
                rollout_confirmed = true;
                emit_accepted_event = true;
                let fence = inner
                    .rollout_row_fences
                    .entry(queued.thread_id.clone())
                    .or_default();
                if entry_is_bus {
                    fence.record_bus(row_identity);
                } else {
                    fence.record_exact(row_identity);
                }
            }
        }
        let preconfirmed = rollout_confirmed.then(|| {
            (
                pending.receipt_kind.clone(),
                pending.text.clone(),
                emit_accepted_event,
            )
        });
        if !(rollout_confirmed && pending.notification_suppressed) {
            bind_accepted_echo_entry(
                &mut inner,
                &queued.thread_id,
                AcceptedUserInputEcho {
                    turn_id: turn_id.to_string(),
                    text: pending.text,
                    receipt_kind: pending.receipt_kind,
                    rollout_after_offset: pending.rollout_after_offset,
                    rollout_file_id: pending.rollout_file_id,
                    registered_at_ns: pending.registered_at_ns,
                    rollout_confirmed,
                    notification_suppressed: pending.notification_suppressed,
                },
            );
        }
        Some(preconfirmed)
    }

    /// Record the queued direct-prompt echo marker once a `turn/start` response returns a turn id.
    ///
    /// If the notification forwarder won the race and already claimed the marker, this is a no-op.
    /// The pending-to-bound move holds one tracker lock: the forwarder can match the native echo
    /// on another worker at any moment, and a marker absent from both queues would lose the
    /// prompt's context receipt.
    pub fn record_accepted_user_input_echo_for_queued(
        &self,
        queued: &QueuedAcceptedUserInputEcho,
        turn_id: &str,
    ) -> bool {
        let Some(preconfirmed) = self.bind_queued_user_input_echo_inner(queued, turn_id) else {
            return false;
        };
        if let Some((receipt_kind, text, _)) = preconfirmed {
            self.observe_accepted_user_input_echo_with_kind(
                &queued.thread_id,
                turn_id,
                &receipt_kind,
                &text,
            );
        }
        true
    }

    /// Bind a queued echo marker to the RPC-returned `turn_id`, emitting any deferred native
    /// accepted event before crediting delivery if an explicit-turn rollout row arrived
    /// pre-response and matches `turn_id`.
    pub async fn bind_accepted_user_input_echo_for_queued(
        &self,
        queued: &QueuedAcceptedUserInputEcho,
        turn_id: &str,
    ) -> bool {
        let Some(preconfirmed) = self.bind_queued_user_input_echo_inner(queued, turn_id) else {
            return false;
        };
        if let Some((receipt_kind, text, emit_accepted_event)) = preconfirmed {
            if emit_accepted_event {
                self.emit_native_user_input_accepted_event_with_kind(
                    &queued.thread_id,
                    turn_id,
                    &receipt_kind,
                    &text,
                )
                .await;
            }
            self.observe_accepted_user_input_echo_with_kind(
                &queued.thread_id,
                turn_id,
                &receipt_kind,
                &text,
            );
        }
        true
    }

    fn record_accepted_user_input_echo(&self, thread_id: &str, turn_id: &str, text: String) {
        bind_accepted_echo_entry(
            &mut self.lock(thread_id),
            thread_id,
            AcceptedUserInputEcho {
                turn_id: turn_id.to_string(),
                text,
                receipt_kind: InputReceiptKind::exact_prompt(),
                rollout_after_offset: 0,
                rollout_file_id: None,
                registered_at_ns: nexus_common::time::now_ns(),
                rollout_confirmed: false,
                notification_suppressed: false,
            },
        );
    }

    /// Match a post-paste `event_msg` `user_message` entry from Codex's rollout `.jsonl` against
    /// pending/bound inputs, confirming delivery without suppressing the later display echo unless
    /// the app-server notification already suppressed it.
    pub(super) fn take_rollout_user_message(
        &self,
        thread_id: &str,
        text: &str,
        end_offset: u64,
        file_id: Option<&str>,
    ) -> Vec<(Option<String>, String)> {
        self.take_rollout_user_message_row(
            thread_id,
            &RolloutUserMessageRow {
                id: None,
                text: text.to_string(),
                raw_timestamp: None,
                timestamp: None,
                end_offset,
                file_id: file_id.map(str::to_owned),
                turn_id: None,
                thread_id: None,
            },
        )
        .into_iter()
        .map(|(turn_id, _, submitted)| (turn_id, submitted))
        .collect()
    }

    pub(super) fn take_rollout_user_message_row(
        &self,
        thread_id: &str,
        row: &RolloutUserMessageRow,
    ) -> Vec<(Option<String>, InputReceiptKind, String)> {
        if row
            .thread_id
            .as_deref()
            .is_some_and(|row_tid| row_tid != thread_id)
        {
            return Vec::new();
        }
        let row_identity = row.row_identity();
        let mut inner = self.lock(thread_id);
        let (exact_consumed_before, bus_consumed_before) = {
            let fence = inner.rollout_row_fences.get(thread_id);
            (
                fence.is_some_and(|f| f.is_exact_consumed(&row_identity)),
                fence.is_some_and(|f| f.is_bus_consumed(&row_identity)),
            )
        };
        let mut confirmed: Vec<(Option<String>, InputReceiptKind, String)> = Vec::new();
        let mut exact_claimed = false;
        let mut bus_claimed = false;

        if let Some(queue) = inner.accepted_user_input_echoes.get_mut(thread_id) {
            let mut idx = 0;
            while idx < queue.len() {
                let entry_is_bus = queue[idx].receipt_kind.is_bus();
                let blocked_by_fence = if entry_is_bus {
                    bus_consumed_before
                } else {
                    exact_consumed_before || exact_claimed
                };
                let turn_matches = row
                    .turn_id
                    .as_deref()
                    .is_none_or(|row_turn| row_turn == queue[idx].turn_id);
                let matches = !queue[idx].rollout_confirmed
                    && !blocked_by_fence
                    && turn_matches
                    && row.fresh_for_input(
                        queue[idx].rollout_file_id.as_deref(),
                        queue[idx].rollout_after_offset,
                        queue[idx].registered_at_ns,
                        &queue[idx].receipt_kind,
                    )
                    && matches_input_with_kind(
                        &queue[idx].receipt_kind,
                        &queue[idx].text,
                        &row.text,
                    );
                if matches {
                    queue[idx].rollout_confirmed = true;
                    if entry_is_bus {
                        bus_claimed = true;
                    } else {
                        exact_claimed = true;
                    }
                    confirmed.push((
                        Some(queue[idx].turn_id.clone()),
                        queue[idx].receipt_kind.clone(),
                        queue[idx].text.clone(),
                    ));
                    if queue[idx].notification_suppressed {
                        queue.remove(idx);
                        continue;
                    }
                }
                idx += 1;
            }
            if queue.is_empty() {
                inner.accepted_user_input_echoes.remove(thread_id);
            }
        }

        if let Some(queue) = inner.accepted_user_input_echo_queue.get_mut(thread_id) {
            for pending in queue.iter_mut() {
                let entry_is_bus = pending.receipt_kind.is_bus();
                let blocked_by_fence = if entry_is_bus {
                    bus_consumed_before
                } else {
                    exact_consumed_before || exact_claimed
                };
                let matches = !pending.rollout_confirmed
                    && !blocked_by_fence
                    && row.fresh_for_input(
                        pending.rollout_file_id.as_deref(),
                        pending.rollout_after_offset,
                        pending.registered_at_ns,
                        &pending.receipt_kind,
                    )
                    && matches_input_with_kind(&pending.receipt_kind, &pending.text, &row.text);
                if matches {
                    if let Some(row_turn) = row.turn_id.as_deref() {
                        // Explicit-turn rollout row arrived before RPC response: retain native
                        // turn evidence for reconciliation when the returned `turn_id` is bound,
                        // without crediting delivery, fencing, or consuming `accepted_event` yet.
                        let already_recorded = pending
                            .preconfirmed_turn_rows
                            .iter()
                            .any(|(t, id)| t == row_turn && id == &row_identity);
                        if !already_recorded
                            && pending.preconfirmed_turn_rows.len() < ACCEPTED_ECHO_LIMIT
                        {
                            pending
                                .preconfirmed_turn_rows
                                .push((row_turn.to_string(), row_identity.clone()));
                        }
                    } else {
                        pending.rollout_confirmed = true;
                        if entry_is_bus {
                            bus_claimed = true;
                        } else {
                            exact_claimed = true;
                        }
                        confirmed.push((
                            None,
                            pending.receipt_kind.clone(),
                            pending.text.clone(),
                        ));
                    }
                }
            }
        }

        if exact_claimed || bus_claimed {
            let fence = inner
                .rollout_row_fences
                .entry(thread_id.to_string())
                .or_default();
            if exact_claimed {
                fence.record_exact(row_identity.clone());
            }
            if bus_claimed {
                fence.record_bus(row_identity);
            }
        }

        confirmed
    }

    /// Suppress the duplicate `item/completed userMessage` notification for a Nexus-submitted
    /// input. Display suppression only — never confirms delivery.
    pub(super) fn suppress_user_message_notification(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
    ) -> bool {
        if self.take_cancelled_user_input_echo(thread_id, turn_id, text) {
            return true;
        }
        let mut inner = self.lock(thread_id);
        let mut suppressed_any = false;
        let mut exact_suppressed = false;
        if let Some(queue) = inner.accepted_user_input_echoes.get_mut(thread_id) {
            let mut idx = 0;
            while idx < queue.len() {
                let entry_is_bus = queue[idx].receipt_kind.is_bus();
                let matches = !queue[idx].notification_suppressed
                    && (entry_is_bus || !exact_suppressed)
                    && queue[idx].turn_id == turn_id
                    && matches_input_with_kind(&queue[idx].receipt_kind, &queue[idx].text, text);
                if matches {
                    queue[idx].notification_suppressed = true;
                    suppressed_any = true;
                    if !entry_is_bus {
                        exact_suppressed = true;
                    }
                    if queue[idx].rollout_confirmed {
                        queue.remove(idx);
                        continue;
                    }
                }
                idx += 1;
            }
            if queue.is_empty() {
                inner.accepted_user_input_echoes.remove(thread_id);
            }
        }
        if let Some(queue) = inner.accepted_user_input_echo_queue.get_mut(thread_id) {
            for pending in queue.iter_mut() {
                let entry_is_bus = pending.receipt_kind.is_bus();
                let matches = !pending.notification_suppressed
                    && (entry_is_bus || !exact_suppressed)
                    && matches_input_with_kind(&pending.receipt_kind, &pending.text, text);
                if matches {
                    pending.notification_suppressed = true;
                    suppressed_any = true;
                    if !entry_is_bus {
                        exact_suppressed = true;
                    }
                }
            }
        }
        suppressed_any
    }

    /// Claim every Nexus-owned echo carried by this native user-message record.
    pub fn take_accepted_user_input_echoes(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
    ) -> Vec<String> {
        let mut inner = self.lock(thread_id);
        let mut matched = Vec::new();
        let mut exact_matched = false;
        if let Some(queue) = inner.accepted_user_input_echoes.get_mut(thread_id) {
            queue.retain(|echo| {
                let entry_is_bus = echo.receipt_kind.is_bus();
                if (entry_is_bus || !exact_matched)
                    && echo.turn_id == turn_id
                    && matches_input_with_kind(&echo.receipt_kind, &echo.text, text)
                {
                    matched.push(echo.text.clone());
                    if !entry_is_bus {
                        exact_matched = true;
                    }
                    false
                } else {
                    true
                }
            });
            if queue.is_empty() {
                inner.accepted_user_input_echoes.remove(thread_id);
            }
        }
        // A notification may arrive before the turn/start response has bound the marker.
        if let Some(queue) = inner.accepted_user_input_echo_queue.get_mut(thread_id) {
            queue.retain(|echo| {
                let entry_is_bus = echo.receipt_kind.is_bus();
                if (entry_is_bus || !exact_matched)
                    && matches_input_with_kind(&echo.receipt_kind, &echo.text, text)
                {
                    matched.push(echo.text.clone());
                    if !entry_is_bus {
                        exact_matched = true;
                    }
                    false
                } else {
                    true
                }
            });
            if queue.is_empty() {
                inner.accepted_user_input_echo_queue.remove(thread_id);
            }
        }
        matched
    }

    /// Claim an echo for callers that only need to know whether one was present.
    pub fn take_accepted_user_input_echo(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
    ) -> bool {
        !self
            .take_accepted_user_input_echoes(thread_id, turn_id, text)
            .is_empty()
    }

    /// Record the exact native `item/completed userMessage` echo for one Nexus-accepted input.
    ///
    /// `turn/steer` acceptance alone is not durable context admission: the daemon can restart
    /// before Codex records the steered user message. The forwarder calls this only after matching
    /// the native echo against a Nexus-owned accepted-input marker.
    pub fn observe_accepted_user_input_echo(&self, thread_id: &str, turn_id: &str, text: &str) {
        self.observe_accepted_user_input_echo_with_kind(
            thread_id,
            turn_id,
            &InputReceiptKind::exact_prompt(),
            text,
        );
    }

    pub fn observe_accepted_user_input_echo_with_kind(
        &self,
        thread_id: &str,
        turn_id: &str,
        receipt_kind: &InputReceiptKind,
        text: &str,
    ) {
        let key = (
            thread_id.to_string(),
            turn_id.to_string(),
            InputKey::new(receipt_kind, text),
        );
        let waiters = {
            let mut inner = self.lock(thread_id);
            if let Some(waiters) = inner.accepted_input_receipt_waiters.remove(&key) {
                waiters
            } else {
                if !inner.accepted_input_receipts.contains_key(&key) {
                    inner.accepted_input_receipt_order.push_back(key.clone());
                    while inner.accepted_input_receipt_order.len() > ACCEPTED_INPUT_RECEIPT_LIMIT {
                        if let Some(old) = inner.accepted_input_receipt_order.pop_front() {
                            inner.accepted_input_receipts.remove(&old);
                        }
                    }
                }
                inner.accepted_input_receipts.insert(key, ());
                return;
            }
        };
        for waiter in waiters {
            let _ = waiter.tx.send(());
        }
    }

    fn remove_accepted_input_receipt_waiter(&self, key: &AcceptedInputKey, id: u64) {
        let mut inner = self.lock(&key.0);
        let remove_key = if let Some(waiters) = inner.accepted_input_receipt_waiters.get_mut(key) {
            waiters.retain(|waiter| waiter.id != id);
            waiters.is_empty()
        } else {
            false
        };
        if remove_key {
            inner.accepted_input_receipt_waiters.remove(key);
        }
    }

    /// Wait for Codex's native transcript to prove that one accepted input reached the turn.
    ///
    /// A bounded recent-receipt buffer covers the race where the app-server notification arrives
    /// before the `turn/steer` response returns to the transport.
    pub async fn wait_for_accepted_user_input_echo(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
        timeout: Duration,
    ) -> Result<(), CodexTurnWaitError> {
        self.wait_for_accepted_user_input_echo_with_kind(
            thread_id,
            turn_id,
            &InputReceiptKind::exact_prompt(),
            text,
            timeout,
        )
        .await
    }

    pub async fn wait_for_accepted_user_input_echo_with_kind(
        &self,
        thread_id: &str,
        turn_id: &str,
        receipt_kind: &InputReceiptKind,
        text: &str,
        timeout: Duration,
    ) -> Result<(), CodexTurnWaitError> {
        let key = (
            thread_id.to_string(),
            turn_id.to_string(),
            InputKey::new(receipt_kind, text),
        );
        let registration = {
            let mut inner = self.lock(thread_id);
            if inner.accepted_input_receipts.remove(&key).is_some() {
                inner.accepted_input_receipt_order.retain(|row| row != &key);
                return Ok(());
            }
            if inner
                .input_closed_turns
                .contains(&(thread_id.to_owned(), turn_id.to_owned()))
            {
                return Err(CodexTurnWaitError::InputReceiptUnavailable {
                    thread_id: thread_id.to_owned(),
                    turn_id: turn_id.to_owned(),
                });
            }
            let (tx, rx) = oneshot::channel();
            let id = inner.next_accepted_input_receipt_waiter_id;
            inner.next_accepted_input_receipt_waiter_id =
                inner.next_accepted_input_receipt_waiter_id.wrapping_add(1);
            inner
                .accepted_input_receipt_waiters
                .entry(key.clone())
                .or_default()
                .push(AcceptedInputReceiptWaiter { id, tx });
            AcceptedInputReceiptRegistration {
                tracker: self.clone(),
                key,
                id,
                rx,
            }
        };
        let mut registration = registration;

        match tokio::time::timeout(timeout, &mut registration.rx).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err(CodexTurnWaitError::InputReceiptUnavailable {
                thread_id: thread_id.to_owned(),
                turn_id: turn_id.to_owned(),
            }),
            Err(_elapsed) => Err(CodexTurnWaitError::Timeout {
                thread_id: thread_id.to_string(),
                turn_id: turn_id.to_string(),
                timeout,
            }),
        }
    }

    /// Drop stale accepted-input echo markers after Codex reports the turn finished.
    pub fn clear_accepted_user_input_echoes_for_turn(&self, thread_id: &str, turn_id: &str) {
        let mut inner = self.lock(thread_id);
        let Some(queue) = inner.accepted_user_input_echoes.get_mut(thread_id) else {
            return;
        };
        queue.retain(|echo| echo.turn_id != turn_id);
        if queue.is_empty() {
            inner.accepted_user_input_echoes.remove(thread_id);
        }
    }

    pub(super) fn terminal_failure(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<CodexTurnFailure> {
        match self
            .lock(thread_id)
            .completed
            .get(&(thread_id.to_owned(), turn_id.to_owned()))
        {
            Some(CodexTurnCompletion::Failed(failure)) => Some(failure.clone()),
            _ => None,
        }
    }

    /// Wait until the forwarder reports `turn/completed` or `error` for `thread_id`/`turn_id`.
    ///
    /// A small recent-completion buffer covers the race where Codex sends the completion
    /// notification before the `turn/start` response reaches the transport.
    pub async fn wait_for_completion(
        &self,
        thread_id: &str,
        turn_id: &str,
        timeout: Duration,
    ) -> Result<(), CodexTurnWaitError> {
        let key = (thread_id.to_string(), turn_id.to_string());
        let rx = {
            let mut inner = self.lock(thread_id);
            if let Some(completion) = inner.completed.remove(&key) {
                return completion.into_result();
            }
            let (tx, rx) = oneshot::channel();
            inner.waiters.entry(key.clone()).or_default().push(tx);
            rx
        };

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(completion)) => completion.into_result(),
            Ok(Err(_)) => Ok(()),
            Err(_elapsed) => {
                let mut inner = self.lock(thread_id);
                if let Some(waiters) = inner.waiters.get_mut(&key) {
                    waiters.retain(|tx| !tx.is_closed());
                    if waiters.is_empty() {
                        inner.waiters.remove(&key);
                    }
                }
                Err(CodexTurnWaitError::Timeout {
                    thread_id: thread_id.to_string(),
                    turn_id: turn_id.to_string(),
                    timeout,
                })
            }
        }
    }

    /// Wait until Codex proves the injected input reached model context.
    ///
    /// The first assistant text, reasoning, plan, or tool activity is sufficient evidence even
    /// when later native steering keeps the same turn open. A terminal completion is also a
    /// receipt; a terminal failure before any model progress remains an error.
    pub async fn wait_for_delivery_receipt(
        &self,
        thread_id: &str,
        turn_id: &str,
        timeout: Duration,
    ) -> Result<(), CodexTurnWaitError> {
        let key = (thread_id.to_string(), turn_id.to_string());
        let rx = {
            let mut inner = self.lock(thread_id);
            if let Some(receipt) = inner.receipts.remove(&key) {
                return receipt.into_result();
            }
            let (tx, rx) = oneshot::channel();
            inner
                .receipt_waiters
                .entry(key.clone())
                .or_default()
                .push(tx);
            rx
        };

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(receipt)) => receipt.into_result(),
            Ok(Err(_)) => Ok(()),
            Err(_elapsed) => {
                let mut inner = self.lock(thread_id);
                if let Some(waiters) = inner.receipt_waiters.get_mut(&key) {
                    waiters.retain(|tx| !tx.is_closed());
                    if waiters.is_empty() {
                        inner.receipt_waiters.remove(&key);
                    }
                }
                Err(CodexTurnWaitError::Timeout {
                    thread_id: thread_id.to_string(),
                    turn_id: turn_id.to_string(),
                    timeout,
                })
            }
        }
    }

    /// Record model progress without clearing native active-turn authority.
    pub fn observe_delivery_receipt(&self, thread_id: &str, turn_id: &str) {
        self.settle_delivery_receipt(thread_id, turn_id, CodexTurnCompletion::Completed);
    }

    /// Mark one Codex turn complete and wake any matching transport waiter.
    pub fn complete(&self, thread_id: &str, turn_id: &str) {
        self.observe_terminal_turn(thread_id, turn_id);
        self.finish(thread_id, turn_id, CodexTurnCompletion::Completed);
    }

    /// Mark one Codex turn failed and wake any matching transport waiter.
    pub fn fail(&self, thread_id: &str, turn_id: &str, params: Value) {
        self.observe_terminal_turn(thread_id, turn_id);
        self.settle_failure(thread_id, turn_id, params);
    }

    pub(super) fn settle_completion(&self, thread_id: &str, turn_id: &str) {
        self.finish(thread_id, turn_id, CodexTurnCompletion::Completed);
    }

    pub(super) fn settle_failure(&self, thread_id: &str, turn_id: &str, params: Value) {
        self.finish(
            thread_id,
            turn_id,
            CodexTurnCompletion::Failed(CodexTurnFailure {
                thread_id: thread_id.to_string(),
                turn_id: turn_id.to_string(),
                params,
            }),
        );
    }

    fn finish(&self, thread_id: &str, turn_id: &str, completion: CodexTurnCompletion) {
        self.settle_delivery_receipt(thread_id, turn_id, completion.clone());
        self.clear_accepted_user_input_echoes_for_turn(thread_id, turn_id);
        let key = (thread_id.to_string(), turn_id.to_string());
        let waiters = {
            let mut inner = self.lock(thread_id);
            if inner.input_closed_turns.insert(key.clone()) {
                inner.input_closed_order.push_back(key.clone());
                while inner.input_closed_order.len() > RECENT_COMPLETIONS_LIMIT {
                    if let Some(old) = inner.input_closed_order.pop_front() {
                        inner.input_closed_turns.remove(&old);
                    }
                }
            }
            // Dropping only this turn's unresolved receipt senders wakes them as unavailable,
            // never as accepted. Exact receipts already processed remain successful.
            inner
                .accepted_input_receipt_waiters
                .retain(|(thread, turn, _), _| thread != thread_id || turn != turn_id);
            if let Some(waiters) = inner.waiters.remove(&key) {
                waiters
            } else {
                if !inner.completed.contains_key(&key) {
                    inner.completed_order.push_back(key.clone());
                    while inner.completed_order.len() > RECENT_COMPLETIONS_LIMIT {
                        if let Some(old) = inner.completed_order.pop_front() {
                            inner.completed.remove(&old);
                        }
                    }
                }
                inner.completed.insert(key, completion);
                return;
            }
        };

        for waiter in waiters {
            let _ = waiter.send(completion.clone());
        }
    }

    fn settle_delivery_receipt(
        &self,
        thread_id: &str,
        turn_id: &str,
        receipt: CodexTurnCompletion,
    ) {
        let key = (thread_id.to_string(), turn_id.to_string());
        let waiters = {
            let mut inner = self.lock(thread_id);
            if let Some(waiters) = inner.receipt_waiters.remove(&key) {
                waiters
            } else {
                if !inner.receipts.contains_key(&key) {
                    inner.receipt_order.push_back(key.clone());
                    while inner.receipt_order.len() > RECENT_RECEIPTS_LIMIT {
                        if let Some(old) = inner.receipt_order.pop_front() {
                            inner.receipts.remove(&old);
                        }
                    }
                }
                inner.receipts.insert(key, receipt);
                return;
            }
        };

        for waiter in waiters {
            let _ = waiter.send(receipt.clone());
        }
    }
}

impl CodexTurnCompletion {
    fn into_result(self) -> Result<(), CodexTurnWaitError> {
        match self {
            Self::Completed => Ok(()),
            Self::Failed(failure) => Err(CodexTurnWaitError::Failed(failure)),
        }
    }
}

fn record_terminal(inner: &mut Inner, thread: &str, turn: &str) {
    let cleared = inner.active_turn_ids.get(thread).map(String::as_str) == Some(turn);
    if cleared {
        inner.active_turn_ids.remove(thread);
    }
    let key = (thread.to_string(), turn.to_string());
    if inner.native_terminals.insert(key.clone()) {
        inner.fact_revision += 1;
        if !inner.active_turn_ids.contains_key(thread) {
            inner.idle_threads.insert(thread.to_string());
        }
        inner.native_terminal_order.push_back(key);
        while inner.native_terminal_order.len() > RECENT_COMPLETIONS_LIMIT {
            if let Some(old) = inner.native_terminal_order.pop_front() {
                inner.native_terminals.remove(&old);
                if !inner
                    .native_terminals
                    .iter()
                    .any(|(thread, _)| thread == &old.0)
                {
                    inner.idle_threads.remove(&old.0);
                }
            }
        }
    }
}

fn record_active(inner: &mut Inner, thread: &str, turn: &str) {
    let was_idle = inner.idle_threads.remove(thread);
    let previous = inner
        .active_turn_ids
        .insert(thread.to_string(), turn.to_string());
    if was_idle || previous.as_deref() != Some(turn) {
        inner.fact_revision += 1;
    }
}

fn take_pending_echo(
    inner: &mut Inner,
    thread_id: &str,
    id: Option<u64>,
) -> Option<PendingAcceptedUserInputEcho> {
    let queue = inner.accepted_user_input_echo_queue.get_mut(thread_id)?;
    let pending = match id {
        Some(id) => {
            let pos = queue.iter().position(|echo| echo.id == id)?;
            queue.remove(pos)
        }
        None => queue.pop_front(),
    };
    if queue.is_empty() {
        inner.accepted_user_input_echo_queue.remove(thread_id);
    }
    pending
}

fn bind_accepted_echo_entry(inner: &mut Inner, thread_id: &str, echo: AcceptedUserInputEcho) {
    let queue = inner
        .accepted_user_input_echoes
        .entry(thread_id.to_string())
        .or_default();
    queue.push_back(echo);
    while queue.len() > ACCEPTED_ECHO_LIMIT {
        queue.pop_front();
    }
}

fn clear_active_for_non_active_thread(
    inner: &mut Inner,
    thread: &str,
    active_turn: Option<&str>,
) {
    let mut changed = inner.active_turn_ids.remove(thread).is_some();
    changed |= inner.idle_threads.remove(thread);
    if let Some(turn) = active_turn {
        let key = (thread.to_string(), turn.to_string());
        if inner.native_terminals.insert(key.clone()) {
            changed = true;
            inner.native_terminal_order.push_back(key);
            while inner.native_terminal_order.len() > RECENT_COMPLETIONS_LIMIT {
                if let Some(old) = inner.native_terminal_order.pop_front() {
                    inner.native_terminals.remove(&old);
                    if !inner
                        .native_terminals
                        .iter()
                        .any(|(thread, _)| thread == &old.0)
                    {
                        inner.idle_threads.remove(&old.0);
                    }
                }
            }
        }
    }
    if changed {
        inner.fact_revision += 1;
    }
}

fn clear_authority(inner: &mut Inner, thread: &str) {
    let active = inner.active_turn_ids.remove(thread).is_some();
    let idle = inner.idle_threads.remove(thread);
    if active || idle {
        inner.fact_revision += 1;
    }
}

fn accepted_user_input_text(event: &WsEvent) -> Option<&str> {
    match event {
        WsEvent::AgentUpdate {
            kind: AgentUpdateKind::UserInput,
            data,
            ..
        } => data.get("text").and_then(serde_json::Value::as_str),
        _ => None,
    }
}

fn ensure_accepted_user_input_id(event: &mut WsEvent) {
    let WsEvent::AgentUpdate {
        kind: AgentUpdateKind::UserInput,
        data: serde_json::Value::Object(obj),
        ..
    } = event
    else {
        return;
    };
    let has_id = obj
        .get("clientMessageId")
        .or_else(|| obj.get("client_message_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .is_some_and(|id| !id.is_empty());
    if !has_id {
        obj.insert(
            "clientMessageId".into(),
            serde_json::Value::String(format!("codex_user_{}", uuid::Uuid::new_v4().simple())),
        );
    }
}

#[cfg(test)]
#[path = "../../tests/unit/app_server_turn_completion.rs"]
mod ownership_tests;
