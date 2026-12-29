//! `CodexAppServerTransport` — delivers injected turns to a headed codex app-server session
//! via `turn/start` on the app-server's JSON-RPC socket, instead of writing into a PTY.
//!
//! This is the third transport in the routing priority order used by `RoutingTurnExec`:
//! codex-app-server (this module) → PTY/tmux → ACP.
//!
//! Each session maps to a `(Arc<CodexAppServerClient>, thread_id)` pair. The client sends
//! `turn/start { threadId, input: [{type:"text", text}] }` over the shared JSON-RPC connection.
//! The batch is rendered with recipient addressee framing (`render_identified_input_for`) before
//! transmission so the harness receives the full `<nexus-batch …>…</nexus-batch>` envelope
//! (same as the PTY path).
//! Bus delivery (`inject_turn`) is model-receipt-aware when Codex returns a turn id. A successful
//! app-server handoff is not enough to mark Nexus inbox rows delivered; model progress or a
//! terminal completion proves the input reached context. Direct operator prompts are
//! acceptance-based, but the native active turn id keeps later durable prompt rows at the visible
//! Queue boundary. Explicit steering uses `turn/steer` through a separate control lane.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use nexus_common::input_receipt::InputReceiptKind;
use nexus_common::render_identified_input_for;
use nexus_contracts::batch::NexusBatch;
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::{
    AgentTurnExecutionPort, ContractError, EventSink, InjectError, InjectResult, PortResult,
};
use nexus_contracts::{
    RemoveRequest, RemoveResponse, SpawnRequest, SpawnResponse, SteerCapability, SteerDelivery,
    SteerResponse, WsEvent,
};
use tokio::sync::Mutex as AsyncMutex;

use super::provider_limit::{classify_rpc_error, classify_turn_error};
use super::turn_completion::{CodexTurnTracker, QueuedAcceptedEvent, QueuedAcceptedUserInputEcho};
use super::{CodexAppServerClient, CodexRpcError};

// Return catalog failures inside the Gateway's 30-second IPC request deadline.
const MODEL_CATALOG_TIMEOUT: Duration = Duration::from_secs(8);
pub(super) const SETTINGS_WAIT_IDLE: &str = "native model waits for verified idle";
const SETTINGS_POLL: Duration = Duration::from_millis(50);
const SETTINGS_AUTH_RECHECK: Duration = Duration::from_millis(500);
const TURN_COMPLETION_TIMEOUT: Duration = Duration::from_secs(600);
const PROMPT_INPUT_RECEIPT_TIMEOUT: Duration = Duration::from_secs(30);
/// A Lens prompt steered into a running turn waits this long for Codex's userMessage echo before
/// it reports `native_queued` (Codex accepted it via `turn/steer`; the echo still settles it).
/// Bounded inside the operator prompt execution budget.
const OPERATOR_STEER_ECHO_WAIT: Duration = Duration::from_secs(20);
/// Bus input steered into a running turn waits this long for its echo before it returns
/// `NativeQueued`: Codex accepted it through `turn/steer` and records it at its next tool-call
/// boundary, which can be minutes away. The exact echo still settles it, in the background, so
/// the caller's completion timeout never runs out on a running turn and the next message can be
/// written at once.
const BUS_STEER_ECHO_PROMPT_WAIT: Duration = Duration::from_secs(2);
/// Outer safety bound on a queued bus steer's echo. It normally settles sooner: on the echo, when
/// the turn closes without it, or when the binding is revoked.
const BUS_STEER_ECHO_WAIT: Duration = Duration::from_secs(3600);
/// Prefix dispatch reads as "delivery outcome unknown": never replayed, never a lane failure.
const DELIVERY_UNCERTAIN_PREFIX: &str = "headed_delivery_uncertain:";

struct PromptAcceptanceCleanup {
    tracker: CodexTurnTracker,
    accepted_event: QueuedAcceptedEvent,
    accepted_echo: QueuedAcceptedUserInputEcho,
    text: String,
    turn_id: Option<String>,
    /// Cleared when the input stays accepted by Codex (steered, echo still owed): its queued
    /// accepted event and echo marker must survive so the echo settles it.
    armed: bool,
}

#[derive(Clone)]
pub(super) struct CapturedSharedBinding {
    client: Arc<CodexAppServerClient>,
    thread_id: String,
    tracker: CodexTurnTracker,
    start_lock: Arc<AsyncMutex<()>>,
}

impl CapturedSharedBinding {
    pub(super) fn same_owner(&self, other: &CodexTurnTracker) -> bool {
        self.tracker.same_owner(other)
    }

    pub(super) fn begin_retirement(&self) -> bool {
        self.tracker.begin_retirement()
    }

    pub(super) fn is_current(
        &self,
        transport: &CodexAppServerTransport,
        session: &SessionId,
    ) -> bool {
        transport.owns_binding(session, &self.tracker)
    }

    /// Issue native `turn/interrupt` for the captured active turn on this exact
    /// `(client, thread_id, turn_id)` and await bounded terminal/idle settlement BEFORE the
    /// caller revokes the tracker or aborts the forwarder.
    ///
    /// Returns a held start reservation if native idle and start settlement are confirmed
    /// within `timeout`, and `Err(reason)` if interruption or terminal settlement could not
    /// be confirmed (fail closed).
    pub(super) async fn interrupt_and_settle(
        &self,
        transport: &CodexAppServerTransport,
        session: &SessionId,
        timeout: Duration,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if !self.is_current(transport, session) || self.tracker.is_revoked() {
                return Err("captured Codex binding was revoked before native stop settled".into());
            }
            let Some(turn_id) = self.tracker.active_turn_id(&self.thread_id) else {
                // A native start can be admitted before its reply/notification supplies an ID.
                // Injections may retain the lane through completion, so first interrupt active
                // turns before this wait; poll only to recheck that newly observed active turn.
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(
                        "native start lane did not settle before retirement deadline".into(),
                    );
                }
                let guard = match tokio::time::timeout(
                    remaining.min(Duration::from_millis(25)),
                    self.start_lock.clone().lock_owned(),
                )
                .await
                {
                    Ok(guard) => guard,
                    Err(_) => continue,
                };
                if !self.is_current(transport, session) || self.tracker.is_revoked() {
                    return Err("captured Codex binding changed before idle proof".into());
                }
                self.client
                    .check_raw_start_settled()
                    .map_err(|_| "raw native start remains unsettled".to_string())?;
                self.client
                    .check_queued_start_settled()
                    .map_err(|_| "queued native start remains unsettled".to_string())?;
                if self.tracker.active_turn_id(&self.thread_id).is_none() {
                    if self.tracker.observe_turn(&self.thread_id).state
                        != nexus_contracts::TurnState::VerifiedIdle
                    {
                        return Err("captured native thread has no verified idle evidence".into());
                    }
                    // Retain this guard through final exact-owner unbind. New input admission
                    // is already closed; an old waiter cannot start between proof and detach.
                    return Ok(guard);
                }
                drop(guard);
                continue;
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out waiting for native turn {}/{} to settle",
                    self.thread_id, turn_id
                ));
            }
            match tokio::time::timeout(
                remaining,
                self.client.turn_interrupt(&self.thread_id, &turn_id),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    if self.tracker.active_turn_id(&self.thread_id).as_deref()
                        != Some(turn_id.as_str())
                    {
                        continue;
                    }
                    return Err(format!(
                        "native turn/interrupt refused for {}/{}: {error}",
                        self.thread_id, turn_id
                    ));
                }
                Err(_) => {
                    return Err(format!(
                        "native turn/interrupt timed out for {}/{}",
                        self.thread_id, turn_id
                    ));
                }
            }

            if self.tracker.active_turn_id(&self.thread_id).as_deref() != Some(turn_id.as_str()) {
                continue;
            }
            let wait_remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if wait_remaining.is_zero() {
                return Err(format!(
                    "timed out awaiting native terminal settlement for {}/{}",
                    self.thread_id, turn_id
                ));
            }
            let wait_res = tokio::select! {
                res = self.tracker.wait_for_completion(&self.thread_id, &turn_id, wait_remaining) => res,
                _ = self.tracker.revoked() => {
                    return Err("captured Codex binding was revoked while awaiting native stop settlement".into());
                }
            };
            match wait_res {
                Ok(()) | Err(super::turn_completion::CodexTurnWaitError::Failed(_)) => {
                    if self.tracker.is_revoked() {
                        return Err(
                            "captured Codex binding was revoked during stop settlement".into()
                        );
                    }
                }
                Err(error) => {
                    return Err(format!(
                        "native turn {}/{} did not confirm terminal settlement: {error}",
                        self.thread_id, turn_id
                    ));
                }
            }
        }
    }
}

/// Per-binding gate attached when launch-config reconciliation was deferred because a native
/// turn was already active on a surviving `codex app-server` (T-997 R2).
///
/// While `!is_ready()`:
/// - Steers into the stale active turn are refused visibly.
/// - Successor turn starts wait for native idle, take `Binding::start_lock`, and call
///   [`Self::ensure_ready`] on this exact owner so the stale thread is cold-reloaded with the
///   new MCP/shell identity BEFORE `turn/start` ever runs.
#[async_trait]
pub(super) trait ConfigReconcileGate: Send + Sync {
    fn is_ready(&self) -> bool;
    async fn ensure_ready(&self, tracker: &CodexTurnTracker) -> Result<(), PreStartError>;
}

const CONFIG_RECONCILE_PENDING: &str = "codex launch-config reconciliation is pending until the active turn settles; refusing dispatch on stale thread configuration";

fn config_reconcile_pending_error() -> ContractError {
    ContractError {
        code: -32004,
        message: CONFIG_RECONCILE_PENDING.into(),
    }
}

/// A local refusal before native input is admitted. Only a positively identified
/// pending reconciliation can return mail to dispatch; ordinary errors must not
/// become deferrals based on their code or message text.
pub(super) enum PreStartError {
    Deferred(ContractError),
    Contract(ContractError),
}

impl PreStartError {
    pub(super) fn active_config_reconcile() -> Self {
        Self::Deferred(config_reconcile_pending_error())
    }

    fn into_bus_queue_error(self) -> ContractError {
        match self {
            Self::Deferred(mut error) => {
                error.message = format!("headed_pre_entry_deferred: {}", error.message);
                error
            }
            Self::Contract(error) => error,
        }
    }
}

impl From<ContractError> for PreStartError {
    fn from(error: ContractError) -> Self {
        Self::Contract(error)
    }
}

impl From<PreStartError> for ContractError {
    fn from(error: PreStartError) -> Self {
        match error {
            PreStartError::Deferred(error) | PreStartError::Contract(error) => error,
        }
    }
}

#[derive(Clone)]
struct Binding {
    client: Arc<CodexAppServerClient>,
    thread_id: String,
    tracker: CodexTurnTracker,
    start_lock: Arc<AsyncMutex<()>>,
    /// Operator (Lens) prompts waiting for `start_lock`; bus starts yield to them.
    operator_waiting: Arc<std::sync::atomic::AtomicUsize>,
    operator_released: Arc<tokio::sync::Notify>,
    selection_lock: Arc<AsyncMutex<()>>,
    config_reconcile: Option<Arc<dyn ConfigReconcileGate>>,
    /// Non-blocking fence held during idle mode-switch teardown so new starts/steers are
    /// rejected without holding `start_lock` across `interrupt_and_settle`.
    teardown_fenced: Arc<std::sync::atomic::AtomicBool>,
}

/// Exclusive mode-switch teardown fence for an idle headed Codex app-server binding.
///
/// Clears automatically on drop so aborted switches restore normal dispatch cleanly.
pub struct CodexIdleTeardownGuard {
    teardown_fenced: Arc<std::sync::atomic::AtomicBool>,
}

impl Drop for CodexIdleTeardownGuard {
    fn drop(&mut self) {
        self.teardown_fenced
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

fn teardown_fenced_error() -> ContractError {
    ContractError {
        code: nexus_contracts::codes::CONFLICT,
        message: "codex runtime is undergoing mode-switch teardown".into(),
    }
}

impl Binding {
    fn is_teardown_fenced(&self) -> bool {
        self.teardown_fenced
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn config_reconcile_pending(&self) -> bool {
        self.config_reconcile
            .as_ref()
            .is_some_and(|gate| !gate.is_ready())
    }

    async fn ensure_config_ready(&self) -> Result<(), PreStartError> {
        if let Some(gate) = &self.config_reconcile {
            if !gate.is_ready() {
                gate.ensure_ready(&self.tracker).await?;
            }
        }
        Ok(())
    }
    /// Take the `turn/start` lane. Operator prompts go ahead of bus input that has not started;
    /// the lane is held only through the start and its echo, never while a turn runs.
    async fn lock_start(&self, operator: bool) -> tokio::sync::OwnedMutexGuard<()> {
        use std::sync::atomic::Ordering;
        if operator {
            struct Ticket<'a>(&'a Binding);
            impl Drop for Ticket<'_> {
                fn drop(&mut self) {
                    self.0.operator_waiting.fetch_sub(1, Ordering::SeqCst);
                    self.0.operator_released.notify_waiters();
                }
            }
            self.operator_waiting.fetch_add(1, Ordering::SeqCst);
            let ticket = Ticket(self);
            let guard = self.start_lock.clone().lock_owned().await;
            drop(ticket);
            return guard;
        }
        loop {
            loop {
                let released = self.operator_released.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                if self.operator_waiting.load(Ordering::SeqCst) == 0 {
                    break;
                }
                released.await;
            }
            let guard = self.start_lock.clone().lock_owned().await;
            if self.operator_waiting.load(Ordering::SeqCst) == 0 {
                return guard;
            }
        }
    }
}

fn delivery_uncertain(message: impl std::fmt::Display) -> ContractError {
    ContractError {
        code: nexus_contracts::codes::DELIVERY_UNCERTAIN,
        message: format!("{DELIVERY_UNCERTAIN_PREFIX} {message}"),
    }
}

tokio::task_local! {
    // Rejection fence only: ordinary delivery still resolves its normal transport. The scope
    // stays on this awaited task and is not inherited by spawned or detached work.
    static CODEX_BOOT_OWNER: (CodexAppServerTransport, SessionId, CodexTurnTracker);
}

/// Exact native owner captured before a fresh headed boot turn. Never follows a replacement
/// binding with the same runtime or thread id across an await.
pub struct CodexViewerReadiness {
    transport: CodexAppServerTransport,
    session: SessionId,
    binding: Binding,
}

impl CodexViewerReadiness {
    /// Await ordinary AppState boot delivery without creating detached work.
    pub async fn run_initial_prompt<T>(&self, future: impl std::future::Future<Output = T>) -> T {
        CODEX_BOOT_OWNER
            .scope(
                (
                    self.transport.clone(),
                    self.session.clone(),
                    self.binding.tracker.clone(),
                ),
                future,
            )
            .await
    }
    /// Fence a synchronous viewer mutation with the same lock used to replace or retire owners.
    pub fn with_current<T>(&self, f: impl FnOnce() -> T) -> PortResult<T> {
        let sessions = self.transport.sessions.lock().unwrap();
        let current = sessions.get(&self.session).is_some_and(|slot| {
            slot.candidate.is_none()
                && slot
                    .binding
                    .as_ref()
                    .is_some_and(|binding| binding.tracker.same_owner(&self.binding.tracker))
        });
        if !current || self.binding.tracker.is_revoked() {
            return Err(binding_revoked());
        }
        Ok(f())
    }
    async fn model_catalog(
        &self,
        timeout: Duration,
    ) -> Result<Vec<super::model_catalog::ModelOption>, CodexRpcError> {
        let provider = self
            .with_switch_state(|state| state.model_provider.clone())
            .map_err(|_| CodexRpcError::Closed)?;
        // One deadline bounds the whole paged read, including waiting for the writer.
        let mut options = tokio::select! {
            _ = self.binding.tracker.revoked() => Err(CodexRpcError::Closed),
            result = tokio::time::timeout(timeout, super::model_catalog::list(&self.binding.client,provider.as_deref())) =>
                result.map_err(|_| CodexRpcError::Timeout)?,
        }?;
        self.with_switch_state(|state| state.retain_usable(&mut options))
            .map_err(|_| CodexRpcError::Closed)?;
        Ok(options)
    }

    fn with_switch_state<T>(
        &self,
        f: impl FnOnce(&mut super::model_switch::State) -> T,
    ) -> PortResult<T> {
        self.with_current(|| self.binding.tracker.with_switch_state(self.thread_id(), f))?
            .ok_or_else(binding_revoked)
    }

    /// Only the captured owner may consume this choice. The start lane is
    /// free for Stop/steer while we wait; every write is checked again after
    /// the socket writer is ready, not just when the task sees idle.
    async fn apply_settings_when_idle(self, id: u64) {
        let tracker = &self.binding.tracker;
        let thread = self.thread_id();
        let client = &self.binding.client;
        let mut next_auth = tokio::time::Instant::now();
        loop {
            if tokio::time::Instant::now() >= next_auth {
                if !matches!(
                    self.with_switch_state(|state| state.settings_live(id)),
                    Ok(true)
                ) {
                    return;
                }
                next_auth = tokio::time::Instant::now() + SETTINGS_AUTH_RECHECK;
            }
            if tracker.observe_turn(thread).state != nexus_contracts::TurnState::VerifiedIdle {
                tokio::select! {
                    _ = tracker.revoked() => return,
                    _ = tokio::time::sleep(SETTINGS_POLL) => continue,
                }
            }
            let Ok(_start) =
                tokio::time::timeout(SETTINGS_POLL, self.binding.lock_start(true)).await
            else {
                continue;
            };
            let fence_write =
                client
                    .rpc
                    .request_prepared(super::model_switch::SETTINGS_UPDATE, |submit| {
                        self.with_current(|| {
                            client
                                .check_raw_start_settled()
                                .map_err(|_| CodexRpcError::NotAdmitted(SETTINGS_WAIT_IDLE))?;
                            tracker.admit_settings_update(thread, id, submit)
                        })
                        .map_err(|_| CodexRpcError::Closed)?
                    });
            let write = tokio::select! {
                _ = tracker.revoked() => return,
                result = tokio::time::timeout(MODEL_CATALOG_TIMEOUT, fence_write) => result.unwrap_or(Err(CodexRpcError::Timeout)),
            };
            let (reason, refused) = match write {
                Err(CodexRpcError::NotAdmitted(SETTINGS_WAIT_IDLE)) => {
                    drop(_start);
                    tokio::time::sleep(SETTINGS_POLL).await;
                    continue;
                }
                Err(CodexRpcError::Rpc { code: -32601, .. }) => {
                    ("native_thread_settings_unsupported", false)
                }
                Err(CodexRpcError::Rpc { .. }) => ("settings_update_rejected", true),
                Ok(ack) if ack.is_object() => {
                    let mut fence = None;
                    let read = client.rpc.request_with_admission(
                        super::protocol::method::THREAD_READ,
                        serde_json::json!({"threadId":thread,"includeTurns":false}),
                        |submit| {
                            self.with_switch_state(|state| {
                                fence = state.settings_read_fence(id);
                                if fence.is_some() {
                                    submit()
                                } else {
                                    Err(CodexRpcError::Closed)
                                }
                            })
                            .map_err(|_| CodexRpcError::Closed)?
                        },
                    );
                    let read = tokio::select! {
                        _ = tracker.revoked() => return,
                        result = tokio::time::timeout(Duration::from_secs(2), read) => result,
                    };
                    if let (Ok(Ok(result)), Some(fence)) = (read, fence) {
                        if matches!(
                            self.with_current(
                                || tracker.confirm_settings_update(thread, id, fence, &result)
                            ),
                            Ok(true)
                        ) {
                            return;
                        }
                    }
                    ("settings_readback_unconfirmed", false)
                }
                _ => ("settings_update_outcome_unknown", false),
            };
            let _ =
                self.with_switch_state(|state| state.finish_settings_failure(id, reason, refused));
            return;
        }
    }

    pub fn is_current(&self) -> bool {
        !self.binding.tracker.is_revoked()
            && self
                .transport
                .owns_binding(&self.session, &self.binding.tracker)
    }

    pub fn thread_id(&self) -> &str {
        &self.binding.thread_id
    }

    pub fn ensure_current(&self) -> PortResult<()> {
        if self.is_current() {
            Ok(())
        } else {
            Err(binding_revoked())
        }
    }

    /// One deadline bounds all read attempts (including an unresponsive RPC). A matching,
    /// non-ephemeral native thread with saved history and a rollout path is resumable by the TUI.
    pub async fn wait_saved(&self, timeout: Duration) -> PortResult<()> {
        self.ensure_current()?;
        let deadline = tokio::time::Instant::now() + timeout;
        let mut last = "saved history not readable".to_string();
        loop {
            let read = tokio::select! {
                _ = self.binding.tracker.revoked() => return Err(binding_revoked()),
                result = tokio::time::timeout_at(deadline, self.binding.client.thread_read_saved(self.thread_id())) => result,
            };
            self.ensure_current()?;
            match read {
                Ok(Ok(value)) => {
                    let thread = &value["thread"];
                    if thread["id"].as_str() == Some(self.thread_id())
                        && thread["ephemeral"].as_bool() == Some(false)
                        && thread["path"].as_str().is_some_and(|path| !path.is_empty())
                        && thread["turns"]
                            .as_array()
                            .is_some_and(|turns| !turns.is_empty())
                    {
                        return Ok(());
                    }
                    last = "native saved-history response did not match the captured thread".into();
                }
                Ok(Err(error)) => last = error.to_string(),
                Err(_) => {}
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(ContractError { code: -32004, message: format!(
                    "timed out waiting for saved Codex history for thread {} (runtime {}): {last}", self.thread_id(), self.session.0) });
            }
            tokio::select! {
                _ = self.binding.tracker.revoked() => return Err(binding_revoked()),
                _ = tokio::time::sleep_until(deadline.min(tokio::time::Instant::now() + Duration::from_millis(100))) => {}
            }
        }
    }
}

/// Private snapshot of the published registration, acquired while its map is locked.
pub(super) struct AcpBinding {
    pub(super) raw: super::raw_turn::RawTurnClient,
    pub(super) tracker: CodexTurnTracker,
    pub(super) start_lock: Arc<AsyncMutex<()>>,
}

#[derive(Default)]
struct SessionSlot {
    binding: Option<Binding>,
    candidate: Option<CodexTurnTracker>,
    /// True while `candidate` is performing a launch-config reconciliation that must fence
    /// dispatch on any prior published `binding` (even when that prior binding had
    /// `config_reconcile: None`) until reconciliation either publishes or rolls back cleanly
    /// before native mutation.
    candidate_fences_binding: bool,
    candidate_notify: Arc<tokio::sync::Notify>,
}

impl Drop for PromptAcceptanceCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.tracker.cancel_accepted_event(&self.accepted_event);
        self.tracker.tombstone_cancelled_user_input_echo(
            &self.accepted_echo,
            self.turn_id.as_deref(),
            &self.text,
        );
    }
}

/// Delivers injected turns / operator prompts to a headed codex app-server session
/// by calling `turn/start` on a dedicated inject client. Each session is bound with
/// `bind(session, client, thread_id)` by [`super::bridge::CodexBridge`] after the
/// human TUI's rollout has been discovered and resumed.
///
/// `Clone` is cheap — all state is behind `Arc<Mutex<…>>`.
#[derive(Clone, Default)]
pub struct CodexAppServerTransport {
    sessions: Arc<Mutex<HashMap<SessionId, SessionSlot>>>,
    owned_children: super::bridge::OwnedChildren,
    /// Serializes Nexus-owned `turn/start` boundaries per session. Durable prompts and realtime
    /// bus delivery run on independent lanes and must not race two starts onto one Codex thread.
    /// Sessions whose codex app-server PROCESS is alive — marked at launch, independent of
    /// `sessions` (the turn-routing binding), which is only populated after first-turn discovery.
    /// Value = the app-server root OS pid when the daemon spawned it; `None` for stamp-only
    /// marks (adopted sockets). Liveness is PROCESS-BACKED: a stamp without a verifiable pid
    /// never counts as alive, so a stale mark cannot mask a dead agent. A fresh pre-thread
    /// app-server with a live process remains alive.
    live: Arc<Mutex<HashMap<SessionId, Option<u32>>>>,
    turn_tracker: CodexTurnTracker,
}

/// Whether an OS pid is currently running and live (unix: `/proc/<pid>` is not zombie; elsewhere: assume yes).
fn os_pid_alive(pid: u32) -> bool {
    #[cfg(any(target_os = "linux", windows))]
    {
        nexus_common::process_ids::process_identity_for_pid(pid).is_some_and(|ident| ident.is_live)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        true
    }
}

impl CodexAppServerTransport {
    /// Register a callback invoked whenever a published Codex app-server receives `account/updated`.
    /// Receives the published Codex thread id as an account-change invalidation signal so the
    /// daemon can kick readiness inspection; `account/updated` is NOT positive proof that setup is
    /// complete.
    pub fn set_account_updated_hook(&self, hook: Arc<dyn Fn(&str) + Send + Sync>) {
        self.turn_tracker.set_account_updated_hook(hook);
    }

    /// Resolve the bound Nexus session id currently owning Codex `thread_id`, if any.
    pub fn session_for_thread(&self, thread_id: &str) -> Option<SessionId> {
        let sessions = self.sessions.lock().unwrap();
        sessions.iter().find_map(|(session, slot)| {
            slot.binding
                .as_ref()
                .filter(|binding| binding.thread_id == thread_id)
                .map(|_| session.clone())
        })
    }

    /// Return the currently published owner tracker for `session`, if bound.
    #[doc(hidden)]
    pub fn bound_tracker(&self, session: &SessionId) -> Option<CodexTurnTracker> {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .and_then(|slot| slot.binding.as_ref().map(|binding| binding.tracker.clone()))
    }

    pub fn capture_viewer_readiness(
        &self,
        session: &SessionId,
    ) -> PortResult<CodexViewerReadiness> {
        Ok(CodexViewerReadiness {
            transport: self.clone(),
            session: session.clone(),
            binding: self.client_for(session)?,
        })
    }

    pub(super) fn capture_acp_binding(
        &self,
        session: &SessionId,
    ) -> Result<AcpBinding, nexus_contracts::AcpPortError> {
        let sessions = self.sessions.lock().unwrap();
        let slot = sessions
            .get(session)
            .ok_or(nexus_contracts::AcpPortError::Unsupported)?;
        let binding = slot
            .binding
            .as_ref()
            .ok_or(nexus_contracts::AcpPortError::Unsupported)?;
        if binding.config_reconcile_pending()
            || (slot.candidate.is_some() && slot.candidate_fences_binding)
        {
            return Err(nexus_contracts::AcpPortError::StaleBinding);
        }
        let raw = binding
            .client
            .capture_raw_turn()
            .map_err(|_| nexus_contracts::AcpPortError::StaleBinding)?;
        if raw.thread() != binding.thread_id {
            return Err(nexus_contracts::AcpPortError::StaleBinding);
        }
        Ok(AcpBinding {
            raw,
            tracker: binding.tracker.clone(),
            start_lock: binding.start_lock.clone(),
        })
    }
    /// Execute without awaiting only when this exact captured reporting owner is still bound.
    pub fn with_current_model_binding<T>(
        &self,
        session: &SessionId,
        reporting: &nexus_agent::adapter::NativeModelReporting,
        f: impl FnOnce(&str) -> T,
    ) -> Option<T> {
        let sessions = self.sessions.lock().unwrap();
        let binding = sessions.get(session)?.binding.as_ref()?;
        binding
            .tracker
            .with_model_binding(&binding.thread_id, reporting, f)
    }

    /// Re-attach a freshly claimed model observer onto an already-bound live Codex thread ONLY
    /// when its prior observer was closed/revoked.
    pub fn reattach_model_reporting(
        &self,
        session: &SessionId,
        reporting: nexus_agent::adapter::NativeModelReporting,
    ) -> Option<String> {
        let sessions = self.sessions.lock().unwrap();
        let binding = sessions.get(session)?.binding.as_ref()?;
        binding
            .tracker
            .reattach_model_reporting(&binding.thread_id, reporting)
            .then(|| binding.thread_id.clone())
    }

    /// Read the native picker from the exact published connection. An incomplete catalog never
    /// authorizes a switch or hides model observations already received from this connection.
    pub async fn headed_model_state(&self, session: &SessionId) -> PortResult<serde_json::Value> {
        let owner = self.capture_viewer_readiness(session)?;
        owner.ensure_current()?;
        let (options, reason) = match owner.model_catalog(MODEL_CATALOG_TIMEOUT).await {
            Ok(options) if options.is_empty() => (options, Some("native_model_catalog_empty")),
            Ok(options) => (options, None),
            Err(_) => (Vec::new(), Some("native_model_catalog_unavailable")),
        };
        owner.with_switch_state(|state| {
            let reason = if state.settings_unsupported { Some("native_thread_settings_unsupported") } else { reason };
            let methods: Vec<_> = reason.is_none().then_some(super::model_switch::METHOD).into_iter().collect();
            serde_json::json!({
                "modelCatalog": {
                    "source": super::model_catalog::SOURCE,
                    "options": options,
                    "effortAvailability": if reason.is_none() { "available" } else { "unavailable" },
                },
                "nativeSessionId": owner.thread_id(),
                "reason": reason,
                "methods": methods,
                "reportedActive": state.reported_active,
                "modelSwitch": state.facts(),
            })
        })
    }

    /// Validate against the current connection's complete picker. A valid replacement can
    /// arrive while a previous turn runs, including while a queued prompt waits for its boundary.
    pub async fn queue_model_switch(
        &self,
        session: &SessionId,
        params: serde_json::Value,
        check: super::model_switch::ConfigureCheck,
    ) -> PortResult<serde_json::Value> {
        let request: nexus_contracts::headed_models::QueuedModelSwitchParams =
            serde_json::from_value(params).map_err(|_| ContractError {
                code: -32602,
                message: "expected sessionId, modelId and optional effort".into(),
            })?;
        if request.session_id != session.0 {
            return Err(ContractError {
                code: -32602,
                message: "sessionId does not match captured session".into(),
            });
        }
        let choice = super::model_switch::Selection {
            model_id: request.model_id,
            effort: request.effort,
        };
        let owner = self.capture_viewer_readiness(session)?;
        let _guard = owner.binding.selection_lock.lock().await;
        owner.ensure_current()?;
        let catalog = owner.model_catalog(MODEL_CATALOG_TIMEOUT).await;
        let validation = catalog
            .as_ref()
            .map_err(|_| ("native_model_catalog_unavailable", -32004))
            .and_then(|options| choice.validate(options).map_err(|reason| (reason, -32602)));
        let direct = owner.binding.client.native_settings;
        let (id, reply) = owner.with_switch_state(|state| {
            check().map_err(|reason| ContractError {
                code: nexus_contracts::codes::UNAUTHORIZED,
                message: reason.into(),
            })?;
            // Recheck under the owner lock: a denial can arrive while the
            // complete native listing is in flight.
            let validation = if state.model_denied(&choice.model_id) {
                Err(("model_not_usable", -32602))
            } else {
                validation
            };
            if let Err((reason, code)) = validation {
                state.reject(&choice, reason);
                return Err(ContractError {
                    code,
                    message: reason.into(),
                });
            }
            if direct {
                let (id, reply) =
                    state
                        .queue_settings(choice, check)
                        .map_err(|reason| ContractError {
                            code: -32004,
                            message: reason.into(),
                        })?;
                Ok((Some(id), reply))
            } else {
                Ok((None, state.queue(choice, check)))
            }
        })??;
        drop(_guard);
        if let Some(id) = id {
            tokio::spawn(owner.apply_settings_when_idle(id));
        }
        Ok(reply)
    }

    pub(super) fn with_owned_children(owned_children: super::bridge::OwnedChildren) -> Self {
        Self {
            owned_children,
            ..Self::default()
        }
    }

    /// An owned child's exit is authoritative even if its turn or viewer is still bound.
    pub fn owned_process_alive(&self, session: &SessionId) -> Option<bool> {
        self.owned_children.alive(session)
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// Default-denied live-port composition over this transport's published owners.
    /// Trusted embeddings can construct `CodexAcpSessionPort::with_unattended_policy`
    /// explicitly; native legacy approval mode never supplies that authority.
    pub fn acp_session_port(&self) -> super::acp_session::CodexAcpSessionPort {
        super::acp_session::CodexAcpSessionPort::new(self.clone())
    }
    /// Parse only the trusted daemon startup setting, never launch/project/wire
    /// metadata. This grant leaves Core authorization and native callback policy
    /// unchanged; an invalid value is a startup error, not a permissive fallback.
    pub fn acp_session_port_from_setting(
        &self,
        setting: Option<&str>,
    ) -> Result<Arc<dyn nexus_contracts::AcpSessionPort>, &'static str> {
        match setting {
            None | Some("deny") => Ok(Arc::new(self.acp_session_port())),
            Some("existing-unattended") => Ok(Arc::new(
                super::acp_session::CodexAcpSessionPort::with_unattended_policy(
                    self.clone(),
                    Arc::new(|_, _| true),
                ),
            )),
            Some(_) => Err("trusted headed ACP setting must be deny or existing-unattended"),
        }
    }

    /// Shared tracker used by the notification forwarder to complete turns started by this
    /// transport.
    pub fn turn_tracker(&self) -> CodexTurnTracker {
        self.turn_tracker.clone()
    }

    /// Bind `session` to a connected inject client + the thread it owns.
    /// Called once per session after `CodexAppServerClient::connect` + `thread_resume`.
    pub fn bind(&self, session: SessionId, client: Arc<CodexAppServerClient>, thread_id: String) {
        let owner = self.begin_binding(&session, Some(thread_id.clone()));
        if client.install_tracker(owner.clone()) {
            self.publish_binding(&session, &owner, client, thread_id);
        } else {
            self.cancel_binding(&session, &owner);
        }
    }

    pub(super) fn begin_binding(
        &self,
        session: &SessionId,
        thread: Option<String>,
    ) -> CodexTurnTracker {
        self.begin_binding_with_reporting(session, thread, None)
    }

    pub(super) fn create_unpublished_owner(
        &self,
        thread: Option<String>,
        reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> CodexTurnTracker {
        self.turn_tracker
            .new_owner_with_reporting(thread, reporting)
    }

    pub(super) fn publish_unpublished_binding_with_reconcile(
        &self,
        session: &SessionId,
        owner: &CodexTurnTracker,
        client: Arc<CodexAppServerClient>,
        thread_id: String,
        config_reconcile: Option<Arc<dyn ConfigReconcileGate>>,
    ) -> bool {
        {
            let mut sessions = self.sessions.lock().unwrap();
            let slot = sessions.entry(session.clone()).or_default();
            if let Some(previous) = slot.candidate.take() {
                previous.revoke_owner();
            }
            slot.candidate = Some(owner.clone());
            slot.candidate_fences_binding = false;
            slot.candidate_notify.notify_waiters();
        }
        self.publish_binding_with_reconcile(session, owner, client, thread_id, config_reconcile)
    }

    pub(super) fn begin_binding_with_reporting(
        &self,
        session: &SessionId,
        thread: Option<String>,
        reporting: Option<nexus_agent::adapter::NativeModelReporting>,
    ) -> CodexTurnTracker {
        let mut sessions = self.sessions.lock().unwrap();
        let slot = sessions.entry(session.clone()).or_default();
        if let Some(previous) = slot.candidate.take() {
            previous.revoke_owner();
        }
        let owner = self
            .turn_tracker
            .new_owner_with_reporting(thread, reporting);
        slot.candidate = Some(owner.clone());
        slot.candidate_fences_binding = false;
        slot.candidate_notify.notify_waiters();
        owner
    }

    /// Fence any prior live binding for `session` while `owner` is the active candidate
    /// performing launch-config reconciliation.
    pub(super) fn fence_binding_while_candidate(
        &self,
        session: &SessionId,
        owner: &CodexTurnTracker,
    ) {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(slot) = sessions.get_mut(session) {
            if slot
                .candidate
                .as_ref()
                .is_some_and(|candidate| candidate.same_owner(owner))
            {
                slot.candidate_fences_binding = true;
                slot.candidate_notify.notify_waiters();
            }
        }
    }

    /// Synchronously revoke and unbind any previously published binding for `session` or
    /// `thread_id` whose owner is not `owner`. Called strictly BEFORE invalidating a stored
    /// launch-config digest or mutating native thread state (archive/unarchive/cold resume) so
    /// neither mid-flight prompts nor a post-mutation timeout/drop can dispatch on a stale prior
    /// binding (T-997 R2).
    pub(super) fn revoke_bindings_for_thread_except(
        &self,
        session: Option<&SessionId>,
        thread_id: &str,
        owner: &CodexTurnTracker,
    ) {
        let mut sessions = self.sessions.lock().unwrap();
        let mut to_remove = Vec::new();
        for (sess_id, slot) in sessions.iter_mut() {
            let matches = session.is_some_and(|sid| sid == sess_id)
                || slot
                    .binding
                    .as_ref()
                    .is_some_and(|binding| binding.thread_id == thread_id);
            if !matches {
                continue;
            }
            if slot
                .binding
                .as_ref()
                .is_some_and(|binding| !binding.tracker.same_owner(owner))
            {
                if let Some(previous) = slot.binding.take() {
                    previous.tracker.revoke_owner();
                    slot.candidate_notify.notify_waiters();
                }
            }
            if slot.binding.is_none() && slot.candidate.is_none() {
                to_remove.push(sess_id.clone());
            }
        }
        for sess_id in to_remove {
            sessions.remove(&sess_id);
        }
    }

    pub(super) fn candidate_notify(&self, session: &SessionId) -> Arc<tokio::sync::Notify> {
        let mut sessions = self.sessions.lock().unwrap();
        sessions
            .entry(session.clone())
            .or_default()
            .candidate_notify
            .clone()
    }

    pub(super) fn binding_is_current(&self, session: &SessionId, owner: &CodexTurnTracker) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|slot| {
                slot.candidate
                    .as_ref()
                    .is_some_and(|candidate| candidate.same_owner(owner))
            })
    }

    pub(super) fn owns_binding(&self, session: &SessionId, owner: &CodexTurnTracker) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|slot| {
                slot.candidate.as_ref().map_or_else(
                    || {
                        slot.binding
                            .as_ref()
                            .is_some_and(|binding| binding.tracker.same_owner(owner))
                    },
                    |candidate| candidate.same_owner(owner),
                )
            })
    }

    pub(super) fn cancel_binding(&self, session: &SessionId, owner: &CodexTurnTracker) {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(slot) = sessions.get_mut(session) {
            if slot
                .binding
                .as_ref()
                .is_some_and(|binding| binding.tracker.same_owner(owner))
            {
                return;
            }
            if slot
                .candidate
                .as_ref()
                .is_some_and(|candidate| candidate.same_owner(owner))
            {
                slot.candidate = None;
                slot.candidate_fences_binding = false;
                slot.candidate_notify.notify_waiters();
            }
            if slot.binding.is_none() && slot.candidate.is_none() {
                sessions.remove(session);
            }
        }
        owner.revoke_owner();
    }

    pub(super) fn unbind_all(&self) {
        let mut sessions = self.sessions.lock().unwrap();
        for (_, slot) in sessions.drain() {
            slot.candidate_notify.notify_waiters();
            if let Some(binding) = slot.binding {
                binding.tracker.revoke_owner();
            }
            if let Some(candidate) = slot.candidate {
                candidate.revoke_owner();
            }
        }
    }

    pub(super) fn publish_binding(
        &self,
        session: &SessionId,
        owner: &CodexTurnTracker,
        client: Arc<CodexAppServerClient>,
        thread_id: String,
    ) -> bool {
        self.publish_binding_with_reconcile(session, owner, client, thread_id, None)
    }

    pub(super) fn publish_binding_with_reconcile(
        &self,
        session: &SessionId,
        owner: &CodexTurnTracker,
        client: Arc<CodexAppServerClient>,
        thread_id: String,
        config_reconcile: Option<Arc<dyn ConfigReconcileGate>>,
    ) -> bool {
        let mut sessions = self.sessions.lock().unwrap();
        let Some(slot) = sessions.get_mut(session) else {
            return false;
        };
        if !slot
            .candidate
            .as_ref()
            .is_some_and(|candidate| candidate.same_owner(owner))
        {
            return false;
        }
        if !owner.publish_owner(&thread_id) {
            return false;
        }
        if let Some(previous) = slot.binding.take() {
            previous.tracker.revoke_owner();
        }
        slot.binding = Some(Binding {
            client,
            thread_id,
            tracker: owner.clone(),
            start_lock: Arc::new(AsyncMutex::new(())),
            operator_waiting: Arc::default(),
            operator_released: Arc::default(),
            selection_lock: Arc::new(AsyncMutex::new(())),
            config_reconcile,
            teardown_fenced: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        slot.candidate = None;
        slot.candidate_fences_binding = false;
        slot.candidate_notify.notify_waiters();
        true
    }

    /// True when the bound session still has a deferred launch-config reconciliation pending.
    pub(super) fn config_reconcile_pending(&self, session: &SessionId) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .and_then(|slot| slot.binding.as_ref())
            .is_some_and(Binding::config_reconcile_pending)
    }

    /// Whether `session` has a bound codex app-server client. O(1); no I/O.
    /// Used by `RoutingTurnExec` to decide the dispatch path before checking PTY.
    pub fn is_bound(&self, session: &SessionId) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|slot| slot.binding.is_some())
    }

    /// An in-memory Codex routing claim, not process liveness or idle proof.
    /// During setup/replacement it reserves the observation and interrupt paths
    /// even before a thread is published. No process or network I/O.
    pub fn claims_turn_observation(&self, session: &SessionId) -> bool {
        if self
            .sessions
            .lock()
            .unwrap()
            .get(session)
            .is_some_and(|slot| slot.binding.is_some() || slot.candidate.is_some())
        {
            return true;
        }
        self.live.lock().unwrap().contains_key(session)
    }

    /// Current Codex native thread bound to `session`, if the structured turn client is bound.
    pub fn bound_thread_id(&self, session: &SessionId) -> Option<String> {
        self.sessions.lock().unwrap().get(session).and_then(|slot| {
            slot.binding
                .as_ref()
                .map(|binding| binding.thread_id.clone())
        })
    }

    /// Acquire a non-blocking mode-switch teardown fence for a live headed Codex app-server
    /// runtime after positively verifying `VerifiedIdle`, settled starts, and zero active turns.
    ///
    /// Releases `start_lock` before returning so shared-server retirement (`interrupt_and_settle`)
    /// never deadlocks, while `teardown_fenced` rejects all new starts/steers until drop.
    pub fn try_acquire_idle_teardown_guard(
        &self,
        session: &SessionId,
    ) -> Result<CodexIdleTeardownGuard, String> {
        use std::sync::atomic::Ordering;

        if self.owned_process_alive(session) == Some(false) {
            return Err(format!(
                "headed Codex runtime {} is no longer alive",
                session.0
            ));
        }
        let binding = self
            .sessions
            .lock()
            .unwrap()
            .get(session)
            .and_then(|slot| slot.binding.clone())
            .ok_or_else(|| format!("live headed Codex runtime {} is not bound", session.0))?;
        let _start_guard = binding.start_lock.clone().try_lock_owned().map_err(|_| {
            "an active Codex turn or operator prompt holds the input lane; wait until the agent is idle"
                .to_string()
        })?;
        if !self.owns_binding(session, &binding.tracker)
            || binding.tracker.is_revoked()
            || self.owned_process_alive(session) == Some(false)
        {
            return Err("headed Codex binding changed before teardown admission".into());
        }
        if binding.is_teardown_fenced() {
            return Err(
                "a mode switch teardown is already in progress for this Codex runtime".into(),
            );
        }
        if binding.client.check_raw_start_settled().is_err()
            || binding.client.check_queued_start_settled().is_err()
        {
            return Err(
                "a Codex turn start is still settling; wait until the agent is idle".into(),
            );
        }
        if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
            return Err("an active Codex turn is in flight; wait until the agent is idle".into());
        }
        match binding.tracker.observe_turn(&binding.thread_id).state {
            nexus_contracts::TurnState::VerifiedIdle => {}
            nexus_contracts::TurnState::NativeOpen => {
                return Err(
                    "an active Codex turn is in flight; wait until the agent is idle".into(),
                );
            }
            nexus_contracts::TurnState::Unknown => {
                return Err(
                    "native Codex turn state is unknown; refusing mode switch without verified idle evidence"
                        .into(),
                );
            }
            nexus_contracts::TurnState::Unavailable => {
                return Err("native Codex turn state is unavailable; refusing mode switch".into());
            }
        }
        binding.teardown_fenced.store(true, Ordering::SeqCst);
        Ok(CodexIdleTeardownGuard {
            teardown_fenced: binding.teardown_fenced.clone(),
        })
    }

    /// Capture the current native binding for one shared session without revoking its tracker
    /// so explicit shared-session kill can interrupt and observe native terminal settlement.
    pub(super) fn capture_shared_binding(
        &self,
        session: &SessionId,
    ) -> Option<CapturedSharedBinding> {
        let map = self.sessions.lock().unwrap();
        let binding = map.get(session)?.binding.as_ref()?;
        Some(CapturedSharedBinding {
            client: Arc::clone(&binding.client),
            thread_id: binding.thread_id.clone(),
            tracker: binding.tracker.clone(),
            start_lock: binding.start_lock.clone(),
        })
    }

    /// Unbind `session` ONLY if its active binding still belongs to `captured` (never revoking
    /// a winning replacement successor).
    pub(super) fn unbind_captured(&self, session: &SessionId, captured: &CapturedSharedBinding) {
        let mut map = self.sessions.lock().unwrap();
        let matches = map
            .get(session)
            .and_then(|slot| slot.binding.as_ref())
            .is_some_and(|binding| captured.same_owner(&binding.tracker));
        if matches {
            if let Some(slot) = map.remove(session) {
                if let Some(binding) = slot.binding {
                    binding.tracker.revoke_owner();
                }
                if let Some(candidate) = slot.candidate {
                    candidate.revoke_owner();
                }
            }
        }
    }

    /// Remove the binding for `session` (called on kill/cleanup by `PtySupervisor`).
    pub fn unbind(&self, session: &SessionId) {
        if let Some(slot) = self.sessions.lock().unwrap().remove(session) {
            slot.candidate_notify.notify_waiters();
            if let Some(binding) = slot.binding {
                binding.tracker.revoke_owner();
            }
            if let Some(candidate) = slot.candidate {
                candidate.revoke_owner();
            }
        }
    }

    /// Mark `session`'s codex app-server alive WITHOUT a verifiable pid (adopted socket).
    /// Stamp-only marks never count for [`Self::is_app_server_live`] — they exist for
    /// bookkeeping/cleanup symmetry only.
    pub fn mark_live(&self, session: SessionId) {
        self.live.lock().unwrap().insert(session, None);
    }

    /// Mark `session`'s codex app-server alive, backed by the spawned root process pid.
    pub fn mark_live_with_pid(&self, session: SessionId, pid: u32) {
        self.live.lock().unwrap().insert(session, Some(pid));
    }

    /// Clear the app-server liveness mark (called on kill/cleanup).
    pub fn unmark_live(&self, session: &SessionId) {
        self.live.lock().unwrap().remove(session);
    }

    /// Whether `session`'s app-server PROCESS is verifiably alive (spawned by this daemon and
    /// its pid still runs), even if not yet turn-bound. A pre-thread headed codex is alive-but-
    /// idle here. Stamp-only marks (no pid) return false so a stale mark can never
    /// mask a dead agent session.
    pub fn is_app_server_live(&self, session: &SessionId) -> bool {
        if let Some(alive) = self.owned_process_alive(session) {
            return alive;
        }
        match self.live.lock().unwrap().get(session) {
            Some(Some(pid)) => os_pid_alive(*pid),
            Some(None) | None => false,
        }
    }

    /// Deliver a drained `NexusBatch` to the codex app-server thread via `turn/start`.
    /// The batch carries the recipient's envelope IDs. A native user-message item must carry
    /// those IDs for the delivery to settle.
    pub async fn inject_turn(&self, recipient: &SessionId, batch: &NexusBatch) -> PortResult<()> {
        self.inject_turn_inner(recipient, batch, None, TURN_COMPLETION_TIMEOUT)
            .await
            .map_err(ContractError::from)
    }

    async fn inject_turn_inner(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        accepted_event: Option<(Arc<dyn EventSink>, WsEvent)>,
        receipt_timeout: Duration,
    ) -> InjectResult<()> {
        let binding = self.client_for(recipient).map_err(InjectError::Contract)?;
        let Binding {
            client,
            thread_id,
            tracker,
            ..
        } = binding.clone();
        // Wait for a running turn without holding the start lane, then start under it.
        let _turn_start_guard = self
            .lock_idle_start(&binding, false)
            .await
            .map_err(|error| match error {
                PreStartError::Deferred(error) => InjectError::Deferred {
                    session: recipient.clone(),
                    reason: error.message,
                    retry_after_ms: None,
                },
                PreStartError::Contract(error) => InjectError::Contract(error),
            })?;
        client
            .check_raw_start_settled()
            .map_err(InjectError::Contract)?;
        let text = render_identified_input_for(batch, &recipient.0);
        let receipt_kind = InputReceiptKind::bus_from_envelope(&text);
        let tagged = receipt_kind.is_bus();
        let accepted_event = accepted_event.map(|(events, event)| {
            if tagged {
                tracker.queue_accepted_event_on_native_user_input_with_kind(
                    &thread_id,
                    events,
                    event,
                    &receipt_kind,
                    &text,
                )
            } else {
                tracker.queue_accepted_event(&thread_id, events, event)
            }
        });
        let accepted_echo = tracker.queue_accepted_user_input_echo_with_kind(
            &thread_id,
            text.clone(),
            receipt_kind.clone(),
        );
        let started = match client.turn_start_queued(&tracker, &thread_id, &text).await {
            Ok(turn_id) => turn_id,
            Err(e) => {
                if let Some(queued) = &accepted_event {
                    tracker.cancel_accepted_event(queued);
                }
                tracker.cancel_accepted_user_input_echo(&accepted_echo);
                if let Some(error) = classify_rpc_error(recipient, &e) {
                    return Err(error);
                }
                return Err(InjectError::Contract(ContractError {
                    code: -32004,
                    message: e.to_string(),
                }));
            }
        };
        let turn_id = started.native_turn_id;
        if let Some(turn_id) = turn_id.as_deref() {
            tracker.record_turn_start_acceptance(&thread_id, turn_id);
            tracker
                .bind_accepted_user_input_echo_for_queued(&accepted_echo, turn_id)
                .await;
        }
        if tagged {
            let outcome = match turn_id.as_deref() {
                Some(turn_id) => tracker
                    .wait_for_accepted_user_input_echo_with_kind(
                        &thread_id,
                        turn_id,
                        &receipt_kind,
                        &text,
                        receipt_timeout,
                    )
                    .await
                    .map_err(|error| error.to_string()),
                None => Err("Codex accepted turn/start without a native turn id".into()),
            };
            if let Err(reason) = outcome {
                if let Some(queued) = &accepted_event {
                    tracker.cancel_accepted_event(queued);
                }
                tracker.tombstone_cancelled_user_input_echo(
                    &accepted_echo,
                    turn_id.as_deref(),
                    &text,
                );
                if let Some(error) = turn_id
                    .as_deref()
                    .and_then(|turn| tracker.terminal_failure(&thread_id, turn))
                    .and_then(|failure| classify_turn_error(recipient, &failure.params))
                {
                    return Err(error);
                }
                return Err(InjectError::Contract(delivery_uncertain(reason)));
            }
            client
                .read_queued_configuration(&tracker, &thread_id, started.configured_readback)
                .await;
            return Ok(());
        }
        if let Some(queued) = &accepted_event {
            tracker
                .emit_accepted_event(queued, turn_id.as_deref())
                .await;
        }
        client
            .read_queued_configuration(&tracker, &thread_id, started.configured_readback)
            .await;
        let Some(turn_id) = turn_id else {
            // No native turn id: the start was accepted but no echo can be correlated.
            tracker.cancel_accepted_user_input_echo(&accepted_echo);
            return Ok(());
        };
        // Settle on Codex's exact userMessage echo of this input. Model progress (or a terminal
        // completion) for this turn is later in-context evidence and settles it too when the echo
        // is absent; a terminal failure before either is classified (provider limits).
        enum Receipt {
            Echo,
            Progress(Result<(), super::turn_completion::CodexTurnWaitError>),
        }
        let echo =
            tracker.wait_for_accepted_user_input_echo(&thread_id, &turn_id, &text, receipt_timeout);
        let progress = tracker.wait_for_delivery_receipt(&thread_id, &turn_id, receipt_timeout);
        tokio::pin!(echo, progress);
        let mut echo_pending = true;
        let receipt = loop {
            tokio::select! {
                biased;
                result = &mut echo, if echo_pending => match result {
                    Ok(()) => break Receipt::Echo,
                    // No echo is coming (the turn closed or the wait elapsed): settle on the
                    // turn's own terminal evidence, which the progress wait still holds.
                    Err(_) => echo_pending = false,
                },
                result = &mut progress => break Receipt::Progress(result),
            }
        };
        match receipt {
            Receipt::Echo | Receipt::Progress(Ok(())) => Ok(()),
            Receipt::Progress(Err(super::turn_completion::CodexTurnWaitError::Timeout {
                ..
            })) => Err(InjectError::CompletionTimeout {
                session: recipient.clone(),
                source: "codex_app_server_turn_completion".into(),
            }),
            Receipt::Progress(Err(error)) => {
                if let super::turn_completion::CodexTurnWaitError::Failed(failure) = &error {
                    if let Some(error) = classify_turn_error(recipient, &failure.params) {
                        return Err(error);
                    }
                }
                Err(InjectError::Contract(ContractError {
                    code: -32004,
                    message: error.to_string(),
                }))
            }
        }
    }

    /// Take the start lane once no Codex turn is running. Waits for a running turn's boundary
    /// without holding the lane, so a waiting operator prompt is never blocked behind it.
    async fn lock_idle_start(
        &self,
        binding: &Binding,
        operator: bool,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, PreStartError> {
        loop {
            // A turn can open after dispatch chose the idle route. Before claiming any native
            // input, give that bus delivery back to the existing queue rather than holding an
            // injecting row through a turn with stale configuration.
            if !operator
                && !binding.tracker.is_revoked()
                && !binding.is_teardown_fenced()
                && binding.config_reconcile_pending()
                && binding.tracker.active_turn_id(&binding.thread_id).is_some()
            {
                binding.ensure_config_ready().await?;
                continue;
            }
            self.wait_for_prior_turn_boundary(&binding.tracker, &binding.thread_id)
                .await?;
            let guard = binding.lock_start(operator).await;
            if binding.tracker.is_revoked() {
                return Err(binding_revoked().into());
            }
            if binding.is_teardown_fenced() {
                return Err(teardown_fenced_error().into());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_none() {
                binding.ensure_config_ready().await?;
                if binding.tracker.is_revoked() {
                    return Err(binding_revoked().into());
                }
                if binding.is_teardown_fenced() {
                    return Err(teardown_fenced_error().into());
                }
                if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                    drop(guard);
                    continue;
                }
                return Ok(guard);
            }
        }
    }

    /// Deliver a raw operator prompt directly to the codex app-server thread via `turn/start`.
    /// No `<nexus-batch>` envelope — this is a direct operator send (same semantics as
    /// `PtyTransport::prompt` on the PTY path). Unlike bus delivery, this returns once Codex
    /// accepts the turn; model progress and completion are reported asynchronously by the
    /// notification forwarder / observe lane. Returns `-32004` if session is not bound or Codex
    /// rejects the turn.
    pub async fn prompt(&self, recipient: &SessionId, text: String) -> PortResult<()> {
        let binding = self.client_for(recipient)?;
        let Binding {
            client,
            thread_id,
            tracker,
            ..
        } = binding.clone();
        let _turn_start_guard = self.lock_idle_start(&binding, true).await?;
        client.check_raw_start_settled()?;
        let accepted_echo = tracker.queue_accepted_user_input_echo(&thread_id, text.clone());
        let started = match client.turn_start_queued(&tracker, &thread_id, &text).await {
            Ok(turn_id) => turn_id,
            Err(e) => {
                tracker.cancel_accepted_user_input_echo(&accepted_echo);
                return Err(ContractError {
                    code: -32004,
                    message: e.to_string(),
                });
            }
        };
        if let Some(turn_id) = started.native_turn_id {
            tracker.record_turn_start_acceptance(&thread_id, &turn_id);
            tracker
                .bind_accepted_user_input_echo_for_queued(&accepted_echo, &turn_id)
                .await;
        }
        client
            .read_queued_configuration(&tracker, &thread_id, started.configured_readback)
            .await;
        Ok(())
    }

    /// Deliver a raw prompt and emit a caller-supplied user-input row at the accepted boundary.
    ///
    /// The accepted event and Codex userMessage echo marker are queued before `turn/start` because
    /// Codex can emit turn notifications before the JSON-RPC response reaches us. A running turn
    /// takes the input through `turn/steer` instead of a wait for its boundary; both settle on the
    /// exact userMessage echo.
    pub async fn prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<()> {
        self.prompt_observed_inner(recipient, text, events, accepted_event, false)
            .await
            .map(|_| ())
    }

    /// Lens prompt: operator-first start lane; a busy Codex takes it via `turn/steer` and it
    /// reports `native_queued` if Codex has not echoed it within the operator budget.
    pub async fn admit_operator_prompt(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        self.prompt_observed_inner(recipient, text, events, accepted_event, true)
            .await
    }

    async fn prompt_observed_inner(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
        operator: bool,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        let binding = self.client_for(recipient)?;
        loop {
            if binding.tracker.is_revoked() {
                return Err(binding_revoked());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                if binding.config_reconcile_pending() {
                    binding.ensure_config_ready().await?;
                    continue;
                }
                match self
                    .steer_until_echo(
                        &binding,
                        &text,
                        events.clone(),
                        accepted_event.clone(),
                        operator,
                    )
                    .await
                {
                    // The turn ended before the steer reached it: nothing was admitted; start.
                    Err(error) if error.code == nexus_contracts::codes::ACTIVE_TURN_REQUIRED => {}
                    other => return other,
                }
            }
            let guard = binding.lock_start(operator).await;
            if binding.tracker.is_revoked() {
                return Err(binding_revoked());
            }
            if binding.is_teardown_fenced() {
                return Err(teardown_fenced_error());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                drop(guard);
                continue;
            }
            binding.ensure_config_ready().await?;
            if binding.tracker.is_revoked() {
                return Err(binding_revoked());
            }
            if binding.is_teardown_fenced() {
                return Err(teardown_fenced_error());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                drop(guard);
                continue;
            }
            self.start_until_echo(
                &binding,
                &text,
                InputReceiptKind::exact_prompt(),
                events,
                accepted_event,
            )
            .await?;
            drop(guard);
            return Ok(nexus_contracts::OperatorPromptAdmission::Submitted);
        }
    }

    /// `turn/start` under the caller's start lane; settles on the exact userMessage echo.
    async fn start_until_echo(
        &self,
        binding: &Binding,
        text: &str,
        receipt_kind: InputReceiptKind,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<()> {
        let Binding {
            client,
            thread_id,
            tracker,
            ..
        } = binding;
        client.check_raw_start_settled()?;
        let queued_event = tracker.queue_accepted_event_on_native_user_input_with_kind(
            thread_id,
            events,
            accepted_event,
            &receipt_kind,
            text,
        );
        let accepted_echo = tracker.queue_accepted_user_input_echo_with_kind(
            thread_id,
            text.to_owned(),
            receipt_kind.clone(),
        );
        let mut acceptance_cleanup = PromptAcceptanceCleanup {
            tracker: tracker.clone(),
            accepted_event: queued_event.clone(),
            accepted_echo: accepted_echo.clone(),
            text: text.to_owned(),
            turn_id: None,
            armed: true,
        };
        let started = match client.turn_start_queued(tracker, thread_id, text).await {
            Ok(turn_id) => turn_id,
            Err(e) => {
                tracker.cancel_accepted_event(&queued_event);
                tracker.cancel_accepted_user_input_echo(&accepted_echo);
                return Err(ContractError {
                    code: -32004,
                    message: e.to_string(),
                });
            }
        };
        let Some(turn_id) = started.native_turn_id else {
            return Err(ContractError {
                code: -32004,
                message: "codex turn/start response missing native turn id".into(),
            });
        };
        acceptance_cleanup.turn_id = Some(turn_id.clone());
        tracker.record_turn_start_acceptance(thread_id, &turn_id);
        tracker
            .bind_accepted_user_input_echo_for_queued(&accepted_echo, &turn_id)
            .await;
        if let Err(error) = tracker
            .wait_for_accepted_user_input_echo_with_kind(
                thread_id,
                &turn_id,
                &receipt_kind,
                text,
                PROMPT_INPUT_RECEIPT_TIMEOUT,
            )
            .await
        {
            // turn/start was accepted: the input may be in context. Never replay it.
            return Err(delivery_uncertain(format!(
                "timed out waiting for codex native prompt context receipt: {error}"
            )));
        }
        client
            .read_queued_configuration(tracker, thread_id, started.configured_readback)
            .await;
        Ok(())
    }

    /// `turn/steer` into the running turn; settles on the exact userMessage echo. A Lens prompt
    /// whose echo is still owed after [`OPERATOR_STEER_ECHO_WAIT`] reports `native_queued`.
    async fn steer_until_echo(
        &self,
        binding: &Binding,
        text: &str,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
        operator: bool,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        let wait = if operator {
            OPERATOR_STEER_ECHO_WAIT
        } else {
            BUS_STEER_ECHO_WAIT
        };
        match self
            .steer_awaiting_echo(
                binding,
                text,
                InputReceiptKind::exact_prompt(),
                events.clone(),
                accepted_event,
                wait,
            )
            .await?
        {
            SteerEcho::Echoed => Ok(nexus_contracts::OperatorPromptAdmission::Submitted),
            SteerEcho::Owed(owed) if operator => {
                // Codex acknowledged its native pending input. Keep the owner and receipt
                // armed through final settlement, without publishing unknown as an error.
                tokio::spawn(async move {
                    if let Err(reason) = owed.settlement().await {
                        events.input_delivery_unknown(&reason).await;
                    }
                });
                Ok(nexus_contracts::OperatorPromptAdmission::NativeQueued)
            }
            SteerEcho::Owed(owed) => Err(delivery_uncertain(format!(
                "codex accepted turn/steer into {} but its userMessage echo is unavailable: {}",
                owed.turn_id, owed.timeout
            ))),
        }
    }

    /// `turn/steer` into the running turn, then up to `wait` for its exact userMessage echo.
    /// `Owed` means Codex accepted the steer (never replay it) and its echo has not arrived yet.
    async fn steer_awaiting_echo(
        &self,
        binding: &Binding,
        text: &str,
        receipt_kind: InputReceiptKind,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
        wait: Duration,
    ) -> PortResult<SteerEcho> {
        let Binding {
            client,
            thread_id,
            tracker,
            ..
        } = binding;
        let queued_event = tracker.queue_accepted_event_on_native_user_input_with_kind(
            thread_id,
            events,
            accepted_event,
            &receipt_kind,
            text,
        );
        let accepted_echo = tracker.queue_accepted_user_input_echo_with_kind(
            thread_id,
            text.to_owned(),
            receipt_kind.clone(),
        );
        let mut acceptance_cleanup = PromptAcceptanceCleanup {
            tracker: tracker.clone(),
            accepted_event: queued_event.clone(),
            accepted_echo: accepted_echo.clone(),
            text: text.to_owned(),
            turn_id: None,
            armed: true,
        };
        let decision = self
            .steer_active(client, tracker, thread_id, text)
            .await
            .map_err(|error| {
                tracker.cancel_accepted_event(&queued_event);
                tracker.cancel_accepted_user_input_echo(&accepted_echo);
                error
            })?;
        let Some(turn_id) = decision.turn_id else {
            return Ok(SteerEcho::Echoed);
        };
        acceptance_cleanup.turn_id = Some(turn_id.clone());
        tracker
            .bind_accepted_user_input_echo_for_queued(&accepted_echo, &turn_id)
            .await;
        match tracker
            .wait_for_accepted_user_input_echo_with_kind(
                thread_id,
                &turn_id,
                &receipt_kind,
                text,
                wait,
            )
            .await
        {
            Ok(()) => Ok(SteerEcho::Echoed),
            Err(timeout @ super::turn_completion::CodexTurnWaitError::Timeout { .. }) => {
                Ok(SteerEcho::Owed(OwedSteerEcho {
                    tracker: tracker.clone(),
                    thread_id: thread_id.clone(),
                    turn_id,
                    text: text.to_owned(),
                    receipt_kind,
                    cleanup: acceptance_cleanup,
                    timeout,
                }))
            }
            Err(error) => Err(delivery_uncertain(format!(
                "codex accepted turn/steer into {turn_id} but its userMessage echo is unavailable: {error}"
            ))),
        }
    }

    /// Bus input while Codex may be busy (dispatch's native-queue path). A running turn takes it
    /// through `turn/steer` at once, never a wait for the turn boundary. Settled at its exact
    /// userMessage echo: inline when Codex echoes it within [`BUS_STEER_ECHO_PROMPT_WAIT`],
    /// otherwise `NativeQueued` with a settlement on that later echo (outcome unknown if the turn
    /// closes without it or the binding is revoked; never replayed). An idle Codex starts a turn
    /// on the start lane, behind waiting operator prompts. If launch config is still stale,
    /// return a pre-entry deferral so the dispatcher holds the same inbox row until the boundary.
    pub async fn queue_prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::BusPromptAdmission> {
        let binding = self.client_for(recipient)?;
        let receipt_kind = InputReceiptKind::bus_from_envelope(&text);
        loop {
            if binding.tracker.is_revoked() {
                return Err(binding_revoked());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                if binding.config_reconcile_pending() {
                    binding
                        .ensure_config_ready()
                        .await
                        .map_err(PreStartError::into_bus_queue_error)?;
                    continue;
                }
                match self
                    .steer_awaiting_echo(
                        &binding,
                        &text,
                        receipt_kind.clone(),
                        events.clone(),
                        accepted_event.clone(),
                        BUS_STEER_ECHO_PROMPT_WAIT,
                    )
                    .await
                {
                    Ok(SteerEcho::Echoed) => {
                        return Ok(nexus_contracts::BusPromptAdmission::Submitted)
                    }
                    Ok(SteerEcho::Owed(owed)) => {
                        return Ok(nexus_contracts::BusPromptAdmission::NativeQueued(
                            owed.settlement(),
                        ))
                    }
                    // The turn ended before the steer reached it: nothing was admitted; start.
                    Err(error) if error.code == nexus_contracts::codes::ACTIVE_TURN_REQUIRED => {}
                    Err(error) => return Err(error),
                }
            }
            let guard = binding.lock_start(false).await;
            if binding.tracker.is_revoked() {
                return Err(binding_revoked());
            }
            if binding.is_teardown_fenced() {
                return Err(teardown_fenced_error());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                drop(guard);
                continue;
            }
            binding
                .ensure_config_ready()
                .await
                .map_err(PreStartError::into_bus_queue_error)?;
            if binding.tracker.is_revoked() {
                return Err(binding_revoked());
            }
            if binding.is_teardown_fenced() {
                return Err(teardown_fenced_error());
            }
            if binding.tracker.active_turn_id(&binding.thread_id).is_some() {
                drop(guard);
                continue;
            }
            self.start_until_echo(
                &binding,
                &text,
                receipt_kind.clone(),
                events,
                accepted_event,
            )
            .await?;
            drop(guard);
            return Ok(nexus_contracts::BusPromptAdmission::Submitted);
        }
    }

    /// Explicitly steer the active regular Codex turn.
    ///
    /// The native turn id comes only from app-server responses/notifications. If no turn is active
    /// or the tracked turn ends before the request arrives, the steer is rejected; Nexus never
    /// converts the frontend's steer choice into `turn/start`. An expected-id mismatch refreshes
    /// from Codex and retries once because it remains the same active-turn operation.
    pub async fn steer_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<SteerResponse> {
        let binding = self.client_for(recipient)?;
        if binding.config_reconcile_pending() {
            return Err(config_reconcile_pending_error());
        }
        let Binding {
            client,
            thread_id,
            tracker,
            ..
        } = binding;
        let queued_event = tracker.queue_accepted_event_on_native_user_input(
            &thread_id,
            events,
            accepted_event,
            &text,
        );
        let accepted_echo = tracker.queue_accepted_user_input_echo(&thread_id, text.clone());
        let mut acceptance_cleanup = PromptAcceptanceCleanup {
            tracker: tracker.clone(),
            accepted_event: queued_event.clone(),
            accepted_echo: accepted_echo.clone(),
            text: text.clone(),
            turn_id: None,
            armed: true,
        };

        let decision = self
            .steer_active(&client, &tracker, &thread_id, &text)
            .await
            .map_err(|error| {
                tracker.cancel_accepted_event(&queued_event);
                tracker.cancel_accepted_user_input_echo(&accepted_echo);
                error
            })?;

        if let Some(turn_id) = decision.turn_id.as_deref() {
            acceptance_cleanup.turn_id = Some(turn_id.to_owned());
            tracker
                .bind_accepted_user_input_echo_for_queued(&accepted_echo, turn_id)
                .await;
            tracker
                .wait_for_accepted_user_input_echo(
                    &thread_id,
                    turn_id,
                    &text,
                    TURN_COMPLETION_TIMEOUT,
                )
                .await
                .map_err(|error| ContractError {
                    code: -32004,
                    message: format!("codex native steer context receipt unavailable: {error}"),
                })?;
        }
        Ok(SteerResponse {
            session_id: None,
            accepted: true,
            delivery: decision.delivery,
            turn_id: decision.turn_id,
        })
    }

    async fn steer_active(
        &self,
        client: &CodexAppServerClient,
        tracker: &CodexTurnTracker,
        thread_id: &str,
        text: &str,
    ) -> PortResult<SteerDecision> {
        let Some(mut expected_turn_id) = tracker.active_turn_id(thread_id) else {
            return Err(active_turn_required());
        };
        let mut retried_mismatch = false;
        loop {
            let before = tracker.native_revision();
            match client
                .turn_steer_id(thread_id, &expected_turn_id, text)
                .await
            {
                Ok(turn_id) => {
                    tracker.apply_steer_response(thread_id, Some(&turn_id), before);
                    return Ok(SteerDecision {
                        delivery: SteerDelivery::Steered,
                        turn_id: Some(turn_id),
                    });
                }
                Err(error) => match active_turn_steer_race(&error) {
                    Some(ActiveTurnSteerRace::Missing) => {
                        tracker.apply_steer_response(thread_id, None, before);
                        return Err(active_turn_required());
                    }
                    Some(ActiveTurnSteerRace::ExpectedTurnMismatch { actual_turn_id })
                        if !retried_mismatch && actual_turn_id != expected_turn_id =>
                    {
                        tracker.apply_steer_response(thread_id, Some(&actual_turn_id), before);
                        expected_turn_id = tracker
                            .active_turn_id(thread_id)
                            .ok_or_else(active_turn_required)?;
                        retried_mismatch = true;
                    }
                    _ => {
                        return Err(ContractError {
                            code: -32004,
                            message: error.to_string(),
                        });
                    }
                },
            }
        }
    }

    /// Native context compaction via the app-server: `thread/compact/start` on the bound
    /// thread — the REAL operation behind the TUI's `/compact` (text-injecting "/compact"
    /// through `turn/start` just hands the model a literal chat message). Completion is
    /// signalled by the `thread/compacted` notification on the forwarded stream.
    pub async fn compact(&self, recipient: &SessionId) -> PortResult<()> {
        let binding = self.client_for(recipient)?;
        if binding.config_reconcile_pending() {
            return Err(config_reconcile_pending_error());
        }
        let Binding {
            client, thread_id, ..
        } = binding;
        client
            .thread_compact_start(&thread_id)
            .await
            .map_err(|e| ContractError {
                code: -32004,
                message: e.to_string(),
            })?;
        Ok(())
    }

    /// Non-destructively fork the bound Codex thread via `thread/fork` (T-529).
    ///
    /// Fails closed if the session has no current bound app-server thread or if the Codex
    /// app-server rejects `thread/fork`.
    pub async fn thread_fork(
        &self,
        recipient: &SessionId,
        last_turn_id: Option<&str>,
    ) -> PortResult<String> {
        let owner = self.capture_viewer_readiness(recipient)?;
        owner.ensure_current()?;
        owner
            .binding
            .client
            .thread_fork(owner.thread_id(), last_turn_id)
            .await
            .map_err(|e| ContractError {
                code: -32004,
                message: format!("codex app-server thread/fork failed: {e}"),
            })
    }

    /// Interrupt the currently active native Codex turn for a bound session.
    pub async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
        let Binding {
            client,
            thread_id,
            tracker,
            ..
        } = self.client_for(recipient)?;
        let turn_id = tracker
            .active_turn_id(&thread_id)
            .ok_or_else(|| ContractError {
                code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
                message: "no active turn to interrupt".into(),
            })?;
        let observation = tracker.observe_turn(&thread_id);
        let observation_owner = observation.stamp.as_ref().map(|stamp| stamp.owner.as_str());
        tracing::info!(
            phase = "stop.codex_interrupt_sent",
            boundary = "enqueue",
            at_ms = nexus_common::now(),
            session_id = %recipient,
            observation_owner = observation_owner.unwrap_or("unavailable"),
            native_thread_id = %thread_id,
            native_turn_id = %turn_id,
            "Codex native interrupt requested; terminal evidence still required"
        );
        let result = client
            .turn_interrupt(&thread_id, &turn_id)
            .await
            .map_err(|error| ContractError {
                code: -32004,
                message: error.to_string(),
            });
        tracing::info!(
            phase = "stop.codex_interrupt_sent",
            boundary = "rpc_response",
            at_ms = nexus_common::now(),
            session_id = %recipient,
            observation_owner = observation_owner.unwrap_or("unavailable"),
            native_thread_id = %thread_id,
            native_turn_id = %turn_id,
            acknowledged = result.is_ok(),
            "Codex interrupt RPC returned; acknowledgement is not terminal evidence"
        );
        result
    }

    /// Probe liveness for the heartbeat keeper.
    /// `Some(true)` only if the Codex turn client is bound to the actual agent session. A live
    /// app-server process without a bound Codex session is not agent liveness.
    pub fn is_harness_alive(&self, recipient: &SessionId) -> Option<bool> {
        if self.owned_process_alive(recipient) == Some(false) {
            return Some(false);
        }
        self.is_bound(recipient).then_some(true)
    }

    /// Positive prompt/queue readiness for a Codex app-server session (T-1864).
    ///
    /// Requires a usable bound JSON-RPC channel (open, not teardown-fenced, not revoked, not
    /// blocked on launch-config reconciliation, and owned process not dead). A live PID without a
    /// bound channel returns [`nexus_contracts::PromptReadiness::Unknown`] so `AlreadyLive`,
    /// same-mode resume, and `agents doctor` never report false readiness or cycle a healthy owner.
    pub fn check_prompt_readiness(
        &self,
        recipient: &SessionId,
    ) -> nexus_contracts::PromptReadiness {
        if self.owned_process_alive(recipient) == Some(false) {
            return nexus_contracts::PromptReadiness::NotReady("app_server_dead".into());
        }
        let binding_state = {
            let map = self.sessions.lock().unwrap();
            map.get(recipient).and_then(|slot| {
                let binding = slot.binding.as_ref()?;
                if binding.is_teardown_fenced() {
                    Some(nexus_contracts::PromptReadiness::NotReady(
                        "app_server_teardown_fenced".into(),
                    ))
                } else if binding.tracker.is_revoked() {
                    Some(nexus_contracts::PromptReadiness::NotReady(
                        "app_server_binding_revoked".into(),
                    ))
                } else if slot.candidate.is_some()
                    && (slot.candidate_fences_binding || binding.config_reconcile_pending())
                {
                    Some(nexus_contracts::PromptReadiness::NotReady(
                        "app_server_reconcile_pending".into(),
                    ))
                } else if binding.client.is_closed() {
                    Some(nexus_contracts::PromptReadiness::NotReady(
                        "app_server_channel_closed".into(),
                    ))
                } else {
                    Some(nexus_contracts::PromptReadiness::Ready)
                }
            })
        };
        if let Some(readiness) = binding_state {
            return readiness;
        }
        if self.is_app_server_live(recipient) {
            nexus_contracts::PromptReadiness::Unknown("app_server_pid_only_unbound".into())
        } else {
            nexus_contracts::PromptReadiness::NotReady("app_server_not_bound".into())
        }
    }

    /// Bound sessions whose native Codex thread currently has an active turn.
    ///
    /// The daemon's durable `harness.prompt` scheduler uses this to preserve the visible Queue
    /// boundary. Explicit steer requests bypass that prompt queue through their own command lane
    /// and still use the same native turn id as authority.
    pub fn active_turn_sessions(&self) -> Vec<SessionId> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(session, slot)| {
                let binding = slot.binding.as_ref()?;
                binding
                    .tracker
                    .active_turn_id(&binding.thread_id)
                    .is_some()
                    .then(|| session.clone())
            })
            .collect()
    }

    // -- Internal helpers --

    async fn wait_for_prior_turn_boundary(
        &self,
        tracker: &CodexTurnTracker,
        thread_id: &str,
    ) -> PortResult<()> {
        if tracker.is_revoked() {
            return Err(binding_revoked());
        }
        while let Some(turn_id) = tracker.active_turn_id(thread_id) {
            let result = tokio::select! {
                result = tracker.wait_for_completion(thread_id, &turn_id, TURN_COMPLETION_TIMEOUT) => result,
                _ = tracker.revoked() => return Err(binding_revoked()),
            };
            match result {
                Ok(()) | Err(super::turn_completion::CodexTurnWaitError::Failed(_)) => {}
                Err(error) => {
                    return Err(ContractError {
                        code: -32004,
                        message: format!(
                        "failed waiting for prior Codex turn boundary before turn/start: {error}"
                    ),
                    })
                }
            }
        }
        Ok(())
    }

    fn client_for(&self, recipient: &SessionId) -> PortResult<Binding> {
        let map = self.sessions.lock().unwrap();
        let slot = map.get(recipient).ok_or_else(|| ContractError {
            code: -32004,
            message: format!(
                "no codex app-server client bound for session {}",
                recipient.0
            ),
        })?;
        let binding = slot.binding.clone().ok_or_else(|| ContractError {
            code: -32004,
            message: format!(
                "no codex app-server client bound for session {}",
                recipient.0
            ),
        })?;
        if binding.is_teardown_fenced() {
            return Err(teardown_fenced_error());
        }
        if slot.candidate.is_some()
            && (slot.candidate_fences_binding || binding.config_reconcile_pending())
        {
            return Err(ContractError {
                code: -32004,
                message: "codex session binding is being replaced while launch-config reconciliation is pending; refusing dispatch on stale binding".into(),
            });
        }
        let mismatched_boot_owner = CODEX_BOOT_OWNER
            .try_with(|(transport, session, owner)| {
                session != recipient
                    || !Arc::ptr_eq(&transport.sessions, &self.sessions)
                    || !owner.same_owner(&binding.tracker)
                    || owner.is_revoked()
            })
            .unwrap_or(false);
        if mismatched_boot_owner {
            return Err(binding_revoked());
        }
        Ok(binding)
    }
}

#[async_trait]
impl AgentTurnExecutionPort for CodexAppServerTransport {
    async fn inject_turn(&self, recipient: &SessionId, batch: &NexusBatch) -> PortResult<()> {
        CodexAppServerTransport::inject_turn(self, recipient, batch).await
    }

    async fn inject_turn_observed(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> InjectResult<()> {
        self.inject_turn_inner(
            recipient,
            batch,
            Some((events, accepted_event)),
            TURN_COMPLETION_TIMEOUT,
        )
        .await
    }

    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        Err(ContractError {
            code: -32601,
            message: "codex app-server transport only injects into already-launched sessions"
                .into(),
        })
    }

    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        Err(ContractError {
            code: -32601,
            message: "codex app-server transport cleanup is owned by CodexBridge".into(),
        })
    }

    async fn prompt(&self, recipient: &SessionId, text: String) -> PortResult<()> {
        CodexAppServerTransport::prompt(self, recipient, text).await
    }

    async fn prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<()> {
        CodexAppServerTransport::prompt_observed(self, recipient, text, events, accepted_event)
            .await
    }

    async fn steer_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<SteerResponse> {
        CodexAppServerTransport::steer_observed(self, recipient, text, events, accepted_event).await
    }

    async fn queue_prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::BusPromptAdmission> {
        CodexAppServerTransport::queue_prompt_observed(
            self,
            recipient,
            text,
            events,
            accepted_event,
        )
        .await
    }

    async fn admit_operator_prompt(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        CodexAppServerTransport::admit_operator_prompt(
            self,
            recipient,
            text,
            events,
            accepted_event,
        )
        .await
    }

    /// A running Codex turn takes new input through `turn/steer` (settled on its echo), so
    /// prompts and interrupt-timed bus input need not wait for its boundary.
    fn busy_input_behavior(&self, recipient: &SessionId) -> nexus_contracts::BusyInputBehavior {
        if self.is_bound(recipient) {
            nexus_contracts::BusyInputBehavior::NativeSteer
        } else {
            nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
        }
    }

    fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.busy_input_behavior(recipient) == nexus_contracts::BusyInputBehavior::NativeSteer
    }

    async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
        CodexAppServerTransport::interrupt_active_turn(self, recipient).await
    }

    fn steer_capability(&self, recipient: &SessionId) -> SteerCapability {
        if self.is_bound(recipient) {
            SteerCapability::NativeSteer
        } else {
            SteerCapability::None
        }
    }

    fn observe_turn(&self, recipient: &SessionId) -> nexus_contracts::TurnObservation {
        let sessions = self.sessions.lock().unwrap();
        match sessions
            .get(recipient)
            .and_then(|slot| slot.binding.as_ref())
        {
            Some(binding) => nexus_contracts::TurnObservation {
                steer_capability: SteerCapability::NativeSteer,
                ..binding.tracker.observe_turn(&binding.thread_id)
            },
            None => nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::Unavailable,
                ..Default::default()
            },
        }
    }

    async fn compact(&self, recipient: &SessionId) -> PortResult<()> {
        CodexAppServerTransport::compact(self, recipient).await
    }

    fn is_harness_alive(&self, recipient: &SessionId) -> Option<bool> {
        CodexAppServerTransport::is_harness_alive(self, recipient)
    }

    fn check_prompt_readiness(&self, recipient: &SessionId) -> nexus_contracts::PromptReadiness {
        CodexAppServerTransport::check_prompt_readiness(self, recipient)
    }

    fn active_turn_sessions(&self) -> Vec<SessionId> {
        CodexAppServerTransport::active_turn_sessions(self)
    }

    async fn wait_for_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        let Binding {
            thread_id, tracker, ..
        } = self.client_for(recipient)?;
        let Some(turn_id) = tracker.active_turn_id(&thread_id) else {
            return Ok(());
        };
        match tracker
            .wait_for_completion(&thread_id, &turn_id, TURN_COMPLETION_TIMEOUT)
            .await
        {
            Ok(()) | Err(super::turn_completion::CodexTurnWaitError::Failed(_)) => Ok(()),
            Err(error) => Err(ContractError {
                code: -32004,
                message: format!("failed waiting for active Codex turn boundary: {error}"),
            }),
        }
    }
}

struct SteerDecision {
    delivery: SteerDelivery,
    turn_id: Option<String>,
}

/// A `turn/steer` Codex accepted, and whether its exact userMessage echo has arrived yet.
enum SteerEcho {
    Echoed,
    Owed(OwedSteerEcho),
}

/// A steered input Codex accepted whose echo is still owed. Dropping it (armed) cancels the
/// queued accepted event and tombstones the echo marker, as a failed wait does.
struct OwedSteerEcho {
    tracker: CodexTurnTracker,
    thread_id: String,
    turn_id: String,
    text: String,
    receipt_kind: InputReceiptKind,
    cleanup: PromptAcceptanceCleanup,
    timeout: super::turn_completion::CodexTurnWaitError,
}

impl OwedSteerEcho {
    /// Resolves at the exact echo (the accepted event publishes then), or with outcome unknown
    /// when the turn closes without it, the binding is revoked, or [`BUS_STEER_ECHO_WAIT`]
    /// passes. Never replays the input.
    fn settlement(self) -> nexus_contracts::NativeQueueSettlement {
        Box::pin(async move {
            let Self {
                tracker,
                thread_id,
                turn_id,
                text,
                receipt_kind,
                cleanup,
                ..
            } = self;
            let result = tokio::select! {
                result = tracker.wait_for_accepted_user_input_echo_with_kind(
                    &thread_id,
                    &turn_id,
                    &receipt_kind,
                    &text,
                    BUS_STEER_ECHO_WAIT,
                ) => result.map_err(|error| format!(
                    "{DELIVERY_UNCERTAIN_PREFIX} codex accepted turn/steer into {turn_id} but its userMessage echo is unavailable: {error}"
                )),
                () = tracker.revoked() => Err(format!(
                    "{DELIVERY_UNCERTAIN_PREFIX} codex binding was revoked while turn/steer into {turn_id} awaited its userMessage echo; delivery outcome unknown"
                )),
            };
            drop(cleanup);
            result
        })
    }
}

fn active_turn_required() -> ContractError {
    ContractError {
        code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
        message: "no active turn to steer".into(),
    }
}

fn binding_revoked() -> ContractError {
    ContractError {
        code: -32004,
        message: "captured Codex binding was revoked before local admission".into(),
    }
}

enum ActiveTurnSteerRace {
    Missing,
    ExpectedTurnMismatch { actual_turn_id: String },
}

fn active_turn_steer_race(error: &CodexRpcError) -> Option<ActiveTurnSteerRace> {
    let CodexRpcError::Rpc { message, .. } = error else {
        return None;
    };
    if message == "no active turn to steer" {
        return Some(ActiveTurnSteerRace::Missing);
    }
    let actual_turn_id = message
        .strip_prefix("expected active turn id `")?
        .split_once("` but found `")?
        .1
        .strip_suffix('`')?
        .to_string();
    Some(ActiveTurnSteerRace::ExpectedTurnMismatch { actual_turn_id })
}

// =============================================================================
// Tests
// =============================================================================

/// Shared test helpers for in-process fake WebSocket-over-Unix-socket codex server.
/// Exported as `pub(crate)` so `routing_turn_exec` tests can reuse without duplication.
#[cfg(all(test, unix))]
pub(crate) mod test_support {
    use futures::SinkExt;
    use futures::StreamExt;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use tokio::net::UnixListener;
    use tokio_tungstenite::accept_async_with_config;
    use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
    use tokio_tungstenite::tungstenite::Message;

    /// Recorded JSON-RPC frames from the server's perspective.
    pub(crate) type RecordedCalls = Arc<Mutex<Vec<serde_json::Value>>>;

    /// Unique temp socket path scoped to this test run.
    pub(crate) fn sock_path(prefix: &str, tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "nexus-{}-test-{}-{}.sock",
            prefix,
            std::process::id(),
            tag
        ))
    }

    /// Spawn an in-process WS-over-Unix-socket fake codex server that:
    ///   1. Handles the `initialize` handshake (returns protocolVersion / serverInfo / capabilities).
    ///   2. Treats `initialized` as a no-op notification.
    ///   3. Records every subsequent request into `calls` and replies `{result: null}`.
    ///
    /// Returns the socket path and the shared `calls` recorder.
    pub(crate) async fn spawn_fake_server(prefix: &str, tag: &str) -> (PathBuf, RecordedCalls) {
        let path = sock_path(prefix, tag);
        let _ = std::fs::remove_file(&path);
        let calls: RecordedCalls = Arc::new(Mutex::new(Vec::new()));
        let calls_clone = calls.clone();
        let listener = UnixListener::bind(&path).expect("bind fake server socket");
        tokio::spawn(async move {
            // Accept multiple connections so tests can bind >1 client.
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let calls_inner = calls_clone.clone();
                let ws_config = WebSocketConfig {
                    max_frame_size: Some(128 << 20),
                    max_message_size: Some(128 << 20),
                    ..WebSocketConfig::default()
                };
                let ws = match accept_async_with_config(stream, Some(ws_config)).await {
                    Ok(ws) => ws,
                    Err(_) => continue,
                };
                tokio::spawn(handle_connection(ws, calls_inner));
            }
        });
        (path, calls)
    }

    pub(crate) async fn handle_connection(
        mut ws: tokio_tungstenite::WebSocketStream<tokio::net::UnixStream>,
        calls: RecordedCalls,
    ) {
        use serde_json::json;
        while let Some(Ok(msg)) = ws.next().await {
            let text = match msg {
                Message::Text(t) => t,
                Message::Close(_) => break,
                _ => continue,
            };
            let v: serde_json::Value = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let Some(id) = v.get("id").cloned() else {
                // Notification (no id) — just record it.
                calls.lock().unwrap().push(v);
                continue;
            };
            let method = v.get("method").and_then(|m| m.as_str()).unwrap_or("");

            let result = if method == "initialize" {
                json!({
                    "protocolVersion": "0.1.0",
                    "serverInfo": {"name": "fake", "version": "0.1.0"},
                    "capabilities": {}
                })
            } else {
                // Record all non-handshake requests.
                calls.lock().unwrap().push(v.clone());
                serde_json::Value::Null
            };

            let reply = json!({"jsonrpc": "2.0", "id": id, "result": result});
            if ws
                .send(Message::Text(serde_json::to_string(&reply).unwrap().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    }
}

#[cfg(all(test, unix))]
#[path = "../../tests/unit/app_server_transport.rs"]
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/app_server_model_switch.rs"]
mod model_switch_tests;
