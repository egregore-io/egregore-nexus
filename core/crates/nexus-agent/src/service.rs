//! The `Agent` service — the [`AgentTurnExecutionPort`] implementation (backend spec §2.3, §5, §6,
//! §11). It owns the [`AdapterRegistry`] + per-session adapter bindings, injects a drained
//! [`NexusBatch`] as a single turn (wrapping bus traffic in `<nexus-batch>`, delivering the core
//! user's plain DM unwrapped), relays the reply as ordered `agent.update` events, and surfaces an
//! adapter init failure as `agent.status=errored` while retaining the session for retry.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use nexus_common::{render_injected_turn_for, RuntimeProcessIds};
use nexus_contracts::model_report::ModelObservationSink;
use nexus_contracts::{
    AgentTurnExecutionPort, AgentUpdateKind, BusTurnCompletionObserver, BusTurnOutcome,
    BusTurnToken, CompletedBusTurn, ContractError, EventSink, IdentityPort, InjectError,
    InjectResult, NexusBatch, Presence, RemoveRequest, RemoveResponse, SessionId, SpawnRequest,
    SpawnResponse, SteerCapability, SteerDelivery, SteerResponse, WsEvent,
};

use crate::active_turns::{ActiveTurnGuard, ActiveTurnTracker};
use crate::adapter::engine::LaunchCtx;
use crate::adapter::primary_observation::{AcpPrimaryObservation, SessionBinding};
use crate::adapter::{
    Adapter, ProjectionCommand, SessionAcceptanceScope, SessionHandoffCommit, StreamEvent,
    TurnTerminalOutcome,
};
use crate::error::AgentError;
use crate::registry::{AdapterRegistry, PreparedAdapterFactory};

#[path = "initial_launch.rs"]
mod initial_launch;
pub use initial_launch::*;

/// Per-session FIFO projection chain. Reserving a slot is synchronous and nonblocking, so turn
/// projection order is locked in deterministically before any projection task gets its first poll.
#[derive(Default)]
struct ProjectionTail {
    tail: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

struct ProjectionSlotGuard {
    prev: Option<tokio::sync::oneshot::Receiver<()>>,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl ProjectionSlotGuard {
    /// Wait for the preceding projection slot to complete. Uses `as_mut()` so if this future is
    /// cancelled/aborted mid-wait, `self.prev` remains `Some(...)` for `Drop` to bridge.
    async fn wait_for_predecessor(&mut self) {
        if let Some(prev) = self.prev.as_mut() {
            let _ = prev.await;
            self.prev = None;
        }
    }
}

impl Drop for ProjectionSlotGuard {
    fn drop(&mut self) {
        let Some(done) = self.done.take() else {
            return;
        };
        match self.prev.take() {
            None => {
                let _ = done.send(());
            }
            Some(mut prev) => match prev.try_recv() {
                Ok(()) | Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                    let _ = done.send(());
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                    // Middle owner dropped/aborted/panicked before its predecessor finished:
                    // preserve transitive FIFO by bridging `prev -> done` so successors neither
                    // overtake unfinished earlier work nor strand forever.
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        handle.spawn(async move {
                            let _ = prev.await;
                            let _ = done.send(());
                        });
                    } else {
                        let _ = done.send(());
                    }
                }
            },
        }
    }
}

impl ProjectionTail {
    fn reserve(&self) -> ProjectionSlotGuard {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let prev = self.tail.lock().unwrap().replace(rx);
        ProjectionSlotGuard {
            prev,
            done: Some(tx),
        }
    }
}

/// Captured successful adapter open. Native ownership is checked separately from durable liveness.
pub struct OpenedSession {
    session: SessionId,
    native_root: Option<String>,
    process_ids: Option<RuntimeProcessIds>,
    binding: Arc<SessionBinding>,
}

impl std::fmt::Debug for OpenedSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OpenedSession { .. }")
    }
}

impl OpenedSession {
    pub fn session_id(&self) -> &SessionId {
        &self.session
    }
    pub fn native_root(&self) -> Option<&str> {
        self.native_root.as_deref()
    }
    pub fn process_ids(&self) -> Option<RuntimeProcessIds> {
        self.process_ids
    }
}

/// Captured in-memory incarnation before an awaited identity commit.
/// It authorizes only compare-and-insert, never a durable identity mutation.
pub struct SessionPublicationFence {
    session: SessionId,
    binding: Option<Arc<SessionBinding>>,
}

/// Exclusive turn-lock guard proving a live ACP session was positively verified idle on its
/// exact current binding and preventing any new turn from entering until destructive teardown
/// completes.
pub struct AcpIdleTeardownGuard {
    _turn_guard: Box<dyn std::any::Any + Send + Sync>,
    _binding: Arc<SessionBinding>,
}

/// Controls whether a failed ACP `session/resume` / `session/load` may fall back
/// to `session/new` on the same connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcpResumeFallback {
    /// Automatic/legacy wake behavior: may open a fresh session if no configured-model
    /// restore hint prohibits it.
    AllowFreshSession,
    /// Positive evidence that this launch never started a conversation. The old
    /// provisional native id is replaced only on successful identity publication.
    OpenEmptyConversation,
    /// Explicit operator resume (e.g. `nexus resume`): fail closed on any
    /// `adapter.resume(key)` error instead of silently opening a fresh session and
    /// overwriting stored conversation history.
    RefuseFreshSession,
}

/// Native-open failure evidence from the exact unpublished adapter owned by this service.
/// Absence is certified only after cleanup completed and that adapter reports no living owner.
#[derive(Debug)]
pub struct AcpOpenFailure {
    pub error: ContractError,
    pub native_owner_absent: bool,
}

/// Owned ACP adapter opened outside the lifecycle gate and not yet published in `Agent::sessions`.
pub struct UnpublishedAcpSession {
    session: SessionId,
    name: String,
    project: String,
    adapter: Arc<dyn Adapter>,
    native_root: Option<String>,
    process_ids: Option<RuntimeProcessIds>,
    used_fresh_fallback: bool,
    pending: PendingObservation,
}

impl UnpublishedAcpSession {
    /// True only after this adapter's no-hint resume failed and session/new succeeded.
    pub fn used_fresh_fallback(&self) -> bool {
        self.used_fresh_fallback
    }
    pub fn session_id(&self) -> &SessionId {
        &self.session
    }
    pub fn native_root(&self) -> Option<&str> {
        self.native_root.as_deref()
    }

    pub fn process_ids(&self) -> Option<RuntimeProcessIds> {
        self.process_ids
    }

    pub async fn dispose_loser(mut self) {
        self.pending.revoke();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.adapter.kill()).await;
    }
}

/// Armed before the returned open future can be polled or dropped. This closes only reporting;
/// it does not roll back a bound adapter, kill a native process, or settle durable model writes.
struct PendingObservation(Option<Arc<dyn ModelObservationSink>>);

impl PendingObservation {
    fn revoke(&mut self) {
        if let Some(sink) = self.0.take() {
            sink.revoke();
        }
    }
}

impl Drop for PendingObservation {
    fn drop(&mut self) {
        self.revoke();
    }
}

fn update_unsolicited_open_tools(
    open_tools: &mut std::collections::HashSet<String>,
    ev: &crate::adapter::StreamEvent,
) {
    if ev.kind != AgentUpdateKind::ToolCall {
        return;
    }
    let Some(call_id) = ev
        .data
        .get("toolCallId")
        .or_else(|| ev.data.get("tool_call_id"))
        .or_else(|| ev.data.get("id"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    let status = ev
        .data
        .get("status")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase());
    let terminal = matches!(
        status.as_deref(),
        Some("completed" | "done" | "succeeded" | "success" | "ok" | "error" | "failed" | "stopped" | "cancelled" | "canceled" | "rejected")
    );
    if terminal {
        open_tools.remove(call_id);
    } else {
        open_tools.insert(call_id.to_string());
    }
}

/// Persistent per-session relay for unsolicited ACP `session/update` notifications arriving
/// outside an active `session/prompt` turn (e.g. background task completions or reminders).
///
/// Never cuts a turn on silence: a turn stays open in live WAL while streaming or waiting on a
/// slow tool, seals as `completed` on an explicit program signal (`ProgramEnd` / `UsageUpdate`),
/// or seals as `incomplete` right before the next prompt (`SealBeforePrompt`) or session close.
/// Late trailing pieces from a just-cancelled prompt (`lateAfterEnd`) are forwarded as-is without
/// opening a new self-started turn.
fn spawn_unsolicited_acp_relay(
    session_id: SessionId,
    events: Arc<dyn EventSink>,
    projection_tail: Arc<ProjectionTail>,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<crate::adapter::UnsolicitedRelayItem>,
) {
    tokio::spawn(async move {
        let mut active_slot: Option<ProjectionSlotGuard> = None;
        let mut active_turn_key: Option<String> = None;
        let mut open_tools: std::collections::HashSet<String> = std::collections::HashSet::new();

        while let Some(item) = rx.recv().await {
            match item {
                crate::adapter::UnsolicitedRelayItem::Event(mut ev) => {
                    let is_late_after_end = ev
                        .data
                        .get("lateAfterEnd")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
                        || ev
                            .data
                            .get("scopedAfterEnd")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false);
                    if ev.kind == AgentUpdateKind::Commands || is_late_after_end {
                        events
                            .emit(WsEvent::AgentUpdate {
                                session_id: session_id.clone(),
                                kind: ev.kind,
                                data: ev.data,
                            })
                            .await;
                        continue;
                    }
                    if active_slot.is_none() {
                        let mut slot = projection_tail.reserve();
                        slot.wait_for_predecessor().await;
                        active_slot = Some(slot);
                        active_turn_key = Some(format!("acp_self_{}", uuid::Uuid::new_v4().simple()));
                    }
                    if let (Some(key), Some(obj)) =
                        (active_turn_key.as_deref(), ev.data.as_object_mut())
                    {
                        obj.entry("producerTurnId".to_string())
                            .or_insert_with(|| serde_json::Value::String(key.to_string()));
                    }
                    update_unsolicited_open_tools(&mut open_tools, &ev);
                    events
                        .emit(WsEvent::AgentUpdate {
                            session_id: session_id.clone(),
                            kind: ev.kind,
                            data: ev.data,
                        })
                        .await;
                }
                crate::adapter::UnsolicitedRelayItem::ProgramEnd => {
                    if open_tools.is_empty() {
                        if let Some(slot) = active_slot.take() {
                            let turn_key = active_turn_key.take();
                            let mut data = serde_json::json!({
                                "status": "completed",
                                "source": "unsolicited_program_end",
                            });
                            if let (Some(key), Some(obj)) = (turn_key, data.as_object_mut()) {
                                obj.insert(
                                    "producerTurnId".to_string(),
                                    serde_json::Value::String(key),
                                );
                            }
                            events
                                .emit(WsEvent::AgentUpdate {
                                    session_id: session_id.clone(),
                                    kind: AgentUpdateKind::TurnEnd,
                                    data,
                                })
                                .await;
                            drop(slot);
                        }
                    }
                }
                crate::adapter::UnsolicitedRelayItem::SealBeforePrompt => {
                    if let Some(slot) = active_slot.take() {
                        let turn_key = active_turn_key.take();
                        open_tools.clear();
                        let mut data = serde_json::json!({
                            "status": "incomplete",
                            "incomplete": true,
                            "source": "unsolicited_before_next_prompt",
                        });
                        if let (Some(key), Some(obj)) = (turn_key, data.as_object_mut()) {
                            obj.insert(
                                "producerTurnId".to_string(),
                                serde_json::Value::String(key),
                            );
                        }
                        events
                            .emit(WsEvent::AgentUpdate {
                                session_id: session_id.clone(),
                                kind: AgentUpdateKind::TurnEnd,
                                data,
                            })
                            .await;
                        drop(slot);
                    }
                }
            }
        }

        if let Some(slot) = active_slot.take() {
            let turn_key = active_turn_key.take();
            let mut data = serde_json::json!({
                "status": "incomplete",
                "incomplete": true,
                "source": "unsolicited_close",
            });
            if let (Some(key), Some(obj)) = (turn_key, data.as_object_mut()) {
                obj.insert(
                    "producerTurnId".to_string(),
                    serde_json::Value::String(key),
                );
            }
            events
                .emit(WsEvent::AgentUpdate {
                    session_id: session_id.clone(),
                    kind: AgentUpdateKind::TurnEnd,
                    data,
                })
                .await;
            drop(slot);
        }
    });
}

/// One registered agent session: its live adapter, the bound name + project (the agent's own
/// identity, used as the `from`/caller for OUTBOUND sends), and the errored flag.
#[derive(Clone)]
struct SessionEntry {
    adapter: Arc<dyn Adapter>,
    name: String,
    /// The agent's project. Retained on the binding (set at launch) though not currently read now
    /// that outbound goes through the agent's own `nexus` CLI (which carries identity via its env).
    #[allow(dead_code)]
    project: String,
    /// True once `open_session` failed — the session is retained (errored), not dropped (spec §11).
    /// An errored session refuses injection ([`Agent::adapter_for`]) so held messages stay pending.
    phase: Arc<Mutex<InitialLaunchPhase>>,
    deferred: Option<Arc<initial_launch::DeferredLaunch>>,
    reporting: Option<Arc<dyn ModelObservationSink>>,
    binding: Arc<SessionBinding>,
    acp_sender: Option<nexus_contracts::AcpSender>,
    projection_tail: Arc<ProjectionTail>,
}

impl SessionEntry {
    fn ready(&self) -> bool {
        *self.phase.lock().unwrap() == InitialLaunchPhase::Ready
    }
    fn close_observer(&self) {
        self.binding.retire();
        self.adapter.clear_unsolicited_relay();
        if let Some(sender) = &self.acp_sender {
            sender.revoke();
        }
        if let Some(sink) = &self.reporting {
            sink.revoke();
        }
    }
}

/// Default upper limit for the pre-handover initial-prompt bus-delivery hold.
/// In normal operation the hold is released within milliseconds (as soon as `session/prompt` is
/// written and flushed to stdin), and it always expires at this upper bound or on drop/failure.
pub const DEFAULT_INITIAL_PROMPT_BUS_HOLD_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);

/// Bounded, per-session hold preventing an already-running [`EventLoop`] from draining bus
/// messages ahead of a fresh launch's initial prompt during the brief handover window.
#[derive(Clone, Default)]
pub struct InitialPromptBusHoldRegistry {
    holds: Arc<Mutex<HashMap<SessionId, (u64, std::time::Instant)>>>,
    next_token: Arc<std::sync::atomic::AtomicU64>,
}

impl InitialPromptBusHoldRegistry {
    pub fn arm(
        &self,
        session: SessionId,
        max_duration: std::time::Duration,
        on_release: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> InitialPromptBusHoldGuard {
        let token = self
            .next_token
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            .saturating_add(1);
        let deadline = std::time::Instant::now() + max_duration;
        self.holds
            .lock()
            .unwrap()
            .insert(session.clone(), (token, deadline));
        let watchdog = if tokio::runtime::Handle::try_current().is_ok() {
            let holds = Arc::clone(&self.holds);
            let sid = session.clone();
            let cb = on_release.clone();
            let handle = tokio::spawn(async move {
                tokio::time::sleep(max_duration).await;
                let removed = {
                    let mut map = holds.lock().unwrap();
                    if map.get(&sid).is_some_and(|(t, _)| *t == token) {
                        map.remove(&sid);
                        true
                    } else {
                        false
                    }
                };
                if removed {
                    tracing::warn!(
                        target: "nexus_agent::launch",
                        session = %sid,
                        timeout_ms = max_duration.as_millis() as u64,
                        "initial-prompt bus-delivery hold reached upper limit; releasing"
                    );
                    if let Some(cb) = cb {
                        cb();
                    }
                }
            });
            Some(handle.abort_handle())
        } else {
            None
        };
        InitialPromptBusHoldGuard {
            holds: Arc::clone(&self.holds),
            session,
            token,
            on_release,
            watchdog,
            released: false,
        }
    }

    pub fn is_held(&self, session: &SessionId) -> bool {
        let mut map = self.holds.lock().unwrap();
        let Some(&(_, deadline)) = map.get(session) else {
            return false;
        };
        if std::time::Instant::now() < deadline {
            true
        } else {
            map.remove(session);
            false
        }
    }
}

/// RAII guard for a pre-handover initial-prompt bus-delivery hold. Always releases the hold
/// (and wakes the session's event loop unless explicitly disarmed after runtime teardown).
pub struct InitialPromptBusHoldGuard {
    holds: Arc<Mutex<HashMap<SessionId, (u64, std::time::Instant)>>>,
    session: SessionId,
    token: u64,
    on_release: Option<Arc<dyn Fn() + Send + Sync>>,
    watchdog: Option<tokio::task::AbortHandle>,
    released: bool,
}

impl InitialPromptBusHoldGuard {
    fn clear_entry(&mut self) -> bool {
        if let Some(watchdog) = self.watchdog.take() {
            watchdog.abort();
        }
        let mut map = self.holds.lock().unwrap();
        if map
            .get(&self.session)
            .is_some_and(|(t, _)| *t == self.token)
        {
            map.remove(&self.session);
            true
        } else {
            false
        }
    }

    /// Release the hold after initial-prompt handover succeeded and wake any waiting EventLoop.
    pub fn release_and_ring(mut self) {
        self.released = true;
        self.clear_entry();
        if let Some(cb) = self.on_release.take() {
            cb();
        }
    }

    /// Release the hold after a failed pre-handover launch has already torn down the runtime.
    pub fn release_without_ring(mut self) {
        self.released = true;
        self.clear_entry();
        self.on_release = None;
    }
}

impl Drop for InitialPromptBusHoldGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let removed = self.clear_entry();
        if removed {
            if let Some(cb) = self.on_release.take() {
                cb();
            }
        }
    }
}

/// The agent-transport service. Implements [`AgentTurnExecutionPort`].
#[derive(Clone)]
pub struct Agent {
    registry: AdapterRegistry,
    identity: Arc<dyn IdentityPort>,
    events: Arc<dyn EventSink>,
    sessions: Arc<initial_launch::SessionRegistry>,
    active_turns: ActiveTurnTracker,
    initial_prompt_bus_holds: InitialPromptBusHoldRegistry,
    acp_session_creation: crate::adapter::engine::AcpSessionCreation,
    pending_projections: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    next_projection_gates: Arc<Mutex<HashMap<SessionId, tokio::sync::oneshot::Receiver<()>>>>,
    native_authentication: crate::adapter::engine::AcpNativeAuthPolicy,
    agent_memory: Option<Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>>>,
    acp_host: Arc<OnceLock<Arc<dyn crate::acp_host::AcpHostFactory>>>,
    bus_turn_observer: Arc<OnceLock<Arc<dyn BusTurnCompletionObserver>>>,
}

impl Agent {
    /// Count of currently registered ACP sessions (for daemon memory diagnostics).
    pub fn active_session_count(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }

    /// Capture a factory/profile pair without invoking constructors or selecting it again later.
    pub fn prepare_adapter(
        &self,
        kind: &nexus_contracts::HarnessId,
    ) -> Result<PreparedAdapterFactory, ContractError> {
        self.registry.select(kind).map_err(to_contract)
    }

    /// Run a synchronous action only while this exact successful binding is current. The callback
    /// must not reenter Agent or await; callers must audit their sessions-to-owner lock order.
    /// This certifies adapter binding, not observer openness or durable runtime liveness.
    pub fn with_current_binding<R>(
        &self,
        receipt: &OpenedSession,
        apply: impl FnOnce() -> R,
    ) -> Option<R> {
        let sessions = self.sessions.lock().unwrap();
        let entry = sessions.get(&receipt.session)?;
        (entry.ready() && Arc::ptr_eq(&entry.binding, &receipt.binding)).then(apply)
    }

    /// Consume a captured factory and observer. Cancellation, including before first poll and
    /// during the final event wait, revokes the supplied observer. Success retains it on the
    /// exact SessionEntry. Already-performed native/delivery effects are not rolled back.
    /// Concurrent pending opens still follow the existing last-bind-wins adapter policy.
    pub fn open_session_for_observed<'a>(
        &'a self,
        session: SessionId,
        name: &'a str,
        project: &'a str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&'a str>,
        sink: Arc<dyn ModelObservationSink>,
    ) -> impl std::future::Future<Output = Result<OpenedSession, ContractError>> + 'a {
        let pending = PendingObservation(Some(sink));
        async move {
            self.open_prepared_session(
                session, name, project, prepared, cwd, env, resume_key, pending,
            )
            .await
        }
    }

    /// Build the agent service over the adapter registry, the identity port (name↔session binding)
    /// and the event sink (relayed `agent.update`/`agent.status`). The outbound `BusPort` is absent
    /// until set with [`Agent::set_bus`] (the daemon wires it; unit tests leave it off).
    pub fn new(
        registry: AdapterRegistry,
        identity: Arc<dyn IdentityPort>,
        events: Arc<dyn EventSink>,
    ) -> Self {
        Self {
            registry,
            identity,
            events,
            sessions: Arc::new(initial_launch::SessionRegistry::default()),
            active_turns: ActiveTurnTracker::default(),
            initial_prompt_bus_holds: InitialPromptBusHoldRegistry::default(),
            acp_session_creation: Default::default(),
            pending_projections: Arc::new(Mutex::new(Vec::new())),
            next_projection_gates: Arc::new(Mutex::new(HashMap::new())),
            native_authentication: Default::default(),
            agent_memory: None,
            acp_host: Arc::new(OnceLock::new()),
            bus_turn_observer: Arc::new(OnceLock::new()),
        }
    }

    /// Install a daemon observer called when a bus-triggered headless turn completes cleanly.
    pub fn set_bus_turn_observer(&self, observer: Arc<dyn BusTurnCompletionObserver>) -> bool {
        self.bus_turn_observer.set(observer).is_ok()
    }

    /// Builder variant of [`Agent::set_bus_turn_observer`].
    pub fn with_bus_turn_observer(self, observer: Arc<dyn BusTurnCompletionObserver>) -> Self {
        let _ = self.set_bus_turn_observer(observer);
        self
    }

    /// Arm a bounded RAII hold that pauses EventLoop bus-inbox draining for `session` while its
    /// fresh initial prompt is being handed over, so an already-running EventLoop never overtakes
    /// Turn 1. Automatically releases on drop, explicit release, or `max_duration` expiry.
    pub fn arm_initial_prompt_bus_hold(
        &self,
        session: &SessionId,
        max_duration: std::time::Duration,
        on_release: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> InitialPromptBusHoldGuard {
        self.initial_prompt_bus_holds
            .arm(session.clone(), max_duration, on_release)
    }

    /// Whether `session` currently has an active pre-handover initial-prompt bus-delivery hold.
    pub fn is_initial_prompt_bus_held(&self, session: &SessionId) -> bool {
        self.initial_prompt_bus_holds.is_held(session)
    }

    /// Late composition shares the same slot across all service clones. Existing native
    /// bindings are never upgraded; only subsequent opens capture daemon hook recording authority.
    pub fn attach_acp_host(&self, factory: Arc<dyn crate::acp_host::AcpHostFactory>) -> bool {
        self.acp_host.set(factory).is_ok()
    }

    pub(crate) async fn capture_acp_host(
        &self,
        runtime: &SessionId,
    ) -> Result<Option<crate::acp_host::CapturedAcpHost>, ContractError> {
        match self.acp_host.get() {
            Some(factory) => factory.capture(runtime).await.map(Some),
            None => Ok(None),
        }
    }

    #[doc(hidden)]
    pub async fn capture_acp_host_for_test(
        &self,
        runtime: &SessionId,
    ) -> Result<Option<crate::acp_host::CapturedAcpHost>, ContractError> {
        self.capture_acp_host(runtime).await
    }

    /// Attach the shared live [`nexus_common::AgentMemorySettings`] handle so headless ACP
    /// launches and revivals resolve `MemoryHigh` / `MemoryMax` scope limits per harness/agent.
    pub fn with_agent_memory(
        mut self,
        agent_memory: Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>>,
    ) -> Self {
        self.agent_memory = Some(agent_memory);
        self
    }

    /// Return the shared live [`nexus_common::AgentMemorySettings`] handle when configured.
    pub fn agent_memory(
        &self,
    ) -> Option<Arc<std::sync::RwLock<nexus_common::AgentMemorySettings>>> {
        self.agent_memory.clone()
    }

    pub(crate) fn resolve_agent_memory(
        &self,
        env: &[(String, String)],
        fallback_harness: Option<&str>,
    ) -> nexus_common::ResolvedAgentMemory {
        let Some(settings) = &self.agent_memory else {
            return nexus_common::ResolvedAgentMemory::default();
        };
        let harness = env_value(env, "NEXUS_AGENT")
            .or_else(|| fallback_harness.map(str::to_string))
            .unwrap_or_default();
        let agent_id = env_value(env, "NEXUS_AGENT_ID");
        settings
            .read()
            .unwrap()
            .resolve(&harness, agent_id.as_deref())
    }

    pub(crate) fn merge_resolved_memory_env(
        resolved: &nexus_common::ResolvedAgentMemory,
        mut env: Vec<(String, String)>,
    ) -> Vec<(String, String)> {
        for (k, v) in &resolved.env {
            if nexus_common::validate_launch_env_entry(k, v).is_ok()
                && !env.iter().any(|(existing, _)| existing == k)
            {
                env.push((k.clone(), v.clone()));
            }
        }
        env
    }

    /// Hermetic test helper: pause the next spawned acceptance projection task for `session`
    /// before its first poll of `proj_cmd_rx` / `prev_proj_rx`.
    #[doc(hidden)]
    pub fn set_next_projection_start_gate(
        &self,
        session: &SessionId,
        gate: tokio::sync::oneshot::Receiver<()>,
    ) {
        self.next_projection_gates
            .lock()
            .unwrap()
            .insert(session.clone(), gate);
    }

    /// Trusted composition only. Captured by each subsequent native binding; existing bindings
    /// are never upgraded, and neither public open parameters nor native session metadata grant it.
    pub fn with_acp_session_creation(
        mut self,
        policy: crate::adapter::engine::AcpSessionCreation,
    ) -> Self {
        self.acp_session_creation = policy;
        self
    }

    /// Bind a live adapter to a session id under `name` in `project` (used by `launch` and by tests
    /// that wire a session directly). `errored` records an init failure while keeping the session
    /// registered. `project` is the agent's own project — the scope its outbound sends resolve under.
    pub fn bind_session(
        &self,
        session: SessionId,
        name: impl Into<String>,
        project: impl Into<String>,
        adapter: Arc<dyn Adapter>,
        errored: bool,
    ) {
        self.bind_session_entry(session, name.into(), project.into(), adapter, errored, None);
    }

    fn bind_session_entry(
        &self,
        session: SessionId,
        name: String,
        project: String,
        adapter: Arc<dyn Adapter>,
        errored: bool,
        reporting: Option<Arc<dyn ModelObservationSink>>,
    ) -> Arc<SessionBinding> {
        let mut sessions = self.sessions.lock().unwrap();
        Self::insert_session_entry(
            &mut sessions,
            session,
            name,
            project,
            adapter,
            errored,
            reporting,
            &self.events,
        )
    }

    fn insert_session_entry(
        sessions: &mut HashMap<SessionId, SessionEntry>,
        session: SessionId,
        name: String,
        project: String,
        adapter: Arc<dyn Adapter>,
        errored: bool,
        reporting: Option<Arc<dyn ModelObservationSink>>,
        events: &Arc<dyn EventSink>,
    ) -> Arc<SessionBinding> {
        // Close the captured OLD sink before publishing its replacement under the same exclusion.
        let old_deferred = sessions.get(&session).and_then(|old| old.deferred.clone());
        if let Some(old) = sessions.get(&session) {
            old.close_observer();
        }
        let binding = Arc::new(SessionBinding::default());
        let projection_tail = Arc::new(ProjectionTail::default());
        if !errored {
            if let Some(rx) = adapter.install_unsolicited_relay() {
                spawn_unsolicited_acp_relay(
                    session.clone(),
                    Arc::clone(events),
                    Arc::clone(&projection_tail),
                    rx,
                );
            }
        }
        sessions.insert(
            session,
            SessionEntry {
                adapter,
                name,
                project,
                phase: Arc::new(Mutex::new(if errored {
                    InitialLaunchPhase::Errored
                } else {
                    InitialLaunchPhase::Ready
                })),
                deferred: None,
                reporting,
                binding: binding.clone(),
                acp_sender: None,
                projection_tail,
            },
        );
        drop(sessions);
        if let Some(old) = old_deferred {
            old.revoke();
        }
        binding
    }

    /// Open + bind an adapter under a **caller-supplied** session id + project (used by the daemon's
    /// launch orchestration, which mints the canonical id first so the bus member row, the adapter
    /// binding, and the event loop all key on the *same* id). `project` is recorded so the agent's
    /// OUTBOUND sends resolve its own [`Caller`] under the right scope. Mirrors
    /// [`AgentTurnExecutionPort::launch`] but without minting an id: on success the adapter is bound
    /// and `agent.spawned` is emitted; on adapter init failure the session is **retained** (errored)
    /// — so it stays addressable for retry, with messages left re-driveable — and
    /// `agent.status=errored` is emitted before the error propagates (spec §11).
    pub async fn open_session_for(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        kind: nexus_contracts::HarnessId,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
    ) -> Result<Option<RuntimeProcessIds>, ContractError> {
        let prepared = self.prepare_adapter(&kind)?;
        self.open_prepared_session(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            PendingObservation(None),
        )
        .await
        .map(|opened| opened.process_ids)
    }

    /// Phase 2 (outside `LifecycleGate`): spawn/connect an ACP adapter without inserting into
    /// `Agent::sessions` or emitting `AgentSpawned`.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        self.spawn_unpublished_session_with_resume_model(
            session, name, project, prepared, cwd, env, resume_key, sink, None,
        )
        .await
    }

    /// Resume-only variant retaining a captured native configured-model hint.
    /// Existing callers without a hint retain their current launch behavior.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_model(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        self.spawn_unpublished_session_with_resume_policy(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            sink,
            resume_model,
            AcpResumeFallback::AllowFreshSession,
        )
        .await
    }

    /// Resume-only variant allowing callers to forbid silent fresh-session fallback
    /// (e.g. explicit operator `nexus resume` must preserve conversation history or fail closed).
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_policy(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        self.spawn_unpublished_session_with_resume_policy_and_mcp_hub(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            sink,
            resume_model,
            fallback,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_policy_and_mcp_hub(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        Box::pin(self.open_unpublished_raw(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            PendingObservation(sink),
            resume_model,
            fallback,
            None,
            mcp_hub,
            Vec::new(),
            None,
        ))
        .await
        .map_err(|(_, e, _)| e)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_policy_and_workspace_dirs(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
        extra_workspace_dirs: Vec<String>,
        initial_session_mode: Option<String>,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        Box::pin(self.open_unpublished_raw(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            PendingObservation(sink),
            resume_model,
            fallback,
            None,
            mcp_hub,
            extra_workspace_dirs,
            initial_session_mode,
        ))
        .await
        .map_err(|(_, e, _)| e)
    }

    /// Cancellation-aware Phase 2 open. The exact instantiated adapter remains owned while
    /// opening and reading its native id. Cancellation revokes reporting and awaits bounded
    /// native cleanup before returning; it never publishes or looks up a session binding.
    ///
    /// Callers must await this future to completion after cancelling either token. Dropping an
    /// outer select/timeout around it would also drop the awaited cleanup.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_policy_cancellable(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        shutdown: CancellationToken,
        attempt: CancellationToken,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        self.spawn_unpublished_session_with_resume_policy_cancellable_and_mcp_hub(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            sink,
            resume_model,
            fallback,
            shutdown,
            attempt,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_policy_cancellable_and_mcp_hub(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        shutdown: CancellationToken,
        attempt: CancellationToken,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        Box::pin(self.open_unpublished_raw(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            PendingObservation(sink),
            resume_model,
            fallback,
            Some((shutdown, attempt)),
            mcp_hub,
            Vec::new(),
            None,
        ))
        .await
        .map_err(|(_, e, _)| e)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_resume_policy_cancellable_and_workspace_dirs(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        shutdown: CancellationToken,
        attempt: CancellationToken,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
        extra_workspace_dirs: Vec<String>,
        initial_session_mode: Option<String>,
    ) -> Result<UnpublishedAcpSession, ContractError> {
        Box::pin(self.open_unpublished_raw(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            PendingObservation(sink),
            resume_model,
            fallback,
            Some((shutdown, attempt)),
            mcp_hub,
            extra_workspace_dirs,
            initial_session_mode,
        ))
        .await
        .map_err(|(_, e, _)| e)
    }

    /// Recovery composition entry point returning typed cleanup evidence, without publishing a
    /// binding or changing the ordinary explicit-resume failure contract.
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_unpublished_session_with_cleanup_evidence(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        sink: Option<Arc<dyn ModelObservationSink>>,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        cancellation: Option<(CancellationToken, CancellationToken)>,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
        extra_workspace_dirs: Vec<String>,
        initial_session_mode: Option<String>,
    ) -> Result<UnpublishedAcpSession, AcpOpenFailure> {
        Box::pin(self.open_unpublished_raw(
            session,
            name,
            project,
            prepared,
            cwd,
            env,
            resume_key,
            PendingObservation(sink),
            resume_model,
            fallback,
            cancellation,
            mcp_hub,
            extra_workspace_dirs,
            initial_session_mode,
        ))
        .await
        .map_err(|(_, error, native_owner_absent)| AcpOpenFailure {
            error,
            native_owner_absent,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_unpublished_raw(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        mut pending: PendingObservation,
        resume_model: Option<crate::adapter::ResumeConfiguredModel>,
        fallback: AcpResumeFallback,
        cancellation: Option<(CancellationToken, CancellationToken)>,
        mcp_hub: Option<nexus_common::McpHubLaunchConfig>,
        extra_workspace_dirs: Vec<String>,
        initial_session_mode: Option<String>,
    ) -> Result<UnpublishedAcpSession, (Option<Arc<dyn Adapter>>, ContractError, bool)> {
        let restoring_model = resume_model.is_some();
        let host = self
            .capture_acp_host(&session)
            .await
            .map_err(|e| (None, e, false))?;
        let resolved_memory = self.resolve_agent_memory(&env, None);
        let mut env = Self::merge_resolved_memory_env(&resolved_memory, env);
        ensure_session_id_env(&mut env, &session);
        let launch_config = if let Some(nexus_home) = env_value(&env, "NEXUS_HOME") {
            let loaded = nexus_common::load_launch_config_snapshot_for_spawn(
                std::path::Path::new(&nexus_home),
                &session,
            )
            .map_err(|e| {
                (
                    None,
                    ContractError {
                        code: nexus_contracts::codes::INVALID_PARAMS,
                        message: format!("load launch config snapshot for {session}: {e}"),
                    },
                    false,
                )
            })?;
            if let Some(cfg) = loaded.as_ref() {
                let suppressed: &[String] = mcp_hub
                    .as_ref()
                    .map(|h| h.suppressed_servers.as_slice())
                    .unwrap_or(&[]);
                cfg.validate(suppressed).map_err(|msg| {
                    (
                        None,
                        ContractError {
                            code: nexus_contracts::codes::INVALID_PARAMS,
                            message: msg,
                        },
                        false,
                    )
                })?;
            }
            loaded
        } else {
            None
        };
        let memory_limits = resolved_memory.scope_limits();
        let (hook_context, account_ref, expected_account, env, env_remove) = {
            let mut env = env;
            let mut env_remove = resolved_memory.unset_env;
            match host {
                Some(host) => {
                    for key in &host.account.env_unset {
                        env.retain(|(k, _)| k != key);
                        if !env_remove.iter().any(|k| k == key) {
                            env_remove.push(key.clone());
                        }
                    }
                    for (key, value) in &host.account.env_overrides {
                        env.retain(|(k, _)| k != key);
                        env_remove.retain(|k| k != key);
                        env.push((key.clone(), value.clone()));
                    }
                    (
                        Some(host.hooks),
                        host.account.account_ref,
                        host.account.expected_account,
                        env,
                        env_remove,
                    )
                }
                None => (None, None, None, env, env_remove),
            }
        };
        let ctx = LaunchCtx {
            cwd,
            resume_configured_model: resume_model,
            acp_session_creation: self.acp_session_creation,
            bus_client_key: env_value(&env, "NEXUS_CLIENT_KEY"),
            bus_agent: env_value(&env, "NEXUS_AGENT"),
            env,
            bus_name: Some(name.to_string()),
            bus_project: Some(project.to_string()),
            hook_context,
            memory_limits,
            env_remove,
            mcp_hub,
            extra_workspace_dirs,
            initial_session_mode,
            launch_config,
            account_ref,
            expected_account,
            ..Default::default()
        };
        let adapter = match &pending.0 {
            Some(sink) => prepared
                .instantiate_observed(ctx, sink.clone())
                .map_err(|e| (None, to_contract(e), false))?,
            None => prepared.instantiate(ctx),
        };
        // The open future's scope ends before cleanup starts. Retain the exact adapter here:
        // cancelling an open future alone does not promise to terminate native resources.
        let bounded_cleanup = cancellation.is_some();
        let opened = {
            let open = async {
                let mut used_fresh_fallback = fallback == AcpResumeFallback::OpenEmptyConversation;
                let opened = match resume_key {
                    Some(key) => match adapter.resume(key).await {
                        Ok(()) => Ok(()),
                        // A rejected launch configuration also applies before the first
                        // prompt. A fresh session could silently select a different model.
                        Err(e @ nexus_common::NexusError::Invalid(_)) => Err(e),
                        Err(_) if restoring_model => Err(nexus_common::NexusError::Invalid(
                            "configured native model restore failed; fresh-session fallback refused".into(),
                        )),
                        Err(e) if fallback == AcpResumeFallback::RefuseFreshSession => {
                            Err(nexus_common::NexusError::Adapter(format!(
                                "explicit ACP resume failed for {key}; refusing fresh-session fallback: {e}"
                            )))
                        }
                        Err(e) => {
                            tracing::warn!(
                                target: "nexus_agent::resume",
                                session = %session, error = %e,
                                "session/load resume failed; falling back to session/new on the same connection"
                            );
                            let result = adapter.new_session_only().await;
                            used_fresh_fallback = result.is_ok();
                            result
                        }
                    },
                    None => adapter.open_session().await,
                };
                opened.map_err(|e| e.to_contract_error())?;
                let native_root = adapter.acp_session_id().await;
                Ok::<_, ContractError>((native_root, used_fresh_fallback))
            };
            match cancellation {
                Some((shutdown, attempt)) => {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => Err(ContractError {
                            code: nexus_contracts::codes::INTERNAL_ERROR,
                            message: "daemon is shutting down".into(),
                        }),
                        _ = attempt.cancelled() => Err(ContractError {
                            code: nexus_contracts::codes::INTERNAL_ERROR,
                            message: "runtime was stopped by operator".into(),
                        }),
                        result = open => result,
                    }
                }
                None => open.await,
            }
        };
        let (native_root, used_fresh_fallback) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                pending.revoke();
                if bounded_cleanup {
                    if tokio::time::timeout(std::time::Duration::from_secs(5), adapter.kill())
                        .await
                        .is_err()
                    {
                        tracing::warn!(target: "nexus_agent::resume", session = %session,
                            "unpublished ACP cancellation cleanup timed out");
                        return Err((
                            Some(adapter),
                            ContractError {
                                code: nexus_contracts::codes::INTERNAL_ERROR,
                                message: "unpublished ACP cancellation cleanup timed out".into(),
                            },
                            false,
                        ));
                    }
                } else {
                    adapter.kill().await;
                }
                let native_owner_absent = !adapter.is_alive();
                return Err((Some(adapter), error, native_owner_absent));
            }
        };
        let process_ids = adapter.runtime_process_ids();
        Ok(UnpublishedAcpSession {
            session,
            name: name.into(),
            project: project.into(),
            adapter,
            native_root,
            process_ids,
            used_fresh_fallback,
            pending,
        })
    }

    /// Phase 3 legacy entry point: persist the native key then bind and emit.
    pub async fn publish_session(&self, u: UnpublishedAcpSession) -> OpenedSession {
        if let Some(acp) = &u.native_root {
            let _ = self.identity.set_resume_key(&u.session, acp).await;
        }
        let binding = self.bind_session_entry(
            u.session.clone(),
            u.name.clone(),
            u.project.clone(),
            u.adapter.clone(),
            false,
            u.pending.0.clone(),
        );
        self.finish_session_publication(u, binding).await
    }

    /// Capture an entry incarnation before the lifecycle owner awaits its exact
    /// durable identity commit. No usable binding or event is exposed here.
    pub fn capture_session_publication(
        &self,
        u: &UnpublishedAcpSession,
    ) -> SessionPublicationFence {
        SessionPublicationFence {
            session: u.session.clone(),
            binding: self
                .sessions
                .lock()
                .unwrap()
                .get(&u.session)
                .map(|entry| entry.binding.clone()),
        }
    }

    /// Bind only if the captured entry is unchanged. The lifecycle owner must
    /// already have committed native identity; this method never writes resume keys.
    /// Refusal returns only the caller's unpublished adapter for owned disposal.
    pub async fn publish_session_after_identity_commit(
        &self,
        u: UnpublishedAcpSession,
        expected: &SessionPublicationFence,
    ) -> Result<OpenedSession, UnpublishedAcpSession> {
        let binding = {
            let mut sessions = self.sessions.lock().unwrap();
            let current = sessions.get(&u.session).map(|entry| &entry.binding);
            let matches = match (current, expected.binding.as_ref()) {
                (None, None) => true,
                (Some(current), Some(expected)) => Arc::ptr_eq(current, expected),
                _ => false,
            };
            if expected.session != u.session || !matches {
                return Err(u);
            }
            Self::insert_session_entry(
                &mut sessions,
                u.session.clone(),
                u.name.clone(),
                u.project.clone(),
                u.adapter.clone(),
                false,
                u.pending.0.clone(),
                &self.events,
            )
        };
        Ok(self.finish_session_publication(u, binding).await)
    }

    async fn finish_session_publication(
        &self,
        mut u: UnpublishedAcpSession,
        binding: Arc<SessionBinding>,
    ) -> OpenedSession {
        self.events
            .emit(WsEvent::AgentSpawned {
                session_id: u.session.clone(),
                name: Some(u.name),
                agent_id: None,
            })
            .await;
        u.pending.0 = None;
        OpenedSession {
            session: u.session,
            native_root: u.native_root,
            process_ids: u.process_ids,
            binding,
        }
    }

    async fn open_prepared_session(
        &self,
        session: SessionId,
        name: &str,
        project: &str,
        prepared: PreparedAdapterFactory,
        cwd: Option<String>,
        env: Vec<(String, String)>,
        resume_key: Option<&str>,
        pending: PendingObservation,
    ) -> Result<OpenedSession, ContractError> {
        match self
            .open_unpublished_raw(
                session.clone(),
                name,
                project,
                prepared,
                cwd,
                env,
                resume_key,
                pending,
                None,
                AcpResumeFallback::AllowFreshSession,
                None,
                None,
                Vec::new(),
                None,
            )
            .await
        {
            Ok(u) => Ok(self.publish_session(u).await),
            Err((Some(adapter), err, _)) => {
                self.bind_session(session.clone(), name, project, adapter, true);
                self.events
                    .emit(WsEvent::AgentStatus {
                        session_id: session,
                        presence: Presence::Offline,
                        paused: false,
                    })
                    .await;
                Err(err)
            }
            Err((None, err, _)) => Err(err),
        }
    }

    /// True if a session is registered (retained), regardless of errored state.
    pub fn has_session(&self, session: &SessionId) -> bool {
        self.sessions.lock().unwrap().contains_key(session)
    }

    /// Take a liveness sample from the exact adapters currently registered in this daemon.
    pub fn session_liveness(&self) -> Vec<(SessionId, bool)> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .map(|(id, entry)| (id.clone(), entry.ready() && entry.adapter.is_alive()))
            .collect()
    }

    /// Native process liveness of the exact retained adapter, independent of usable readiness.
    /// An errored or awaiting-setup session can still own a living process; lifecycle recovery
    /// must not mistake that projection state for permission to replace the native owner.
    pub fn native_owner_alive(&self, session: &SessionId) -> Option<bool> {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .and_then(|entry| entry.adapter.native_owner_alive())
    }

    /// True only if the session has a USABLE (non-errored) adapter — i.e. a turn can actually be
    /// injected. A bound-but-errored session (adapter never opened, retained for retry) is NOT live.
    /// `ensure_live` uses this to decide whether to (re-)spawn: `has_session` is insufficient because
    /// it returns true for errored bindings too.
    pub fn is_live(&self, session: &SessionId) -> bool {
        self.adapter_for(session).is_ok_and(|a| a.is_alive())
    }

    /// Remove only the exact successful binding represented by this receipt.
    /// Close/remove under the binding lock, then kill only that removed adapter
    /// outside it. A later replacement is never detached or killed by an old receipt.
    pub async fn detach_opened_session(&self, receipt: &OpenedSession, kill: bool) -> bool {
        let removed = {
            let mut sessions = self.sessions.lock().unwrap();
            if !sessions
                .get(&receipt.session)
                .is_some_and(|entry| Arc::ptr_eq(&entry.binding, &receipt.binding))
            {
                return false;
            }
            let entry = sessions.remove(&receipt.session).expect("matched binding");
            entry.close_observer();
            entry
        };
        if kill {
            removed.adapter.kill().await;
        }
        true
    }

    /// Acquire exclusive turn serialization for a live ACP session and positively verify that its
    /// exact current binding is `VerifiedIdle` (refusing `NativeOpen`, `Unknown`, `Unavailable`,
    /// busy turns, dead adapters, or replaced bindings).
    pub fn try_acquire_idle_teardown_guard(
        &self,
        session: &SessionId,
    ) -> Result<AcpIdleTeardownGuard, String> {
        let (adapter, captured_binding) = {
            let sessions = self.sessions.lock().unwrap();
            let Some(entry) = sessions.get(session) else {
                return Err(format!("live ACP session {} is not registered", session.0));
            };
            if !entry.ready() {
                return Err(format!(
                    "live ACP session {} is not ready for mode switch",
                    session.0
                ));
            }
            (entry.adapter.clone(), entry.binding.clone())
        };
        let Some(turn_guard) = adapter.try_lock_turn_for_teardown() else {
            return Err(
                "an active turn or operator prompt holds turn serialization; wait until the agent is idle"
                    .into(),
            );
        };
        // Re-validate exact binding identity, liveness, active turns, and positive VerifiedIdle
        // observation while holding the exclusive turn guard.
        {
            let sessions = self.sessions.lock().unwrap();
            let Some(entry) = sessions.get(session) else {
                return Err(
                    "live ACP session binding disappeared before teardown admission".into(),
                );
            };
            if !Arc::ptr_eq(&entry.binding, &captured_binding) || !entry.ready() {
                return Err("live ACP session binding changed before teardown admission".into());
            }
        }
        if self.active_turns.sessions().contains(session) {
            return Err(
                "an active turn or operator prompt is in flight; wait until the agent is idle"
                    .into(),
            );
        }
        if !adapter.is_alive() {
            return Err("live ACP adapter is no longer alive".into());
        }
        match adapter.observe_turn().state {
            nexus_contracts::TurnState::VerifiedIdle => {}
            nexus_contracts::TurnState::Unknown if adapter.is_idle_for_teardown() => {}
            nexus_contracts::TurnState::NativeOpen => {
                return Err(
                    "an active native turn is in flight; wait until the agent is idle".into(),
                );
            }
            nexus_contracts::TurnState::Unknown => {
                return Err(
                    "ACP turn state is unknown; refusing mode switch without verified idle evidence"
                        .into(),
                );
            }
            nexus_contracts::TurnState::Unavailable => {
                return Err("ACP turn state is unavailable; refusing mode switch".into());
            }
        }
        Ok(AcpIdleTeardownGuard {
            _turn_guard: turn_guard,
            _binding: captured_binding,
        })
    }

    /// Detach a specific session binding after the caller has already resolved the project-scoped
    /// session row. This is the app-level removal seam used by `admin.remove`; it avoids routing a
    /// known daemon session back through the generic turn-exec `remove` stub.
    pub async fn detach_session(&self, session: &SessionId, kill: bool) -> bool {
        let removed = {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(entry) = sessions.get(session) {
                entry.close_observer();
            }
            sessions.remove(session)
        };
        let Some(entry) = removed else {
            return false;
        };
        if let Some(deferred) = &entry.deferred {
            deferred.revoke();
        }
        if kill {
            entry.adapter.kill().await;
        }
        true
    }

    /// The adapter for a registered, **non-errored** session. A missing session is `NoSession`; a
    /// retained-but-errored session (its `open_session` failed and was not yet re-driven) refuses
    /// injection with [`AgentError::Adapter`] so the event loop leaves the rows `pending` — the
    /// message is held, never delivered into a dead session, and stays re-driveable (spec §11).
    fn adapter_for(&self, session: &SessionId) -> Result<Arc<dyn Adapter>, AgentError> {
        let sessions = self.sessions.lock().unwrap();
        let entry = sessions
            .get(session)
            .ok_or_else(|| AgentError::NoSession(session.0.clone()))?;
        if !entry.ready() {
            return Err(AgentError::Adapter(format!(
                "session {} is errored (adapter not open); message held",
                session.0
            )));
        }
        Ok(entry.adapter.clone())
    }

    fn adapter_and_projection_for(
        &self,
        session: &SessionId,
    ) -> Result<(Arc<dyn Adapter>, Arc<ProjectionTail>), AgentError> {
        let sessions = self.sessions.lock().unwrap();
        let entry = sessions
            .get(session)
            .ok_or_else(|| AgentError::NoSession(session.0.clone()))?;
        if !entry.ready() {
            return Err(AgentError::Adapter(format!(
                "session {} is errored (adapter not open); message held",
                session.0
            )));
        }
        Ok((entry.adapter.clone(), entry.projection_tail.clone()))
    }

    fn record_projection_handle(&self, handle: tokio::task::JoinHandle<()>) {
        let mut pending = self.pending_projections.lock().unwrap();
        pending.retain(|h| !h.is_finished());
        pending.push(handle);
    }

    /// Inject one already-rendered prompt into a session's ACP (`session/prompt`) and relay the
    /// FULL reply stream as ordered, tagged `agent.update` events (text, thinking, tool calls,
    /// plans, commands) — the gateway maps these to AG-UI for the UI. Shared by the bus path
    /// ([`Agent::inject_turn`], which renders a `NexusBatch`) and the direct Agent Session
    /// [`Agent::prompt`] path (which injects the operator's text straight in).
    ///
    /// `source` controls whether this transport emits its own synthetic `user_input` event before
    /// the reply: only [`InjectSource::DirectDrive`] emits it here. Bus deliveries suppress the
    /// transport-local echo because the observed bus path passes a single accepted-event projection
    /// into the adapter so it lands before assistant output without being duplicated.
    async fn inject_and_relay(
        &self,
        recipient: &SessionId,
        prompt: String,
        source: InjectSource,
        accepted_event: Option<StreamEvent>,
        bus_batch: Option<&NexusBatch>,
    ) -> InjectResult<()> {
        let (adapter, projection_tail) =
            self.adapter_and_projection_for(recipient).map_err(|e| {
                tracing::error!(
                    target: "nexus_agent::inject",
                    session = %recipient, error = %e,
                    "no usable adapter for session; turn held"
                );
                InjectError::Contract(to_contract(e))
            })?;
        let started_at_ms = nexus_common::now();
        let turn_token = BusTurnToken::next();
        struct AbortTurnObserverGuard {
            observer: Option<Arc<dyn BusTurnCompletionObserver>>,
            session_id: SessionId,
            turn_token: BusTurnToken,
        }
        impl AbortTurnObserverGuard {
            fn disarm(&mut self) {
                self.observer = None;
            }
        }
        impl Drop for AbortTurnObserverGuard {
            fn drop(&mut self) {
                if let Some(observer) = self.observer.take() {
                    observer.on_bus_turn_aborted(&self.session_id, self.turn_token);
                }
            }
        }
        let mut observer_guard = AbortTurnObserverGuard {
            observer: None,
            session_id: recipient.clone(),
            turn_token,
        };
        let mut bus_turn_activation = None;
        if source == InjectSource::Bus {
            if let (Some(batch), Some(observer)) = (bus_batch, self.bus_turn_observer.get()) {
                observer
                    .on_bus_turn_started(turn_token, recipient, batch)
                    .await;
                observer_guard.observer = Some(observer.clone());
                bus_turn_activation = Some((observer.clone(), turn_token));
            }
        }
        let active_turn = self.active_turns.begin(recipient);
        if source == InjectSource::Bus
            && accepted_event.is_some()
            && adapter.settles_bus_at_first_model_event()
        {
            observer_guard.disarm();
            return settle_bus_at_first_model_event(
                adapter,
                self.events.clone(),
                recipient.clone(),
                prompt,
                accepted_event,
                projection_tail,
                active_turn,
                bus_batch.cloned(),
                self.bus_turn_observer.clone(),
                turn_token,
                bus_turn_activation,
                started_at_ms,
            )
            .await;
        }
        let (result, outcome, final_text) = relay_turn(
            adapter,
            self.events.clone(),
            recipient.clone(),
            prompt,
            source,
            accepted_event,
            projection_tail,
            None,
            bus_turn_activation,
        )
        .await;
        drop(active_turn);
        if source == InjectSource::Bus {
            if let (Some(batch), Some(observer)) = (bus_batch, self.bus_turn_observer.get()) {
                observer
                    .on_bus_turn_completed(CompletedBusTurn {
                        turn_token,
                        session_id: recipient.clone(),
                        batch: batch.clone(),
                        final_text,
                        outcome: if result.is_ok() {
                            outcome
                        } else {
                            BusTurnOutcome::Failed
                        },
                        started_at_ms,
                        completed_at_ms: nexus_common::now(),
                    })
                    .await;
            }
        }
        observer_guard.disarm();
        result
    }
}

/// Durable bus delivery settles at the turn's first model event: the agent's own record that the
/// input reached its context. The turn itself keeps running in a task that holds the native turn
/// lock, the live relay and the session's active-turn mark until it ends, so the next input still
/// waits for this turn's boundary. A turn that ends before any model event settles with its own
/// outcome; dropping this future before the receipt cancels the turn exactly as before.
#[allow(clippy::too_many_arguments)]
async fn settle_bus_at_first_model_event<G: Send + 'static>(
    adapter: Arc<dyn Adapter>,
    events: Arc<dyn EventSink>,
    recipient: SessionId,
    prompt: String,
    accepted_event: Option<StreamEvent>,
    projection_tail: Arc<ProjectionTail>,
    active_turn: G,
    bus_batch: Option<NexusBatch>,
    bus_turn_observer: Arc<OnceLock<Arc<dyn BusTurnCompletionObserver>>>,
    turn_token: BusTurnToken,
    bus_turn_activation: Option<(Arc<dyn BusTurnCompletionObserver>, BusTurnToken)>,
    started_at_ms: i64,
) -> InjectResult<()> {
    struct AbortUnlessSettled {
        handle: Option<tokio::task::AbortHandle>,
        observer: Option<Arc<dyn BusTurnCompletionObserver>>,
        session_id: SessionId,
        turn_token: BusTurnToken,
    }
    impl Drop for AbortUnlessSettled {
        fn drop(&mut self) {
            if let Some(handle) = self.handle.take() {
                handle.abort();
                if let Some(observer) = self.observer.take() {
                    observer.on_bus_turn_aborted(&self.session_id, self.turn_token);
                }
            }
        }
    }
    struct AbortTokenOnDrop {
        observer: Option<Arc<dyn BusTurnCompletionObserver>>,
        session_id: SessionId,
        turn_token: BusTurnToken,
    }
    impl AbortTokenOnDrop {
        fn disarm(&mut self) {
            self.observer = None;
        }
    }
    impl Drop for AbortTokenOnDrop {
        fn drop(&mut self) {
            if let Some(observer) = self.observer.take() {
                observer.on_bus_turn_aborted(&self.session_id, self.turn_token);
            }
        }
    }
    let has_bus_batch = bus_batch.is_some();
    let (receipt_tx, receipt_rx) = tokio::sync::oneshot::channel();
    let session = recipient.clone();
    let post_settle_events = events.clone();
    let mut turn = tokio::spawn(async move {
        let (result, outcome, final_text) = relay_turn(
            adapter,
            events,
            recipient.clone(),
            prompt,
            InjectSource::Bus,
            accepted_event,
            projection_tail,
            Some(receipt_tx),
            bus_turn_activation,
        )
        .await;
        drop(active_turn);
        let completed = bus_batch.map(|batch| CompletedBusTurn {
            turn_token,
            session_id: recipient,
            batch,
            final_text,
            outcome: if result.is_ok() {
                outcome
            } else {
                BusTurnOutcome::Failed
            },
            started_at_ms,
            completed_at_ms: nexus_common::now(),
        });
        (result, completed)
    });
    let mut guard = AbortUnlessSettled {
        handle: Some(turn.abort_handle()),
        observer: has_bus_batch
            .then(|| bus_turn_observer.get().cloned())
            .flatten(),
        session_id: session.clone(),
        turn_token,
    };
    let receipt = tokio::select! {
        biased;
        result = &mut turn => Some(result),
        Ok(()) = receipt_rx => None,
    };
    guard.handle = None;
    match receipt {
        Some(joined) => match joined {
            Ok((result, completed)) => {
                if matches!(result, Err(InjectError::Deferred { .. })) {
                    if has_bus_batch {
                        if let Some(observer) = bus_turn_observer.get() {
                            observer.on_bus_turn_aborted(&session, turn_token);
                        }
                    }
                    return result;
                }
                if let (Some(completed), Some(observer)) = (completed, bus_turn_observer.get()) {
                    let mut completion_abort = AbortTokenOnDrop {
                        observer: Some(observer.clone()),
                        session_id: session.clone(),
                        turn_token,
                    };
                    observer.on_bus_turn_completed(completed).await;
                    completion_abort.disarm();
                }
                result
            }
            Err(error) => {
                if has_bus_batch {
                    if let Some(observer) = bus_turn_observer.get() {
                        observer.on_bus_turn_aborted(&session, turn_token);
                    }
                }
                Err(InjectError::Contract(ContractError {
                    code: -32004,
                    message: format!("ACP turn task failed: {error}"),
                }))
            }
        },
        None => {
            tracing::info!(
                target: "nexus_agent::inject",
                session = %session,
                "bus input settled at the turn's first model event; the turn continues"
            );
            tokio::spawn(async move {
                match turn.await {
                    Ok((Ok(()), Some(completed))) => {
                        if let Some(observer) = bus_turn_observer.get() {
                            let mut completion_abort = AbortTokenOnDrop {
                                observer: Some(observer.clone()),
                                session_id: session.clone(),
                                turn_token,
                            };
                            observer.on_bus_turn_completed(completed).await;
                            completion_abort.disarm();
                        }
                    }
                    Ok((Ok(()), None)) => {}
                    Ok((Err(error), completed)) => {
                        let error_message = error.to_string();
                        tracing::warn!(
                            target: "nexus::delivery",
                            session_id = %session,
                            delivery_tier = "acp",
                            error = %error_message,
                            "ACP turn ended with an error after its bus input was delivered"
                        );
                        post_settle_events
                            .emit(WsEvent::AgentUpdate {
                                session_id: session.clone(),
                                kind: AgentUpdateKind::DeliveryStatus,
                                data: serde_json::json!({
                                    "kind": "turn_error",
                                    "tier": "acp",
                                    "state": "failed",
                                    "sessionId": session.0,
                                    "reason": error_message,
                                    "ts": nexus_common::now(),
                                }),
                            })
                            .await;
                        post_settle_events
                            .emit(WsEvent::AgentUpdate {
                                session_id: session.clone(),
                                kind: AgentUpdateKind::TurnEnd,
                                data: serde_json::json!({
                                    "outcome": "error",
                                    "message": error_message,
                                }),
                            })
                            .await;
                        if let (Some(completed), Some(observer)) =
                            (completed, bus_turn_observer.get())
                        {
                            let mut completion_abort = AbortTokenOnDrop {
                                observer: Some(observer.clone()),
                                session_id: session.clone(),
                                turn_token,
                            };
                            observer.on_bus_turn_completed(completed).await;
                            completion_abort.disarm();
                        }
                    }
                    Err(error) => {
                        if !error.is_cancelled() {
                            tracing::warn!(
                                target: "nexus_agent::inject",
                                session = %session,
                                error = %error,
                                "ACP turn task failed after its bus input was delivered"
                            );
                        }
                        if has_bus_batch {
                            if let Some(observer) = bus_turn_observer.get() {
                                observer.on_bus_turn_aborted(&session, turn_token);
                            }
                        }
                    }
                }
            });
            Ok(())
        }
    }
}

fn env_value(env: &[(String, String)], key: &str) -> Option<String> {
    env.iter()
        .find_map(|(k, v)| (k == key).then(|| v.clone()))
        .filter(|v| !v.is_empty())
}

pub(crate) fn ensure_session_id_env(env: &mut Vec<(String, String)>, session: &SessionId) {
    env.retain(|(k, _)| k != "NEXUS_SESSION_ID");
    env.push(("NEXUS_SESSION_ID".to_string(), session.0.clone()));
}

/// Discriminates the two injection paths so `relay_turn` knows whether to emit a `user_input`
/// echo event.
///
/// - [`InjectSource::Bus`]: a `<nexus-batch>` delivery from the message bus. The legacy
///   `inject_turn` path does not emit `user_input`; the observed path passes one accepted-event
///   projection into the adapter so it lands before assistant output.
/// - [`InjectSource::DirectDrive`]: direct Agent Session input (the `prompt` path). The
///   operator's typed input SHOULD be echoed as `user_input` so the web console mirrors the harness
///   input.
#[derive(Clone, Copy, PartialEq, Eq)]
enum InjectSource {
    Bus,
    DirectDrive,
}

/// Inject one prompt and relay the reply stream as tagged `agent.update` events. Pure over owned
/// handles (the adapter + event sink, both `Arc`) so it can be `await`ed inline by the bus path
/// ([`Agent::inject_turn`]) OR `tokio::spawn`ed fire-and-forget by the direct Agent Session prompt
/// ([`Agent::prompt`]) — the latter returns the instant the prompt is dispatched, with the reply
/// arriving later over the live channel (no AionUi-style send latency: the operator doesn't wait
/// for turn-end).
///
/// `source` gates the `user_input` synthetic echo: only [`InjectSource::DirectDrive`] emits it.
/// Bus deliveries suppress the echo at this layer so `<nexus-batch>` traffic is not double-rendered:
/// the observed daemon path passes the single session-visible bus-input projection into the adapter.
fn observe_turn_text(captured: &Mutex<String>, ev: &StreamEvent) {
    match ev.kind {
        AgentUpdateKind::Text => {
            if let Some(text) = ev.data.get("text").and_then(serde_json::Value::as_str) {
                captured.lock().unwrap().push_str(text);
            }
        }
        AgentUpdateKind::ToolCall => {
            // Only keep final assistant prose after tool execution; if the turn ends on a tool
            // call without follow-up prose, captured text stays empty and auto-reply is suppressed.
            captured.lock().unwrap().clear();
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
async fn relay_turn(
    adapter: Arc<dyn Adapter>,
    events: Arc<dyn EventSink>,
    recipient: SessionId,
    prompt: String,
    source: InjectSource,
    accepted_event: Option<StreamEvent>,
    projection_tail: Arc<ProjectionTail>,
    model_event_receipt: Option<tokio::sync::oneshot::Sender<()>>,
    bus_turn_activation: Option<(Arc<dyn BusTurnCompletionObserver>, BusTurnToken)>,
) -> (InjectResult<()>, BusTurnOutcome, String) {
    tracing::info!(
        target: "nexus_agent::inject",
        session = %recipient, prompt_len = prompt.len(),
        "adapter found; sending prompt (ACP session/prompt)"
    );

    // REALTIME relay (R1): never install or clear the engine's live channel before acquiring
    // `turn_lock`. For real ACP adapters, `inject_with_owned_live_relay` acquires `turn_lock`,
    // installs an exact-owned `LiveRelayGuard`, and invokes `on_turn_owned(rx)` in exact native
    // turn order — reserving our `projection_tail` slot there so streaming and FIFO projection
    // never steal from or overtake an active accepted turn. Adapters without a live engine
    // (`MockAdapter`) never invoke `on_turn_owned` and fall back to the single turn-end drain.
    struct AbortDrainOnDrop(Arc<Mutex<Option<tokio::task::AbortHandle>>>);
    impl Drop for AbortDrainOnDrop {
        fn drop(&mut self) {
            if let Some(handle) = self.0.lock().unwrap().take() {
                handle.abort();
            }
        }
    }
    let drain_slot: Arc<Mutex<Option<tokio::task::JoinHandle<ProjectionSlotGuard>>>> =
        Arc::new(Mutex::new(None));
    let drain_abort: Arc<Mutex<Option<tokio::task::AbortHandle>>> = Arc::new(Mutex::new(None));
    let _abort_drain = AbortDrainOnDrop(Arc::clone(&drain_abort));
    let captured_text = Arc::new(Mutex::new(String::new()));
    let direct_prompt_for_live = (source == InjectSource::DirectDrive).then(|| {
        (
            prompt.clone(),
            format!("acp_prompt_{}", uuid::Uuid::new_v4().simple()),
        )
    });
    let direct_prompt_id_for_fallback = direct_prompt_for_live.as_ref().map(|(_, id)| id.clone());
    let on_turn_owned: Box<
        dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
    > = {
        let drain_slot = Arc::clone(&drain_slot);
        let drain_abort = Arc::clone(&drain_abort);
        let events = events.clone();
        let sid = recipient.clone();
        let projection_tail = Arc::clone(&projection_tail);
        let captured_text = Arc::clone(&captured_text);
        Box::new(move |maybe_rx| {
            if let Some((observer, token)) = bus_turn_activation {
                observer.on_bus_turn_activated(&sid, token);
            }
            let Some(mut rx) = maybe_rx else {
                return;
            };
            let mut slot = projection_tail.reserve();
            let handle = tokio::spawn(async move {
                slot.wait_for_predecessor().await;
                if let Some((text, client_message_id)) = direct_prompt_for_live {
                    events
                        .emit(WsEvent::AgentUpdate {
                            session_id: sid.clone(),
                            kind: AgentUpdateKind::UserInput,
                            data: serde_json::json!({
                                "text": text,
                                "clientMessageId": client_message_id,
                            }),
                        })
                        .await;
                }
                let mut model_event_receipt = model_event_receipt;
                while let Some(ev) = rx.recv().await {
                    // Only output the model produced for this prompt is the receipt: advertised
                    // commands and compaction notices can arrive before the model saw it.
                    let model_event = matches!(
                        ev.kind,
                        AgentUpdateKind::Text
                            | AgentUpdateKind::Thinking
                            | AgentUpdateKind::ToolCall
                            | AgentUpdateKind::Plan
                    );
                    observe_turn_text(&captured_text, &ev);
                    events
                        .emit(WsEvent::AgentUpdate {
                            session_id: sid.clone(),
                            kind: ev.kind,
                            data: ev.data,
                        })
                        .await;
                    if model_event {
                        if let Some(receipt) = model_event_receipt.take() {
                            let _ = receipt.send(());
                        }
                    }
                }
                slot
            });
            *drain_abort.lock().unwrap() = Some(handle.abort_handle());
            *drain_slot.lock().unwrap() = Some(handle);
        })
    };

    let inject_res = adapter
        .inject_with_owned_live_relay(prompt.clone(), accepted_event, on_turn_owned)
        .await;

    let drain = drain_slot.lock().unwrap().take();
    let (_proj_done_guard, result, outcome): (
        Option<ProjectionSlotGuard>,
        InjectResult<()>,
        BusTurnOutcome,
    ) = match drain {
        // Live path: keep `_abort_drain` armed across `handle.await` so aborting the caller while
        // the service sink is held still aborts the drain task instead of leaking orphan output.
        Some(handle) => {
            let slot = handle.await.ok();
            *drain_abort.lock().unwrap() = None;
            let (res, outcome) = match inject_res {
                Ok(outcome) => (Ok(()), outcome),
                Err(e) => (Err(e.into_inject_error(&recipient)), BusTurnOutcome::Failed),
            };
            (slot, res, outcome)
        }
        // Fallback (mock / no live engine): reserve FIFO projection slot now, wait predecessor,
        // emit DirectDrive `user_input`, then drain the whole buffer at turn-end.
        None => {
            let mut slot = projection_tail.reserve();
            slot.wait_for_predecessor().await;
            if source == InjectSource::DirectDrive {
                let client_message_id = direct_prompt_id_for_fallback
                    .unwrap_or_else(|| format!("acp_prompt_{}", uuid::Uuid::new_v4().simple()));
                events
                    .emit(WsEvent::AgentUpdate {
                        session_id: recipient.clone(),
                        kind: AgentUpdateKind::UserInput,
                        data: serde_json::json!({
                            "text": prompt,
                            "clientMessageId": client_message_id,
                        }),
                    })
                    .await;
            }
            let (res, outcome) = match inject_res {
                Ok(outcome) => {
                    let drained = adapter
                        .stream_updates()
                        .await
                        .map_err(|e| InjectError::Contract(e.to_contract_error()));
                    match drained {
                        Ok(events_vec) => {
                            for ev in events_vec {
                                observe_turn_text(&captured_text, &ev);
                                events
                                    .emit(WsEvent::AgentUpdate {
                                        session_id: recipient.clone(),
                                        kind: ev.kind,
                                        data: ev.data,
                                    })
                                    .await;
                            }
                            (Ok(()), outcome)
                        }
                        Err(e) => (Err(e), BusTurnOutcome::Failed),
                    }
                }
                Err(e) => (Err(e.into_inject_error(&recipient)), BusTurnOutcome::Failed),
            };
            (Some(slot), res, outcome)
        }
    };

    // TURN-END marker: the reply is complete (StopReason / quiescence). Emit it ALWAYS — success or
    // error — so the web console closes its streaming row (the gateway maps this to AG-UI
    // `RUN_FINISHED`). Skip only on pre-write `Deferred`, where no turn ever started.
    if !matches!(result, Err(InjectError::Deferred { .. })) {
        let turn_end_data = if outcome == BusTurnOutcome::Cancelled {
            serde_json::json!({
                "status": "cancelled",
                "reason": "cancelled",
            })
        } else {
            serde_json::json!({})
        };
        events
            .emit(WsEvent::AgentUpdate {
                session_id: recipient.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: turn_end_data,
            })
            .await;
    }
    let final_text = std::mem::take(&mut *captured_text.lock().unwrap());
    (result, outcome, final_text)
}

fn stream_event_from_observed_update(event: WsEvent) -> Result<StreamEvent, ContractError> {
    match event {
        WsEvent::AgentUpdate { kind, data, .. } => Ok(StreamEvent { kind, data }),
        _ => Err(ContractError {
            code: -32602,
            message: "observed inject requires an agent.update accepted event".into(),
        }),
    }
}

#[async_trait]
impl nexus_contracts::AcpSessionPort for Agent {
    async fn attach_acp_bootstrap(
        &self,
        _caller: &nexus_contracts::Caller,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpBootstrapAttachment> {
        self.attach_initial_bootstrap(target).await
    }
    /// Trusted kernel callers establish channel authorization before entry. This
    /// seam checks current authoritative identity/binding, never project labels.
    async fn attach_acp(
        &self,
        caller: &nexus_contracts::Caller,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        use nexus_contracts::AcpPortError;
        let identity = self
            .identity
            .resolve("", &target.agent_id.to_string())
            .await
            .map_err(|_| AcpPortError::InvalidTarget)?;
        if identity.agent_id.as_ref() != Some(&target.agent_id)
            || identity.session != target.runtime_id
            || identity.session != target.session_id
        {
            return Err(AcpPortError::InvalidTarget);
        }
        let (adapter, binding) = {
            let sessions = self.sessions.lock().unwrap();
            let entry = sessions
                .get(&target.session_id)
                .filter(|e| e.ready())
                .ok_or(AcpPortError::StaleBinding)?;
            (entry.adapter.clone(), entry.binding.clone())
        };
        let observation = AcpPrimaryObservation::new(
            self.events.clone(),
            target.clone(),
            caller,
            binding.clone(),
            self.active_turns.clone(),
        );
        let attachment = adapter.attach_acp_observed(target, observation).await?;
        let accepted = {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(entry) = sessions
                .get_mut(&target.session_id)
                .filter(|e| e.ready() && Arc::ptr_eq(&e.binding, &binding))
            {
                if let Some(old) = entry.acp_sender.replace(attachment.sender()) {
                    old.revoke();
                }
                true
            } else {
                false
            }
        };
        if !accepted {
            attachment.close().await?;
            return Err(AcpPortError::StaleBinding);
        }
        Ok(attachment)
    }
}

#[async_trait]
impl AgentTurnExecutionPort for Agent {
    async fn inject_turn(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
    ) -> Result<(), ContractError> {
        // Bus path: render the drained batch (`<nexus-batch>` / plain-human-DM exception) and inject
        // it, relaying the reply as tagged `agent.update`s. OUTBOUND is never scraped from prose — an
        // agent sends explicitly via its `nexus` CLI/MCP. Shared inject+relay core below.
        // Source=Bus: suppress the transport-local `user_input` echo. The observed path below owns
        // the session-visible bus-input projection.
        self.inject_and_relay(
            recipient,
            render_injected_turn_for(batch, &recipient.0),
            InjectSource::Bus,
            None,
            Some(batch),
        )
        .await
        .map_err(ContractError::from)
    }

    async fn inject_turn_observed(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        _events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> InjectResult<()> {
        let accepted_event = stream_event_from_observed_update(accepted_event)?;
        self.inject_and_relay(
            recipient,
            render_injected_turn_for(batch, &recipient.0),
            InjectSource::Bus,
            Some(accepted_event),
            Some(batch),
        )
        .await
    }

    /// Overrides the trait default (`None`) so the heartbeat keeper gets a real answer instead of
    /// treating every ACP session as "unknown liveness" and re-stamping dead sessions as online
    /// (the zombie-presence bug fixed for tmux). Returns `Some(true)` when the session is
    /// registered and non-errored, `Some(false)` otherwise.
    ///
    /// **Limitation:** `is_live` checks the session registry (registered + non-errored), not the
    /// actual ACP subprocess. A *hung* child that hasn't yet errored will still report `Some(true)`.
    /// This is a partial probe — materially better than `None` for catching closed/errored sessions.
    fn is_harness_alive(&self, recipient: &SessionId) -> Option<bool> {
        Some(self.is_live(recipient))
    }

    fn check_prompt_readiness(&self, recipient: &SessionId) -> nexus_contracts::PromptReadiness {
        let sessions = self.sessions.lock().unwrap();
        let Some(entry) = sessions.get(recipient) else {
            return nexus_contracts::PromptReadiness::NotReady(
                "acp_session_not_registered".into(),
            );
        };
        if !entry.ready() {
            return nexus_contracts::PromptReadiness::NotReady("acp_session_not_ready".into());
        }
        if !entry.adapter.is_alive() {
            return nexus_contracts::PromptReadiness::NotReady("acp_adapter_dead".into());
        }
        nexus_contracts::PromptReadiness::Ready
    }

    async fn prompt(&self, recipient: &SessionId, text: String) -> Result<(), ContractError> {
        // DIRECT Agent Session prompt: inject the operator's text straight into the ACP session,
        // BYPASSING the bus (no inbox, no membership). Plain text — exactly what the operator typed,
        // AionUi-style. The reply streams back as `agent.update` (→ AG-UI via the gateway's observe).
        //
        // FIRE-AND-FORGET: resolve the adapter NOW (so a dead/errored session fails the send
        // immediately), then spawn the inject+relay and return at once. The operator's send returns
        // in milliseconds — the reply arrives later over the live channel/observe, no waiting for
        // turn-end (this is why AionUi has no perceptible send latency; we match it).
        let (adapter, projection_tail) =
            self.adapter_and_projection_for(recipient).map_err(|e| {
                tracing::error!(
                    target: "nexus_agent::inject",
                    session = %recipient, error = %e,
                    "no usable adapter for session; DM not dispatched"
                );
                to_contract(e)
            })?;
        let events = self.events.clone();
        let recipient = recipient.clone();
        let active_turn = self.active_turns.begin(&recipient);
        // Source=DirectDrive: the operator's typed input is echoed as `user_input` on the session
        // stream so the web console and `nexus attach` TUI mirror each other.
        tokio::spawn(async move {
            let _active_turn = active_turn;
            let _ = relay_turn(
                adapter,
                events,
                recipient,
                text,
                InjectSource::DirectDrive,
                None,
                projection_tail,
                None,
                None,
            )
            .await;
        });
        Ok(())
    }

    async fn prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> Result<(), ContractError> {
        // Validate the event kind but retain the exact caller-supplied session envelope.
        stream_event_from_observed_update(accepted_event.clone())?;
        let (adapter, projection_tail) = self
            .adapter_and_projection_for(recipient)
            .map_err(to_contract)?;
        let active_turn = self.active_turns.begin(recipient);
        let updates = adapter
            .inject_completion_observed(text)
            .await
            .map_err(|error| error.into_contract_error(recipient))?;
        // Reserve FIFO projection slot synchronously before releasing active_turn so a subsequent
        // acceptance turn cannot interleave with this completion-bound turn's projection.
        let mut proj_slot = projection_tail.reserve();
        // A successful correlated response ends protocol work, independently of projection.
        drop(active_turn);
        proj_slot.wait_for_predecessor().await;
        // Completion-bound, not early acceptance: the supplied sink must finish before any
        // retained output is published through the service's (possibly different) sink.
        events.emit(accepted_event).await;
        for update in updates {
            self.events
                .emit(WsEvent::AgentUpdate {
                    session_id: recipient.clone(),
                    kind: update.kind,
                    data: update.data,
                })
                .await;
        }
        self.events
            .emit(WsEvent::AgentUpdate {
                session_id: recipient.clone(),
                kind: AgentUpdateKind::TurnEnd,
                data: serde_json::json!({}),
            })
            .await;
        Ok(())
    }

    /// ACP Claude, Codex, and Antigravity each use Nexus's ordered main-turn queue. An ACP
    /// adapter's explicit cancel/steer support must not turn ordinary mail into cancellation.
    fn busy_input_behavior(&self, _recipient: &SessionId) -> nexus_contracts::BusyInputBehavior {
        nexus_contracts::BusyInputBehavior::NexusMainTurnQueue
    }

    /// Hold bus-inbox draining during the brief bounded window while a freshly launched session's
    /// EventLoop is already live and its initial prompt is being handed over.
    fn bus_delivery_held(&self, recipient: &SessionId) -> bool {
        self.initial_prompt_bus_holds.is_held(recipient)
    }

    /// Dispatch's choice for interrupt-timed bus input while a turn runs. Headless ACP adapters
    /// have no native input queue: advertising `InterruptAndSend` here causes `EventLoop` to emit
    /// `session/cancel` on every incoming bus DM/thread message, aborting in-flight tool calls and
    /// killing background subagents. Wait for the turn boundary instead (matching
    /// `PtyTransport::steer_capability` for non-queued harnesses); explicit operator steer still
    /// reads `observe_turn()` / `adapter.steer_capability()` and uses `steer_observed()`, and
    /// explicit Stop uses `stop_active_turn()`.
    fn steer_capability(&self, recipient: &SessionId) -> SteerCapability {
        match self
            .adapter_for(recipient)
            .map(|adapter| adapter.steer_capability())
        {
            Ok(SteerCapability::NativeSteer) => SteerCapability::NativeSteer,
            _ => SteerCapability::None,
        }
    }

    async fn acp_state(&self, recipient: &SessionId) -> Result<serde_json::Value, ContractError> {
        let entry = self
            .sessions
            .lock()
            .unwrap()
            .get(recipient)
            .cloned()
            .ok_or_else(|| ContractError {
                code: nexus_contracts::codes::NOT_FOUND,
                message: "no bound native adapter".into(),
            })?;
        let response = entry.adapter.acp_state().await?;
        let current = self.sessions.lock().unwrap();
        if !current
            .get(recipient)
            .is_some_and(|live| live.ready() && Arc::ptr_eq(&live.binding, &entry.binding))
        {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "adapter binding changed during state read".into(),
            });
        }
        Ok(response)
    }

    async fn acp_call(
        &self,
        recipient: &SessionId,
        method: &str,
        mut params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        let entry = self
            .sessions
            .lock()
            .unwrap()
            .get(recipient)
            .filter(|entry| entry.ready())
            .cloned()
            .ok_or_else(|| ContractError {
                code: nexus_contracts::codes::NOT_FOUND,
                message: "no bound native adapter".into(),
            })?;
        if params["sessionId"] != recipient.0 {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "params.sessionId must match the public Nexus session".into(),
            }
            .into());
        }
        let native = entry
            .adapter
            .acp_session_id()
            .await
            .ok_or_else(|| ContractError {
                code: nexus_contracts::codes::METHOD_NOT_FOUND,
                message: "no native ACP session".into(),
            })?;
        params["sessionId"] = serde_json::json!(native);
        {
            let current = self.sessions.lock().unwrap();
            if !current
                .get(recipient)
                .is_some_and(|live| live.ready() && Arc::ptr_eq(&live.binding, &entry.binding))
            {
                return Err(ContractError {
                    code: nexus_contracts::codes::INVALID_PARAMS,
                    message: "adapter binding changed before call".into(),
                }
                .into());
            }
        }
        let response = entry.adapter.acp_call(method, params).await?;
        let current = self.sessions.lock().unwrap();
        if !current
            .get(recipient)
            .is_some_and(|live| live.ready() && Arc::ptr_eq(&live.binding, &entry.binding))
        {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "adapter binding changed during call".into(),
            }
            .into());
        }
        Ok(response)
    }

    fn active_turn_sessions(&self) -> Vec<SessionId> {
        let mut sessions = self.active_turns.sessions();
        let bound = self.sessions.lock().unwrap();
        for (sid, entry) in bound.iter() {
            if entry.ready() && entry.adapter.is_turn_busy() {
                sessions.push(sid.clone());
            }
        }
        sessions.sort_by(|left, right| left.0.cmp(&right.0));
        sessions.dedup();
        sessions
    }

    fn observe_turn(&self, recipient: &SessionId) -> nexus_contracts::TurnObservation {
        let mut obs = self
            .adapter_for(recipient)
            .map(|adapter| {
                let mut o = adapter.observe_turn();
                if adapter.is_turn_busy() && o.state != nexus_contracts::TurnState::NativeOpen {
                    o.state = nexus_contracts::TurnState::NativeOpen;
                }
                o
            })
            .unwrap_or_else(|_| nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::Unavailable,
                ..Default::default()
            });
        // T-1864: any active turn tracked by AgentService (Codex, Claude, or agy ACP) must
        // report NativeOpen so presence reconciliation never drops busy -> online mid-turn.
        if self.active_turns.sessions().iter().any(|s| s == recipient)
            && obs.state != nexus_contracts::TurnState::NativeOpen
        {
            obs.state = nexus_contracts::TurnState::NativeOpen;
        }
        obs
    }

    fn is_idle_for_queue(&self, recipient: &SessionId) -> bool {
        if self.active_turns.sessions().iter().any(|s| s == recipient) {
            return false;
        }
        self.adapter_for(recipient)
            .map(|adapter| !adapter.is_turn_busy() && adapter.is_idle_for_teardown())
            .unwrap_or(false)
    }

    async fn wait_for_turn_completion(&self, recipient: &SessionId) -> Result<(), ContractError> {
        self.active_turns.wait_for_completion(recipient).await;
        if let Ok(adapter) = self.adapter_for(recipient) {
            if adapter.is_turn_busy() {
                adapter.wait_for_turn_idle().await;
            }
        }
        Ok(())
    }

    async fn submit_prompt_for_acceptance(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
        fence: Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        use nexus_contracts::ports::PromptAcceptanceOutcome;

        if let Err(error) = stream_event_from_observed_update(accepted_event.clone()) {
            return PromptAcceptanceOutcome::RejectedBeforeWrite(error);
        }
        let (adapter, captured_binding) = {
            let sessions = self.sessions.lock().unwrap();
            let Some(entry) = sessions.get(recipient) else {
                return PromptAcceptanceOutcome::RejectedBeforeWrite(to_contract(
                    AgentError::NoSession(recipient.0.clone()),
                ));
            };
            if !entry.ready() {
                return PromptAcceptanceOutcome::RejectedBeforeWrite(to_contract(
                    AgentError::Adapter(format!(
                        "session {} is errored (adapter not open); message held",
                        recipient.0
                    )),
                ));
            }
            (entry.adapter.clone(), entry.binding.clone())
        };

        struct AgentSessionScope {
            agent: Agent,
            recipient: SessionId,
            captured_binding: Arc<SessionBinding>,
            caller_events: Arc<dyn EventSink>,
            accepted_event: Option<WsEvent>,
        }

        struct AgentHandoffCommit<'a> {
            agent: &'a Agent,
            recipient: &'a SessionId,
            projection_tail: &'a ProjectionTail,
            caller_events: Arc<dyn EventSink>,
            accepted_event: Option<WsEvent>,
        }

        impl SessionHandoffCommit for AgentHandoffCommit<'_> {
            fn commit_and_spawn_projection(
                &mut self,
                mut relay_rx: tokio::sync::mpsc::UnboundedReceiver<StreamEvent>,
                proj_cmd_rx: tokio::sync::oneshot::Receiver<ProjectionCommand>,
                native_done_rx: tokio::sync::oneshot::Receiver<TurnTerminalOutcome>,
            ) -> ActiveTurnGuard {
                let active_turn = self.agent.active_turns.begin(self.recipient);
                let mut proj_slot = self.projection_tail.reserve();
                let start_gate = self
                    .agent
                    .next_projection_gates
                    .lock()
                    .unwrap()
                    .remove(self.recipient);
                let session_id = self.recipient.clone();
                let caller_events = self.caller_events.clone();
                let service_events = self.agent.events.clone();
                let accepted_event = self.accepted_event.take().expect("accepted_event once");

                let handle = tokio::spawn(async move {
                    if let Some(gate) = start_gate {
                        let _ = gate.await;
                    }
                    match proj_cmd_rx.await {
                        Ok(ProjectionCommand::Start) => {
                            proj_slot.wait_for_predecessor().await;
                            caller_events.emit(accepted_event).await;
                            // Coalesce bursty contiguous text/thinking deltas within a short
                            // streaming frame window while preserving exact ordering around
                            // tool calls, blockId boundaries, metadata-bearing events, and TurnEnd.
                            const STREAM_DELTA_COALESCE_WINDOW: std::time::Duration =
                                std::time::Duration::from_millis(35);
                            const STREAM_DELTA_COALESCE_MAX_BYTES: usize = 4096;

                            fn extract_coalesceable_delta(
                                ev: &StreamEvent,
                            ) -> Option<(AgentUpdateKind, Option<String>, Option<String>, &str)>
                            {
                                if !matches!(
                                    ev.kind,
                                    AgentUpdateKind::Text | AgentUpdateKind::Thinking
                                ) {
                                    return None;
                                }
                                let obj = ev.data.as_object()?;
                                let text = obj.get("text")?.as_str()?;
                                let mut item_id: Option<String> = None;
                                let mut block_id: Option<String> = None;
                                for (key, value) in obj {
                                    match key.as_str() {
                                        "text" => {}
                                        "itemId" => match value {
                                            serde_json::Value::String(id) => {
                                                item_id = Some(id.clone());
                                            }
                                            serde_json::Value::Null => {}
                                            _ => return None,
                                        },
                                        "blockId" => match value {
                                            serde_json::Value::String(id) => {
                                                block_id = Some(id.clone());
                                            }
                                            serde_json::Value::Null => {}
                                            _ => return None,
                                        },
                                        _ => return None,
                                    }
                                }
                                Some((ev.kind.clone(), item_id, block_id, text))
                            }

                            async fn flush_coalesced(
                                pending: &mut Option<(
                                    AgentUpdateKind,
                                    Option<String>,
                                    Option<String>,
                                    String,
                                )>,
                                flush_deadline: &mut Option<tokio::time::Instant>,
                                service_events: &Arc<dyn EventSink>,
                                session_id: &SessionId,
                            ) {
                                if let Some((kind, item_id, block_id, text)) = pending.take() {
                                    *flush_deadline = None;
                                    let mut obj = serde_json::Map::with_capacity(3);
                                    obj.insert("text".into(), serde_json::Value::String(text));
                                    if let Some(id) = item_id {
                                        obj.insert("itemId".into(), serde_json::Value::String(id));
                                    }
                                    if let Some(id) = block_id {
                                        obj.insert("blockId".into(), serde_json::Value::String(id));
                                    }
                                    service_events
                                        .emit(WsEvent::AgentUpdate {
                                            session_id: session_id.clone(),
                                            kind,
                                            data: serde_json::Value::Object(obj),
                                        })
                                        .await;
                                }
                            }

                            let mut pending: Option<(
                                AgentUpdateKind,
                                Option<String>,
                                Option<String>,
                                String,
                            )> = None;
                            let mut flush_deadline: Option<tokio::time::Instant> = None;
                            loop {
                                let next_ev = if let Some(deadline) = flush_deadline {
                                    tokio::select! {
                                        biased;
                                        ev = relay_rx.recv() => Some(ev),
                                        () = tokio::time::sleep_until(deadline) => None,
                                    }
                                } else {
                                    Some(relay_rx.recv().await)
                                };
                                match next_ev {
                                    None => {
                                        flush_coalesced(
                                            &mut pending,
                                            &mut flush_deadline,
                                            &service_events,
                                            &session_id,
                                        )
                                        .await;
                                    }
                                    Some(None) => {
                                        flush_coalesced(
                                            &mut pending,
                                            &mut flush_deadline,
                                            &service_events,
                                            &session_id,
                                        )
                                        .await;
                                        break;
                                    }
                                    Some(Some(ev)) => {
                                        if let Some((kind, item_id, block_id, text)) =
                                            extract_coalesceable_delta(&ev)
                                        {
                                            let can_merge = pending.as_ref().is_some_and(
                                                |(p_kind, p_item, p_block, _)| {
                                                    *p_kind == kind
                                                        && *p_item == item_id
                                                        && *p_block == block_id
                                                },
                                            );
                                            if can_merge {
                                                let should_flush = {
                                                    let (_, _, _, p_text) =
                                                        pending.as_mut().expect("pending checked");
                                                    p_text.push_str(text);
                                                    p_text.len() >= STREAM_DELTA_COALESCE_MAX_BYTES
                                                        || flush_deadline.is_some_and(|d| {
                                                            tokio::time::Instant::now() >= d
                                                        })
                                                };
                                                if should_flush {
                                                    flush_coalesced(
                                                        &mut pending,
                                                        &mut flush_deadline,
                                                        &service_events,
                                                        &session_id,
                                                    )
                                                    .await;
                                                }
                                            } else {
                                                flush_coalesced(
                                                    &mut pending,
                                                    &mut flush_deadline,
                                                    &service_events,
                                                    &session_id,
                                                )
                                                .await;
                                                if text.len() >= STREAM_DELTA_COALESCE_MAX_BYTES {
                                                    pending = Some((
                                                        kind,
                                                        item_id,
                                                        block_id,
                                                        text.to_owned(),
                                                    ));
                                                    flush_coalesced(
                                                        &mut pending,
                                                        &mut flush_deadline,
                                                        &service_events,
                                                        &session_id,
                                                    )
                                                    .await;
                                                } else {
                                                    pending = Some((
                                                        kind,
                                                        item_id,
                                                        block_id,
                                                        text.to_owned(),
                                                    ));
                                                    flush_deadline = Some(
                                                        tokio::time::Instant::now()
                                                            + STREAM_DELTA_COALESCE_WINDOW,
                                                    );
                                                }
                                            }
                                        } else {
                                            flush_coalesced(
                                                &mut pending,
                                                &mut flush_deadline,
                                                &service_events,
                                                &session_id,
                                            )
                                            .await;
                                            service_events
                                                .emit(WsEvent::AgentUpdate {
                                                    session_id: session_id.clone(),
                                                    kind: ev.kind,
                                                    data: ev.data,
                                                })
                                                .await;
                                        }
                                    }
                                }
                            }
                            let turn_end_data = match native_done_rx.await {
                                Ok(TurnTerminalOutcome::Ok) => serde_json::json!({}),
                                Ok(TurnTerminalOutcome::Error {
                                    reason,
                                    code,
                                    message,
                                }) => serde_json::json!({
                                    "outcome": "error",
                                    "reason": reason.as_str(),
                                    "code": code,
                                    "message": message,
                                }),
                                Err(_) => serde_json::json!({
                                    "outcome": "error",
                                    "reason": "disconnected",
                                    "code": nexus_contracts::codes::INTERNAL_ERROR,
                                    "message": "ACP turn supervisor terminated unexpectedly",
                                }),
                            };
                            service_events
                                .emit(WsEvent::AgentUpdate {
                                    session_id,
                                    kind: AgentUpdateKind::TurnEnd,
                                    data: turn_end_data,
                                })
                                .await;
                        }
                        Ok(ProjectionCommand::WriteUncertainError {
                            reason,
                            code,
                            message,
                        }) => {
                            // Never bypass Turn N-1's projection or emit a fake UserInput.
                            proj_slot.wait_for_predecessor().await;
                            service_events
                                .emit(WsEvent::AgentUpdate {
                                    session_id,
                                    kind: AgentUpdateKind::TurnEnd,
                                    data: serde_json::json!({
                                        "outcome": "error",
                                        "reason": reason.as_str(),
                                        "code": code,
                                        "message": message,
                                    }),
                                })
                                .await;
                        }
                        Err(_) => {
                            proj_slot.wait_for_predecessor().await;
                            service_events
                                .emit(WsEvent::AgentUpdate {
                                    session_id,
                                    kind: AgentUpdateKind::TurnEnd,
                                    data: serde_json::json!({
                                        "outcome": "error",
                                        "reason": "disconnected",
                                        "code": nexus_contracts::codes::DELIVERY_UNCERTAIN,
                                        "message": "ACP prompt transport closed before write confirmation",
                                    }),
                                })
                                .await;
                        }
                    }
                    drop(proj_slot);
                });
                self.agent.record_projection_handle(handle);
                active_turn
            }
        }

        impl SessionAcceptanceScope for AgentSessionScope {
            fn with_verified_session(
                &mut self,
                f: &mut dyn FnMut(&mut dyn SessionHandoffCommit) -> Result<(), ContractError>,
            ) -> Result<(), ContractError> {
                let sessions = self.agent.sessions.lock().unwrap();
                let Some(entry) = sessions.get(&self.recipient) else {
                    return Err(to_contract(AgentError::NoSession(self.recipient.0.clone())));
                };
                if !entry.ready() || !Arc::ptr_eq(&entry.binding, &self.captured_binding) {
                    return Err(ContractError {
                        code: nexus_contracts::codes::INVALID_PARAMS,
                        message: "adapter binding changed before prompt acceptance".into(),
                    });
                }
                let mut handoff = AgentHandoffCommit {
                    agent: &self.agent,
                    recipient: &self.recipient,
                    projection_tail: &entry.projection_tail,
                    caller_events: self.caller_events.clone(),
                    accepted_event: self.accepted_event.take(),
                };
                f(&mut handoff)
            }
        }

        let scope = Box::new(AgentSessionScope {
            agent: self.clone(),
            recipient: recipient.clone(),
            captured_binding,
            caller_events: events,
            accepted_event: Some(accepted_event),
        });
        adapter
            .submit_prompt_for_acceptance(text, fence, scope)
            .await
    }

    async fn flush_pending_projections(&self, timeout: std::time::Duration) {
        // Cancellation-safe guard (R3): if an outer timeout (e.g. main.rs graceful_drain) cancels
        // this future mid-wait, immediately abort every unfinished projection task AND return its
        // handle to `pending_projections` so no emitter is detached and a subsequent flush still
        // joins it deterministically.
        struct PendingFlushGuard<'a> {
            registry: &'a Mutex<Vec<tokio::task::JoinHandle<()>>>,
            handles: Vec<Option<tokio::task::JoinHandle<()>>>,
        }
        impl Drop for PendingFlushGuard<'_> {
            fn drop(&mut self) {
                let mut remaining = Vec::new();
                for slot in &mut self.handles {
                    if let Some(handle) = slot.take() {
                        if !handle.is_finished() {
                            handle.abort();
                            remaining.push(handle);
                        }
                    }
                }
                if !remaining.is_empty() {
                    self.registry.lock().unwrap().extend(remaining);
                }
            }
        }

        let handles: Vec<Option<tokio::task::JoinHandle<()>>> = {
            let mut pending = self.pending_projections.lock().unwrap();
            pending.retain(|h| !h.is_finished());
            std::mem::take(&mut *pending)
                .into_iter()
                .map(Some)
                .collect()
        };
        if handles.is_empty() {
            return;
        }
        let mut guard = PendingFlushGuard {
            registry: &self.pending_projections,
            handles,
        };
        let wait_all = futures::future::join_all(guard.handles.iter_mut().map(|slot| async move {
            if let Some(handle) = slot.as_mut() {
                let _ = handle.await;
                *slot = None;
            }
        }));
        if tokio::time::timeout(timeout, wait_all).await.is_err() {
            // Bounded shutdown cleanup (R3): explicitly abort and join every unfinished
            // projection task rather than dropping/detaching its JoinHandle. ProjectionSlotGuard
            // preserves predecessor dependence across aborts (R2).
            for slot in &guard.handles {
                if let Some(handle) = slot.as_ref() {
                    handle.abort();
                }
            }
            for slot in &mut guard.handles {
                if let Some(handle) = slot.take() {
                    let _ = handle.await;
                }
            }
        }
    }

    async fn interrupt_active_turn(&self, recipient: &SessionId) -> Result<(), ContractError> {
        self.adapter_for(recipient)
            .map_err(to_contract)?
            .interrupt_active_turn()
            .await
            .map_err(|error| error.to_contract_error())
    }

    async fn stop_active_turn(
        &self,
        recipient: &SessionId,
        _mode: nexus_contracts::ports::StopMode,
    ) -> Result<(), ContractError> {
        self.adapter_for(recipient)
            .map_err(to_contract)?
            .stop_active_turn()
            .await
            .map_err(|error| error.to_contract_error())
    }

    async fn compact(&self, recipient: &SessionId) -> Result<(), ContractError> {
        let adapter = self.adapter_for(recipient).map_err(to_contract)?;
        struct AbortDrainOnDrop(Arc<Mutex<Option<tokio::task::AbortHandle>>>);
        impl Drop for AbortDrainOnDrop {
            fn drop(&mut self) {
                if let Some(handle) = self.0.lock().unwrap().take() {
                    handle.abort();
                }
            }
        }
        let drain_slot: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>> =
            Arc::new(Mutex::new(None));
        let drain_abort = Arc::new(Mutex::new(None));
        let _abort_drain = AbortDrainOnDrop(Arc::clone(&drain_abort));
        let on_turn_owned = {
            let drain_slot = Arc::clone(&drain_slot);
            let drain_abort = Arc::clone(&drain_abort);
            let events = Arc::clone(&self.events);
            let session_id = recipient.clone();
            Box::new(
                move |mut rx: tokio::sync::mpsc::UnboundedReceiver<StreamEvent>| {
                    let handle = tokio::spawn(async move {
                        while let Some(ev) = rx.recv().await {
                            if ev.kind == AgentUpdateKind::Compaction {
                                events
                                    .emit(WsEvent::AgentUpdate {
                                        session_id: session_id.clone(),
                                        kind: ev.kind,
                                        data: ev.data,
                                    })
                                    .await;
                            }
                        }
                    });
                    *drain_abort.lock().unwrap() = Some(handle.abort_handle());
                    *drain_slot.lock().unwrap() = Some(handle);
                },
            )
        };

        let result = adapter
            .compact_with_owned_live_relay(on_turn_owned)
            .await
            .map_err(|error| error.into_contract_error(recipient));

        let drain = drain_slot.lock().unwrap().take();
        if let Some(handle) = drain {
            let _ = handle.await;
            *drain_abort.lock().unwrap() = None;
        }
        result
    }

    async fn queue_prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> Result<nexus_contracts::BusPromptAdmission, ContractError> {
        use crate::adapter::{NativeSteerError, NativeSteerOutcome};

        let accepted_stream = stream_event_from_observed_update(accepted_event.clone())?;
        let adapter = self.adapter_for(recipient).map_err(to_contract)?;
        if adapter.steer_capability() != SteerCapability::NativeSteer {
            return Err(ContractError {
                code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
                message: "adapter does not support native mid-turn steering".into(),
            });
        }
        match adapter.steer_active_turn(text).await {
            Ok(NativeSteerOutcome::Injected | NativeSteerOutcome::StartedNewTurn) => {
                if !adapter.relay_mid_turn_user_input(accepted_stream) {
                    events.emit(accepted_event).await;
                }
                Ok(nexus_contracts::BusPromptAdmission::Submitted)
            }
            Ok(NativeSteerOutcome::PromptRequired) => Err(ContractError {
                code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
                message: "no active turn to steer; retry on idle boundary".into(),
            }),
            Err(NativeSteerError::Unsupported) => Err(ContractError {
                code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
                message: "adapter refused _session/steering as unsupported; falling back to turn boundary".into(),
            }),
            Err(NativeSteerError::RejectedBeforeWrite(error)) => Err(error),
            Err(NativeSteerError::Uncertain(message)) => Err(ContractError {
                code: nexus_contracts::codes::DELIVERY_UNCERTAIN,
                message,
            }),
        }
    }

    async fn steer_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> Result<SteerResponse, ContractError> {
        use crate::adapter::{NativeSteerError, NativeSteerOutcome};

        let accepted_stream = stream_event_from_observed_update(accepted_event.clone())?;
        let adapter = self.adapter_for(recipient).map_err(to_contract)?;
        if adapter.steer_capability() == SteerCapability::NativeSteer {
            match adapter.steer_active_turn(text.clone()).await {
                Ok(NativeSteerOutcome::Injected | NativeSteerOutcome::StartedNewTurn) => {
                    if !adapter.relay_mid_turn_user_input(accepted_stream) {
                        events.emit(accepted_event).await;
                    }
                    return Ok(SteerResponse {
                        session_id: Some(recipient.clone()),
                        accepted: true,
                        delivery: SteerDelivery::Steered,
                        turn_id: None,
                    });
                }
                Ok(NativeSteerOutcome::PromptRequired) => {
                    return Err(ContractError {
                        code: nexus_contracts::codes::ACTIVE_TURN_REQUIRED,
                        message: "no active turn to steer".into(),
                    });
                }
                Err(NativeSteerError::Unsupported) => {
                    // Adapter returned -32601 (zero side effect) and latched unsupported.
                    // Fall through to InterruptAndSend only if the adapter still offers it.
                }
                Err(NativeSteerError::RejectedBeforeWrite(error)) => return Err(error),
                Err(NativeSteerError::Uncertain(message)) => {
                    return Err(ContractError {
                        code: nexus_contracts::codes::DELIVERY_UNCERTAIN,
                        message,
                    });
                }
            }
        }
        if adapter.steer_capability() != SteerCapability::InterruptAndSend {
            return Err(ContractError {
                code: nexus_contracts::codes::METHOD_NOT_FOUND,
                message: "this ACP adapter does not support active-turn redirect".into(),
            });
        }
        adapter
            .interrupt_active_turn()
            .await
            .map_err(|error| error.to_contract_error())?;
        // Keep the durable redirect command in `started` until the replacement turn completes.
        // `AcpEngine` serializes this prompt behind the cancelled turn while allowing the cancel
        // notification to use the same connection concurrently.
        self.inject_and_relay(
            recipient,
            text,
            InjectSource::Bus,
            Some(accepted_stream),
            None,
        )
        .await
        .map_err(ContractError::from)?;
        Ok(SteerResponse {
            session_id: None,
            accepted: true,
            delivery: SteerDelivery::InterruptedAndStarted,
            turn_id: None,
        })
    }

    async fn launch(&self, req: SpawnRequest) -> Result<SpawnResponse, ContractError> {
        let session = nexus_common::new_session_id();
        let name = req.name.clone().unwrap_or_else(|| session.0.clone());
        // The bare port (mock-seam fallback) carries the project on the request, if any; the daemon's
        // `launch_agent` uses `open_session_for` with the resolved caller project instead.
        let project = req.project.clone().unwrap_or_default();

        // Mint the adapter (factory always exists for a known harness).
        let resolved_memory = self.resolve_agent_memory(&[], Some(req.kind.as_str()));
        let mut env = Self::merge_resolved_memory_env(&resolved_memory, Vec::new());
        ensure_session_id_env(&mut env, &session);
        let adapter = self
            .registry
            .get(
                &req.kind,
                LaunchCtx {
                    cwd: req.cwd.clone(),
                    env,
                    memory_limits: resolved_memory.scope_limits(),
                    env_remove: resolved_memory.unset_env,
                    launch_config: req.launch_config.clone(),
                    ..Default::default()
                },
            )
            .map_err(to_contract)?;

        match adapter.open_session().await {
            Ok(()) => {
                self.bind_session(session.clone(), name.clone(), project, adapter, false);
                self.events
                    .emit(WsEvent::AgentSpawned {
                        session_id: session.clone(),
                        name: Some(name),
                        agent_id: None,
                    })
                    .await;
                Ok(SpawnResponse {
                    session_id: session,
                })
            }
            Err(e) => {
                // Init failure: kill any spawned child process tree first, then retain the
                // session (errored), surface agent.status=errored, and propagate the error (spec §11).
                adapter.kill().await;
                self.bind_session(session.clone(), name, project, adapter, true);
                self.events
                    .emit(WsEvent::AgentStatus {
                        session_id: session.clone(),
                        presence: Presence::Offline,
                        paused: false,
                    })
                    .await;
                Err(e.to_contract_error())
            }
        }
    }

    async fn remove(&self, req: RemoveRequest) -> Result<RemoveResponse, ContractError> {
        // Resolve the name → session (store retained), tear down the loop binding, emit removed.
        let caller = self.identity.resolve("", &req.name).await.ok();

        let mut removed_session: Option<SessionId> = None;
        // When kill=true we need the adapter handle BEFORE we remove the entry.  Capture it from
        // the session map then release the lock so we can call the async `kill()` outside.
        let mut kill_adapter: Option<Arc<dyn Adapter>> = None;
        let mut deferred_removed = Vec::new();
        {
            let mut sessions = self.sessions.lock().unwrap();
            // Prefer the resolved session id; else fall back to the name binding.
            if let Some(c) = &caller {
                if let Some(entry) = sessions.remove(&c.session) {
                    if let Some(deferred) = &entry.deferred {
                        deferred_removed.push(deferred.clone());
                    }
                    entry.close_observer();
                    if req.kill {
                        kill_adapter = Some(entry.adapter);
                    }
                    removed_session = Some(c.session.clone());
                }
            }
            if removed_session.is_none() {
                if let Some(sid) = sessions
                    .iter()
                    .find(|(_, e)| e.name == req.name)
                    .map(|(sid, _)| sid.clone())
                {
                    if let Some(entry) = sessions.remove(&sid) {
                        if let Some(deferred) = &entry.deferred {
                            deferred_removed.push(deferred.clone());
                        }
                        entry.close_observer();
                        if req.kill {
                            kill_adapter = Some(entry.adapter);
                        }
                    }
                    removed_session = Some(sid);
                }
            }
        }
        for deferred in deferred_removed {
            deferred.revoke();
        }

        // Terminate the harness process if requested. This runs AFTER releasing the sessions lock
        // (the adapter's kill is async and must not hold the mutex).
        if let Some(adapter) = kill_adapter {
            adapter.kill().await;
        }

        if let Some(sid) = removed_session {
            // Mark the session offline in the store so the read-view roster reflects the
            // removal immediately (otherwise `members` reports it online until the heartbeat
            // TTL lapses). Best-effort — a store hiccup must not fail the detach.
            let _ = self.identity.set_offline(&sid).await;
            self.events
                .emit(WsEvent::AgentRemoved {
                    session_id: sid,
                    name: Some(req.name.clone()),
                })
                .await;
            Ok(RemoveResponse {
                name: Some(req.name),
                status: "removed".into(),
            })
        } else {
            Ok(RemoveResponse {
                name: Some(req.name),
                status: "not_found".into(),
            })
        }
    }
}

/// Map an [`AgentError`] into a [`ContractError`] via the workspace error.
fn to_contract(e: AgentError) -> ContractError {
    nexus_common::NexusError::from(e).to_contract_error()
}
