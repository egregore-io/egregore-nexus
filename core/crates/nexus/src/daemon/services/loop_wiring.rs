//! Per-session event-loop wiring and transport ownership.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use nexus_common::HookGatewayMode;
use nexus_contracts::ids::SessionId;
use nexus_contracts::{
    codes, AgentTurnExecutionPort, AutoReplyHookPort, BeforeAutoReplyAction, ContractError,
    EventSink, HookAction, HookBeforeAutoReplyRequest, HookBeforeAutoReplyResult,
    HookBeforeSendRequest, HookBeforeSendResult, HookEvaluationRequest, HookEvaluationResponse,
    InputHealth, MessageHookPort, PortResult,
};
use nexus_dispatch::{AgentRegistry, Bell, EventLoop, LoopDeps};
use nexus_store::types::NativeThreadBindingRow;
use nexus_store::Store;

use crate::daemon::services::presence::{PresenceWriter, TransportHandle};
use crate::daemon::stream_raw_writer::spawn_stream_raw_writer;

use crate::daemon::gateway_hook_bridge::{GatewayHookBridge, GatewayHookBridgeError};

/// Default `before_send` / `before_auto_reply` evaluation deadline in `Optional` mode.
/// Kept well below the 10 s IPC caller timeout (`DEFAULT_TIMEOUT` / `DEFAULT_IPC_TIMEOUT`)
/// so a stalled Gateway degrades to passthrough without failing IPC callers.
pub const DEFAULT_OPTIONAL_HOOK_TIMEOUT: Duration = Duration::from_secs(2);

/// Default `before_send` / `before_auto_reply` evaluation deadline in `Required` mode.
/// Kept strictly below the 10 s IPC caller timeout so callers receive a typed
/// `HOOK_GATEWAY_UNAVAILABLE` error instead of an opaque IPC timeout.
pub const DEFAULT_REQUIRED_HOOK_TIMEOUT: Duration = Duration::from_secs(8);

/// Concrete daemon adapter for the Gateway-owned `before_send` hook boundary.
pub struct GatewayMessageHookPort {
    bridge: Option<GatewayHookBridge>,
    mode: HookGatewayMode,
    timeout: Duration,
}

impl GatewayMessageHookPort {
    pub fn default_timeout_for(mode: HookGatewayMode) -> Duration {
        match mode {
            HookGatewayMode::Optional => DEFAULT_OPTIONAL_HOOK_TIMEOUT,
            HookGatewayMode::Required => DEFAULT_REQUIRED_HOOK_TIMEOUT,
        }
    }

    pub fn new(
        bridge: Option<GatewayHookBridge>,
        mode: HookGatewayMode,
        timeout: Duration,
    ) -> Self {
        Self {
            bridge,
            mode,
            timeout,
        }
    }

    fn unavailable_or_bypass(
        &self,
        request: HookBeforeSendRequest,
    ) -> PortResult<HookBeforeSendResult> {
        match self.mode {
            HookGatewayMode::Optional => Ok(passthrough_hook_result(request)),
            HookGatewayMode::Required => Err(ContractError {
                code: codes::HOOK_GATEWAY_UNAVAILABLE,
                message: "hook-capable Gateway is unavailable".into(),
            }),
        }
    }

    fn auto_reply_unavailable_or_bypass(
        &self,
        request: HookBeforeAutoReplyRequest,
        reason: &str,
    ) -> PortResult<HookBeforeAutoReplyResult> {
        match self.mode {
            HookGatewayMode::Optional => Ok(passthrough_auto_reply_result(request)),
            HookGatewayMode::Required => Err(ContractError {
                code: codes::HOOK_GATEWAY_UNAVAILABLE,
                message: reason.into(),
            }),
        }
    }
}

#[async_trait::async_trait]
impl MessageHookPort for GatewayMessageHookPort {
    async fn before_send(
        &self,
        request: HookBeforeSendRequest,
    ) -> PortResult<HookBeforeSendResult> {
        let Some(bridge) = &self.bridge else {
            return self.unavailable_or_bypass(request);
        };
        let retained = request.clone();
        let (evaluation, fail_closed) = bridge
            .evaluate_with_policy(
                HookEvaluationRequest::BeforeSend(request),
                self.timeout,
                self.timeout.max(DEFAULT_REQUIRED_HOOK_TIMEOUT),
            )
            .await;
        match evaluation {
            Ok(HookEvaluationResponse::BeforeSend(result)) => Ok(result),
            Ok(
                HookEvaluationResponse::AfterReceipt(_)
                | HookEvaluationResponse::BeforeAutoReply(_),
            ) => Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: "Gateway returned the wrong hook event result".into(),
            }),
            Err(GatewayHookBridgeError::NoActiveHooks(_)) => Ok(passthrough_hook_result(retained)),
            Err(
                GatewayHookBridgeError::Unavailable
                | GatewayHookBridgeError::UnsupportedEvent(_),
            ) => self.unavailable_or_bypass(retained),
            Err(
                GatewayHookBridgeError::Backpressure
                | GatewayHookBridgeError::Disconnected
                | GatewayHookBridgeError::TimedOut,
            ) if fail_closed => Err(ContractError {
                code: codes::HOOK_GATEWAY_UNAVAILABLE,
                message: "Gateway fail-closed before_send hook did not complete".into(),
            }),
            Err(
                GatewayHookBridgeError::Backpressure
                | GatewayHookBridgeError::Disconnected
                | GatewayHookBridgeError::TimedOut,
            ) => self.unavailable_or_bypass(retained),
            Err(GatewayHookBridgeError::Remote(error)) => Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!("Gateway hook evaluation failed: {}", error.message),
            }),
        }
    }
}

#[async_trait::async_trait]
impl AutoReplyHookPort for GatewayMessageHookPort {
    async fn before_auto_reply(
        &self,
        request: HookBeforeAutoReplyRequest,
    ) -> PortResult<HookBeforeAutoReplyResult> {
        let Some(bridge) = &self.bridge else {
            return self
                .auto_reply_unavailable_or_bypass(request, "hook-capable Gateway is unavailable");
        };
        let retained = request.clone();
        let (evaluation, _fail_closed) = bridge
            .evaluate_with_policy(
                HookEvaluationRequest::BeforeAutoReply(request),
                self.timeout,
                self.timeout.max(DEFAULT_REQUIRED_HOOK_TIMEOUT),
            )
            .await;
        match evaluation {
            Ok(HookEvaluationResponse::BeforeAutoReply(result)) => Ok(result),
            Ok(HookEvaluationResponse::BeforeSend(_) | HookEvaluationResponse::AfterReceipt(_)) => {
                Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "Gateway returned the wrong hook event result".into(),
                })
            }
            // When a connected hook-capable Gateway explicitly advertises zero active hooks for
            // `before_auto_reply`, short-circuit with zero round-trips in both Optional and
            // Required modes.
            Err(GatewayHookBridgeError::NoActiveHooks(_)) => {
                Ok(passthrough_auto_reply_result(retained))
            }
            // In Optional mode, absence of a connected provider or absence of `before_auto_reply`
            // capability means no auto-reply policy hook is active. In Required mode, both fail
            // closed.
            Err(GatewayHookBridgeError::Unavailable) => self
                .auto_reply_unavailable_or_bypass(retained, "hook-capable Gateway is unavailable"),
            Err(GatewayHookBridgeError::UnsupportedEvent(event)) => self
                .auto_reply_unavailable_or_bypass(
                    retained,
                    &format!("Gateway hook provider does not support {event}"),
                ),
            // Once a hook-capable provider advertises `before_auto_reply`, an attempted evaluation
            // that stalls, disconnects, or overflows backpressure MUST fail closed even in Optional
            // mode so a veto/rewrite cannot be bypassed.
            Err(GatewayHookBridgeError::Backpressure) => Err(ContractError {
                code: codes::HOOK_GATEWAY_UNAVAILABLE,
                message: "Gateway auto-reply hook evaluation hit backpressure".into(),
            }),
            Err(GatewayHookBridgeError::Disconnected) => Err(ContractError {
                code: codes::HOOK_GATEWAY_UNAVAILABLE,
                message: "Gateway auto-reply hook provider disconnected before decision".into(),
            }),
            Err(GatewayHookBridgeError::TimedOut) => Err(ContractError {
                code: codes::HOOK_GATEWAY_UNAVAILABLE,
                message: "Gateway auto-reply hook evaluation timed out".into(),
            }),
            Err(GatewayHookBridgeError::Remote(error)) => Err(ContractError {
                code: codes::INTERNAL_ERROR,
                message: format!(
                    "Gateway auto-reply hook evaluation failed: {}",
                    error.message
                ),
            }),
        }
    }
}

fn passthrough_auto_reply_result(request: HookBeforeAutoReplyRequest) -> HookBeforeAutoReplyResult {
    HookBeforeAutoReplyResult {
        evaluation_id: request.evaluation_id,
        action: BeforeAutoReplyAction::Allow,
        text: None,
        executed_by: Vec::new(),
    }
}

fn passthrough_hook_result(request: HookBeforeSendRequest) -> HookBeforeSendResult {
    HookBeforeSendResult {
        evaluation_id: request.evaluation_id,
        action: HookAction::Continue,
        message: request.message,
        timing: None,
        executed_by: Vec::new(),
    }
}

/// The concrete handles needed to make a launched/registered agent **wakeable**: the shared
/// [`Bell`] + [`AgentRegistry`] (so a `dm`'s ring reaches the same per-session bell the loop parks
/// on), the shared [`EventSink`], the agent turn-exec port, and the drain caps. Built only by
/// [`AppState::wire`] from the same instances the [`DispatchPort`] uses — absent on the mock-port
/// [`AppState::new`] seam. `spawned` dedupes loop spawns so a resume/re-register never starts a
/// second loop for the same session.
#[derive(Clone)]
pub struct LoopWiring {
    pub(crate) store: Arc<Store>,
    pub(crate) bell: Bell,
    pub(crate) registry: AgentRegistry,
    pub(crate) events: Arc<dyn EventSink>,
    pub(crate) turn_exec: Arc<dyn AgentTurnExecutionPort>,
    pub(crate) gateway_stream: Option<crate::daemon::gateway_stream_socket::GatewayStreamPublisher>,
    pub(crate) drain_limit: u32,
    pub(crate) preview_chars: u32,
    /// Sessions whose [`EventLoop`] is already running (spawn-once guard + teardown handle).
    pub(crate) spawned: Arc<Mutex<HashMap<SessionId, JoinHandle<()>>>>,
    /// One-way lifecycle fence. Once graceful shutdown begins, concurrent wake tasks may finish
    /// rebinding metadata but must never create or ring a replacement delivery loop.
    pub(crate) shutting_down: Arc<AtomicBool>,
    /// Structured native forwarders, including their abort handles so teardown cannot leave a
    /// detached task polling a deleted or stopped runtime sidecar.
    pub(crate) native_forwarders: Arc<Mutex<HashMap<(String, SessionId), NativeForwarderSlot>>>,
    /// Headed PTY/tmux sessions whose raw terminal output is already being copied to stream_raw.
    pub(crate) raw_stream_writers: Arc<Mutex<HashSet<SessionId>>>,
    /// Connection-owned liveness registry + materialized presence writer. Construction must use
    /// the same Store as `store` above (AppState::wire_shared supplies both from state.store), so
    /// attachment guards serialize with this writer's tracked offline transitions.
    pub(crate) presence: PresenceWriter,
    /// Shutdown signal and join handle for the periodic heartbeat-keeper task so daemon shutdown
    /// can fence and join dead-harness probes before draining commands or capturing revive state.
    pub(crate) heartbeat_keeper_shutdown: tokio_util::sync::CancellationToken,
    pub(crate) heartbeat_keeper: Arc<Mutex<Option<JoinHandle<()>>>>,
}

pub(crate) struct NativeForwarderSlot {
    slot_id: uuid::Uuid,
    owner: Option<uuid::Uuid>,
    shutdown: tokio_util::sync::CancellationToken,
    draining: bool,
    awaiting_teardown: bool,
    handle: Option<JoinHandle<()>>,
}

#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct LaunchIdentity {
    pub agent_id: String,
    pub name: Option<String>,
    pub project: String,
    pub created_new_agent: bool,
}

impl LaunchIdentity {
    pub(crate) fn launch_label(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.agent_id)
    }
}

fn release_all_native_forwarders(
    native_forwarders: &Mutex<HashMap<(String, SessionId), NativeForwarderSlot>>,
    presence: &PresenceWriter,
    session: &SessionId,
) {
    let mut slots = native_forwarders
        .lock()
        .expect("native forwarder set poisoned");
    let keys: Vec<(String, SessionId)> = slots
        .iter()
        .filter(|((_, s), slot)| s == session && !slot.draining)
        .map(|(key, _)| key.clone())
        .collect();
    for key in keys {
        if let Some(slot) = slots.remove(&key) {
            slot.shutdown.cancel();
            if let Some(handle) = slot.handle {
                handle.abort();
            }
            presence
                .registry()
                .detach(session, &TransportHandle::NativeForwarder(key.0));
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CodexResumeIdentity {
    pub(crate) identity: LaunchIdentity,
    pub(crate) binding: NativeThreadBindingRow,
}

/// Bounded callback invoked by the periodic heartbeat keeper when a bound session's input-health
/// probe confirms `Dead` or `Unresponsive`. Returns `true` only when the session was resumed and
/// verified `InputHealth::Healthy`.
pub(crate) type UnhealthySessionRecovery =
    Arc<dyn Fn(SessionId) -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

/// Bounded callback invoked by the periodic heartbeat keeper to tear down and unbind a wedged or
/// unhealthy backend before materializing `not_responding`, so a subsequent explicit operator
/// resume is never blocked by `RevivePlan::AlreadyLive`.
pub(crate) type UnhealthySessionTeardown =
    Arc<dyn Fn(SessionId) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Number of consecutive `Unresponsive` ticks required before acting (debounces transient probes).
const UNRESPONSIVE_STRIKE_THRESHOLD: u32 = 2;

impl LoopWiring {
    pub(crate) fn events(&self) -> Arc<dyn EventSink> {
        self.events.clone()
    }

    pub(crate) fn bell(&self) -> Bell {
        self.bell.clone()
    }

    /// Spawn the per-agent [`EventLoop`] for `session` (scoped to `project`) once. A second call for
    /// the same session is a no-op (the loop is already parked on the bell). The loop re-rings on
    /// attach, so anything already `pending` is drained immediately (crash-safety + the
    /// launch→dm→wake path). `project` must be the session's own project: the drainer filters
    /// in-flight rows by it (`pending_for(... project ...)`), so an empty/wrong project drains
    /// nothing and the agent never wakes.
    pub(crate) async fn spawn_loop(&self, session: &SessionId, project: &str) {
        let transition = self.store.lock_presence_transition().await;
        self.spawn_loop_under_transition(session, project, &transition);
    }

    /// Synchronous publication for callers already holding this wiring's Store presence guard.
    /// The borrowed guard proves lock ownership, not Store identity: callers must acquire it from
    /// `self.store` (or the same AppState store used to construct this wiring), before map locks.
    pub(crate) fn spawn_loop_under_transition(
        &self,
        session: &SessionId,
        project: &str,
        _transition: &tokio::sync::OwnedMutexGuard<()>,
    ) {
        let mut spawned = self.spawned.lock().expect("spawned set poisoned");
        if self.shutting_down.load(Ordering::Acquire) {
            tracing::debug!(
                target: "nexus::launch",
                session = %session,
                "daemon shutdown fence refused a replacement event loop"
            );
            return;
        }
        if spawned.contains_key(session) {
            tracing::debug!(
                target: "nexus::launch",
                session = %session,
                "event loop already running; not re-spawning"
            );
            return; // already running
        }
        // The `project` here is the scope the loop will drain by. It MUST equal the project the bus
        // writes the in-flight rows under (the sender's project), or `drain_once` matches nothing and
        // the agent never wakes. An empty `project` is the classic launch→project-scope footgun.
        tracing::info!(
            target: "nexus::launch",
            event = "launch.loop_spawn",
            outcome = "ok",
            trace_id = %nexus_common::new_trace_id(),
            session = %session,
            session_id = %session,
            project = %project,
            duration_ms = 0u64,
            "spawning per-agent event loop"
        );
        let handle = EventLoop::spawn(
            session.clone(),
            LoopDeps {
                store: self.store.clone(),
                bell: self.bell.clone(),
                registry: self.registry.clone(),
                turn_exec: self.turn_exec.clone(),
                events: self.events.clone(),
                project: project.to_string(),
                drain_limit: self.drain_limit,
                preview_chars: self.preview_chars,
                completion_timeout: nexus_dispatch::DEFAULT_INJECT_COMPLETION_TIMEOUT,
                provider_limit_default_cooldown: nexus_dispatch::DEFAULT_PROVIDER_LIMIT_COOLDOWN,
            },
        );
        spawned.insert(session.clone(), handle);
        self.presence
            .registry()
            .attach(session, TransportHandle::EventLoop);
    }

    /// Ring the session's bell so a running loop drains its pending queue once. Used after a
    /// successful (re)bind in [`AppState::ensure_live`]: when the loop ALREADY exists (spawn-once),
    /// `spawn_loop` returns early WITHOUT re-ringing — so a freshly-rebound (newly-live) adapter
    /// would have pending mail but no wake. An explicit ring here re-drives the drain. Harmless when
    /// the loop was just spawned (it already rang on attach; the extra ring coalesces).
    pub(crate) fn ring(&self, session: &SessionId) {
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        self.bell.ring(session);
    }

    /// Transfer inbox consumption to a durable pull subscription.
    ///
    /// The bell remains shared with held-receive, but the daemon-owned harness loop is aborted so
    /// exactly one consumer can claim `in_flight` rows for this session.
    pub(crate) fn claim_pull_delivery(&self, session: &SessionId) {
        self.abort_loop(session);
    }

    pub(crate) async fn spawn_raw_stream_writer(
        &self,
        session: &SessionId,
        output: broadcast::Receiver<Vec<u8>>,
    ) {
        let _transition = self.store.lock_presence_transition().await;
        {
            let mut spawned = self
                .raw_stream_writers
                .lock()
                .expect("raw stream writer set poisoned");
            if !spawned.insert(session.clone()) {
                return;
            }
        }
        spawn_stream_raw_writer(self.store.clone(), session.clone(), output);
        self.presence
            .registry()
            .attach(session, TransportHandle::RawStream);
    }

    /// Claim a structured native forwarder slot. Forwarders read append-only native stores, so
    /// multiple tasks for one session would duplicate `/agent` stream rows.
    pub(crate) async fn claim_native_forwarder(&self, harness: &str, session: &SessionId) -> bool {
        self.claim_native_forwarder_with_shutdown(harness, session)
            .await
            .is_some()
    }

    /// Claim a structured native forwarder slot and return its pass-boundary shutdown token.
    pub(crate) async fn claim_native_forwarder_with_shutdown(
        &self,
        harness: &str,
        session: &SessionId,
    ) -> Option<tokio_util::sync::CancellationToken> {
        let _transition = self.store.lock_presence_transition().await;
        let mut spawned = self
            .native_forwarders
            .lock()
            .expect("native forwarder set poisoned");
        let key = (harness.to_string(), session.clone());
        let shutdown = if spawned.contains_key(&key) {
            None
        } else {
            let token = tokio_util::sync::CancellationToken::new();
            spawned.insert(
                key,
                NativeForwarderSlot {
                    slot_id: uuid::Uuid::new_v4(),
                    owner: None,
                    shutdown: token.clone(),
                    draining: false,
                    awaiting_teardown: false,
                    handle: None,
                },
            );
            Some(token)
        };
        if shutdown.is_some() {
            self.presence.registry().attach(
                session,
                TransportHandle::NativeForwarder(harness.to_string()),
            );
        }
        shutdown
    }

    /// Called under the captured binding's owner gate. A fresh owner supersedes an older
    /// reservation as well as an attached task; the map remains the sole forwarder registry.
    /// The caller must capture the owner BEFORE awaiting this wiring's Store presence guard, then
    /// revalidate that captured owner under the native gate. The borrowed guard does not prove
    /// Store identity; construction/callers must honor the same-Store contract above. Release the
    /// presence guard after this synchronous claim, before forwarder setup or I/O.
    pub(crate) fn claim_native_forwarder_for_owner(
        &self,
        harness: &str,
        session: &SessionId,
        owner: uuid::Uuid,
        transition: &tokio::sync::OwnedMutexGuard<()>,
    ) -> bool {
        self.claim_native_forwarder_for_owner_with_shutdown(harness, session, owner, transition)
            .is_some()
    }

    /// Same as [`claim_native_forwarder_for_owner`], returning the pass-boundary shutdown token
    /// for the claimed slot.
    pub(crate) fn claim_native_forwarder_for_owner_with_shutdown(
        &self,
        harness: &str,
        session: &SessionId,
        owner: uuid::Uuid,
        _transition: &tokio::sync::OwnedMutexGuard<()>,
    ) -> Option<tokio_util::sync::CancellationToken> {
        let mut slots = self
            .native_forwarders
            .lock()
            .expect("native forwarder set poisoned");
        let key = (harness.to_string(), session.clone());
        if slots
            .get(&key)
            .is_some_and(|slot| slot.owner == Some(owner) || slot.draining)
        {
            return None;
        }
        let token = tokio_util::sync::CancellationToken::new();
        if let Some(old) = slots.insert(
            key,
            NativeForwarderSlot {
                slot_id: uuid::Uuid::new_v4(),
                owner: Some(owner),
                shutdown: token.clone(),
                draining: false,
                awaiting_teardown: false,
                handle: None,
            },
        ) {
            old.shutdown.cancel();
            if let Some(handle) = old.handle {
                handle.abort();
            }
        }
        self.presence.registry().attach(
            session,
            TransportHandle::NativeForwarder(harness.to_string()),
        );
        Some(token)
    }

    pub(crate) fn track_native_forwarder_for_owner(
        &self,
        harness: &str,
        session: &SessionId,
        owner: uuid::Uuid,
        handle: JoinHandle<()>,
    ) {
        let mut slots = self
            .native_forwarders
            .lock()
            .expect("native forwarder set poisoned");
        if let Some(slot) = slots
            .get_mut(&(harness.to_string(), session.clone()))
            .filter(|slot| slot.owner == Some(owner) && !slot.draining)
        {
            if let Some(old) = slot.handle.replace(handle) {
                old.abort();
            }
        } else {
            handle.abort();
        }
    }

    pub(crate) fn release_native_forwarder_for_owner(
        &self,
        harness: &str,
        session: &SessionId,
        owner: uuid::Uuid,
    ) {
        let mut slots = self
            .native_forwarders
            .lock()
            .expect("native forwarder set poisoned");
        let key = (harness.to_string(), session.clone());
        if slots
            .get(&key)
            .is_some_and(|slot| slot.owner == Some(owner) && !slot.draining)
        {
            if let Some(slot) = slots.remove(&key) {
                slot.shutdown.cancel();
                if let Some(handle) = slot.handle {
                    handle.abort();
                }
            }
            self.presence.registry().detach(
                session,
                &TransportHandle::NativeForwarder(harness.to_string()),
            );
        }
    }

    /// Attach the spawned task to its reserved forwarder slot. If teardown won the race after the
    /// reservation, abort the new task immediately instead of orphaning it.
    pub(crate) fn track_native_forwarder(
        &self,
        harness: &str,
        session: &SessionId,
        handle: JoinHandle<()>,
    ) {
        let key = (harness.to_string(), session.clone());
        let mut spawned = self
            .native_forwarders
            .lock()
            .expect("native forwarder set poisoned");
        match spawned.get_mut(&key) {
            Some(slot) if !slot.draining => {
                if let Some(previous) = slot.handle.replace(handle) {
                    previous.abort();
                }
            }
            _ => handle.abort(),
        }
    }

    /// Release a failed forwarder claim so a later launch/revive/adoption can retry.
    pub(crate) fn release_native_forwarder(&self, harness: &str, session: &SessionId) {
        let mut spawned = self
            .native_forwarders
            .lock()
            .expect("native forwarder set poisoned");
        let key = (harness.to_string(), session.clone());
        if spawned.get(&key).is_some_and(|slot| !slot.draining) {
            if let Some(slot) = spawned.remove(&key) {
                slot.shutdown.cancel();
                if let Some(handle) = slot.handle {
                    handle.abort();
                }
                self.presence.registry().detach(
                    session,
                    &TransportHandle::NativeForwarder(harness.to_string()),
                );
            }
        }
    }

    pub(crate) fn abort_loop(&self, session: &SessionId) {
        if let Some(handle) = self
            .spawned
            .lock()
            .expect("spawned set poisoned")
            .remove(session)
        {
            handle.abort();
        }
        self.presence
            .registry()
            .detach(session, &TransportHandle::EventLoop);
    }

    /// Stop every delivery loop and wait until its in-progress adapter future has been dropped.
    ///
    /// Graceful daemon shutdown must cross this boundary before it closes any harness adapter. If
    /// an adapter is closed first, its pending prompt future resolves as a contract error while the
    /// old event loop is still alive, and that loop incorrectly dead-letters an intentional
    /// restart cancellation. Aborting and joining the loops first leaves the durable `injecting`
    /// attempt untouched so boot recovery can classify it as `delivery_outcome_unknown`; only an
    /// explicit operator requeue may retry that ambiguous external attempt.
    pub(crate) async fn quiesce_delivery_loops_for_shutdown(&self) -> usize {
        // Set the one-way fence before taking the spawn map. A spawn already holding the map lock
        // is inserted before we drain it; every later spawn observes the fence and refuses.
        self.shutting_down.store(true, Ordering::Release);
        let handles: Vec<(SessionId, JoinHandle<()>)> = self
            .spawned
            .lock()
            .expect("spawned set poisoned")
            .drain()
            .collect();
        let count = handles.len();

        for (_, handle) in &handles {
            handle.abort();
        }
        for (session, handle) in handles {
            let _ = handle.await;
            self.presence
                .registry()
                .detach(&session, &TransportHandle::EventLoop);
        }
        count
    }

    pub(crate) fn memory_stats(&self) -> (usize, usize) {
        let loops = self.spawned.lock().map(|m| m.len()).unwrap_or(0);
        let forwarders = self.native_forwarders.lock().map(|m| m.len()).unwrap_or(0);
        (loops, forwarders)
    }

    pub(crate) fn teardown_session_transports(&self, session: &SessionId) {
        self.registry
            .set(session, nexus_dispatch::AgentState::Offline);
        self.abort_loop(session);
        if self
            .raw_stream_writers
            .lock()
            .expect("raw stream writer set poisoned")
            .remove(session)
        {
            self.presence
                .registry()
                .detach(session, &TransportHandle::RawStream);
        }
        release_all_native_forwarders(&self.native_forwarders, &self.presence, session);
    }

    /// Tear down session transports while stopping any live native forwarders cooperatively at a
    /// pass boundary so an in-flight forwarder pass finishes publishing and checkpointing cursors
    /// before a post-teardown drain runs.
    ///
    /// Returns `Ok(())` only when every tracked native forwarder exited cleanly (`Ok(())`) within
    /// `forwarder_drain_timeout`. On timeout, the task is NOT aborted mid-pass and its slot
    /// ownership is preserved until the in-flight pass finishes checkpointing; on `JoinError`, the
    /// dead slot is cleared and an explicit error is returned so callers fail closed rather than
    /// draining against an uncertain cursor.
    pub(crate) async fn teardown_session_transports_graceful(
        &self,
        session: &SessionId,
        forwarder_drain_timeout: Duration,
    ) -> Result<(), String> {
        self.registry
            .set(session, nexus_dispatch::AgentState::Offline);
        self.abort_loop(session);
        if self
            .raw_stream_writers
            .lock()
            .expect("raw stream writer set poisoned")
            .remove(session)
        {
            self.presence
                .registry()
                .detach(session, &TransportHandle::RawStream);
        }
        let (pending, already_draining): (
            Vec<(String, uuid::Uuid, Option<JoinHandle<()>>)>,
            Vec<String>,
        ) = {
            let mut slots = self
                .native_forwarders
                .lock()
                .expect("native forwarder set poisoned");
            let keys: Vec<(String, SessionId)> = slots
                .keys()
                .filter(|(_, s)| s == session)
                .cloned()
                .collect();
            let mut pending = Vec::new();
            let mut already_draining = Vec::new();
            for key in keys {
                if let Some(slot) = slots.get_mut(&key) {
                    if slot.awaiting_teardown {
                        already_draining.push(key.0);
                    } else {
                        slot.draining = true;
                        slot.awaiting_teardown = true;
                        slot.shutdown.cancel();
                        pending.push((key.0, slot.slot_id, slot.handle.take()));
                    }
                }
            }
            (pending, already_draining)
        };
        let deadline = tokio::time::Instant::now() + forwarder_drain_timeout;
        let mut first_error: Option<String> = already_draining.first().map(|harness| {
            format!("native forwarder '{harness}' teardown already in progress")
        });
        for (harness, slot_id, maybe_handle) in pending {
            let key = (harness.clone(), session.clone());
            match maybe_handle {
                Some(mut handle) => match tokio::time::timeout_at(deadline, &mut handle).await {
                    Ok(Ok(())) => {
                        let removed = {
                            let mut slots = self
                                .native_forwarders
                                .lock()
                                .expect("native forwarder set poisoned");
                            if slots.get(&key).is_some_and(|slot| slot.slot_id == slot_id) {
                                slots.remove(&key);
                                true
                            } else {
                                false
                            }
                        };
                        if removed {
                            self.presence
                                .registry()
                                .detach(session, &TransportHandle::NativeForwarder(harness));
                        }
                    }
                    Ok(Err(join_error)) => {
                        let removed = {
                            let mut slots = self
                                .native_forwarders
                                .lock()
                                .expect("native forwarder set poisoned");
                            if slots.get(&key).is_some_and(|slot| slot.slot_id == slot_id) {
                                slots.remove(&key);
                                true
                            } else {
                                false
                            }
                        };
                        if removed {
                            self.presence
                                .registry()
                                .detach(session, &TransportHandle::NativeForwarder(harness.clone()));
                        }
                        first_error.get_or_insert_with(|| {
                            format!(
                                "native forwarder '{harness}' terminated abnormally during teardown: {join_error}"
                            )
                        });
                    }
                    Err(_) => {
                        // Preserve exclusive draining slot ownership and do not abort the
                        // in-flight pass mid-publish before its cursor checkpoint completes.
                        let mut slots = self
                            .native_forwarders
                            .lock()
                            .expect("native forwarder set poisoned");
                        if let Some(slot) = slots
                            .get_mut(&key)
                            .filter(|slot| slot.slot_id == slot_id)
                        {
                            slot.handle = Some(handle);
                            slot.awaiting_teardown = false;
                        }
                        first_error.get_or_insert_with(|| {
                            format!(
                                "native forwarder '{harness}' did not reach pass boundary within {}ms",
                                forwarder_drain_timeout.as_millis()
                            )
                        });
                    }
                },
                None => {
                    let removed = {
                        let mut slots = self
                            .native_forwarders
                            .lock()
                            .expect("native forwarder set poisoned");
                        if slots.get(&key).is_some_and(|slot| slot.slot_id == slot_id) {
                            slots.remove(&key);
                            true
                        } else {
                            false
                        }
                    };
                    if removed {
                        self.presence
                            .registry()
                            .detach(session, &TransportHandle::NativeForwarder(harness));
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub(crate) fn cancel_heartbeat_keeper(&self) {
        self.heartbeat_keeper_shutdown.cancel();
    }

    /// True when the background heartbeat keeper is active and supervising `session` via its
    /// spawned event loop. Used by `retire_exited_harnesses` so `presence_reconciler` does not
    /// race ahead of `heartbeat_keeper` and clobber a dead-pane session to `offline` before
    /// `heartbeat_keeper` can run bounded auto-recovery or mark `not_responding`.
    pub(crate) fn is_session_monitored_by_heartbeat_keeper(&self, session: &SessionId) -> bool {
        if self.heartbeat_keeper_shutdown.is_cancelled() {
            return false;
        }
        let keeper_running = self
            .heartbeat_keeper
            .lock()
            .expect("heartbeat keeper handle poisoned")
            .as_ref()
            .is_some_and(|handle| !handle.is_finished());
        keeper_running
            && self
                .spawned
                .lock()
                .expect("spawned set poisoned")
                .contains_key(session)
    }

    pub(crate) async fn join_heartbeat_keeper(&self) {
        self.join_heartbeat_keeper_bounded(Duration::from_secs(1))
            .await;
    }

    pub(crate) async fn join_heartbeat_keeper_bounded(&self, budget: Duration) {
        self.heartbeat_keeper_shutdown.cancel();
        let handle = self
            .heartbeat_keeper
            .lock()
            .expect("heartbeat keeper handle poisoned")
            .take();
        if let Some(mut handle) = handle {
            if tokio::time::timeout(budget, &mut handle).await.is_err() {
                handle.abort();
                let _ = handle.await;
            }
        }
    }

    /// Keep launched/ACP-bound agents "present" and verify they can still accept input.
    ///
    /// Every `ttl_ms`/2 it probes [`AgentTurnExecutionPort::check_harness_input_health`] for every
    /// session whose [`EventLoop`] is running:
    /// - `None` / `Healthy`: refreshes heartbeat/liveness without erasing explicit `busy` or
    ///   degraded states (`not_responding` / `needs_setup`).
    /// - `Unresponsive`: debounces 2 consecutive failed checks before acting; never stamps `online`.
    /// - `Dead`: acts immediately.
    ///
    /// For confirmed unhealthy sessions (unless operator-stopped), attempts bounded auto-resume
    /// via `recovery`; if recovery fails or its budget is exhausted, marks the session
    /// `not_responding` instead of leaving it falsely `online`.
    pub(crate) fn spawn_heartbeat_keeper(
        &self,
        ttl_ms: i64,
        recovery: Option<UnhealthySessionRecovery>,
        teardown: Option<UnhealthySessionTeardown>,
    ) {
        let store = self.store.clone();
        let spawned = self.spawned.clone();
        let native_forwarders = self.native_forwarders.clone();
        let raw_stream_writers = self.raw_stream_writers.clone();
        let registry = self.registry.clone();
        let presence = self.presence.clone();
        let turn_exec = self.turn_exec.clone();
        let shutdown = self.heartbeat_keeper_shutdown.clone();
        let interval_ms = (ttl_ms.max(2) / 2) as u64;
        let handle = tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(interval_ms));
            let mut unresponsive_strikes: HashMap<SessionId, u32> = HashMap::new();
            // `interval` yields its first tick immediately. Skip that startup tick so registration
            // paths that bind their harness just after `register` returns are not probed in the
            // tiny registered-but-not-yet-bound window.
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = tick.tick() => {}
            }
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tick.tick() => {}
                }
                if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                    break;
                }
                let sessions: Vec<SessionId> = {
                    spawned
                        .lock()
                        .expect("spawned set poisoned")
                        .keys()
                        .cloned()
                        .collect()
                };
                unresponsive_strikes.retain(|sid, _| sessions.contains(sid));
                for s in &sessions {
                    if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                        break;
                    }
                    let confirmed_unhealthy = match turn_exec.check_harness_input_health(s) {
                        None | Some(InputHealth::Healthy) => {
                            unresponsive_strikes.remove(s);
                            if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                                break;
                            }
                            if let Err(error) = presence.materialize_online(s).await {
                                tracing::warn!(
                                    target: "nexus::presence",
                                    session = %s,
                                    error = %error,
                                    "failed to materialize live harness presence"
                                );
                            }
                            None
                        }
                        Some(InputHealth::Unresponsive(reason)) => {
                            // T-546 / P0-4 alignment: never escalate Unresponsive or auto-resume
                            // a live session that is awaiting setup/sign-in (`needs_setup`) or an
                            // operator question/approval dialog (`bus_delivery_held`). Only a
                            // genuine `Dead` process/pane transitions such sessions.
                            let session_presence = nexus_store::repos::Sessions::new(&store)
                                .find_by_session_id(s)
                                .await
                                .ok()
                                .flatten()
                                .and_then(|row| row.presence);
                            if matches!(
                                session_presence.as_deref(),
                                Some("needs_setup") | Some("quota_exhausted")
                            ) || turn_exec.bus_delivery_held(s)
                            {
                                unresponsive_strikes.remove(s);
                                if shutdown.is_cancelled()
                                    || presence.is_background_offline_fenced()
                                {
                                    break;
                                }
                                let _ = presence.materialize_online(s).await;
                                None
                            } else {
                                let strikes = unresponsive_strikes.entry(s.clone()).or_insert(0);
                                *strikes += 1;
                                if *strikes < UNRESPONSIVE_STRIKE_THRESHOLD {
                                    tracing::debug!(
                                        target: "nexus::presence",
                                        session = %s,
                                        strikes = *strikes,
                                        reason = %reason,
                                        "debouncing transient unresponsive input-health probe"
                                    );
                                    None
                                } else {
                                    Some(format!("unresponsive: {reason}"))
                                }
                            }
                        }
                        Some(InputHealth::Dead) => Some("process or pane exited".to_string()),
                    };

                    let Some(failure_reason) = confirmed_unhealthy else {
                        continue;
                    };
                    if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                        break;
                    }

                    // T-1147: a live but unresponsive native owner is report-only. Keep its
                    // exact backend, forwarders and in-flight outcome; a detector cannot kill or
                    // silently replace a process merely because an input-health probe stalled.
                    if matches!(
                        turn_exec.check_harness_input_health(s),
                        Some(InputHealth::Unresponsive(_))
                    ) {
                        if let Some(report) = recovery.as_ref() {
                            report(s.clone()).await;
                        } else {
                            let _ = presence.materialize_not_responding(s).await;
                        }
                        continue;
                    }

                    // Respect explicit operator stops: never auto-recover a stopped agent.
                    let session_row = nexus_store::repos::Sessions::new(&store)
                        .find_by_session_id(s)
                        .await
                        .ok()
                        .flatten();
                    let agent_id = session_row
                        .as_ref()
                        .and_then(|row| row.agent_id.as_deref())
                        .unwrap_or("");
                    let operator_stopped = nexus_store::repos::DaemonState::new(&store)
                        .startup_revive_operator_stopped()
                        .await
                        .map(|stopped| stopped.contains(&s.0, agent_id))
                        .unwrap_or(true);

                    if operator_stopped {
                        registry.set(s, nexus_dispatch::AgentState::Offline);
                        if let Some(handle) =
                            spawned.lock().expect("spawned set poisoned").remove(s)
                        {
                            handle.abort();
                        }
                        presence.registry().detach(s, &TransportHandle::EventLoop);
                        if raw_stream_writers
                            .lock()
                            .expect("raw stream writer set poisoned")
                            .remove(s)
                        {
                            presence.registry().detach(s, &TransportHandle::RawStream);
                        }
                        release_all_native_forwarders(&native_forwarders, &presence, s);
                        unresponsive_strikes.remove(s);
                        if let Err(error) = presence.mark_dead_harness_offline(s).await {
                            tracing::warn!(
                                target: "nexus::presence",
                                session = %s,
                                error = %error,
                                "failed to materialize operator-stopped dead harness presence"
                            );
                        }
                        continue;
                    }

                    // This is a detector, not another restart policy. The daemon coordinator
                    // owns the durable attempt budget/backoff and returns immediately on admission.
                    if let Some(recover_fn) = recovery.as_ref() {
                        if recover_fn(s.clone()).await {
                            unresponsive_strikes.remove(s);
                            continue;
                        }
                    }

                    // Recovery failed, unavailable, or exhausted: tear down/unbind the wedged
                    // backend and broken loop/forwarders BEFORE marking `not_responding` so a
                    // later `ExplicitOperatorResume` never hits `AlreadyLive`.
                    if let Some(teardown_fn) = teardown.as_ref() {
                        teardown_fn(s.clone()).await;
                    }
                    if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                        break;
                    }
                    registry.set(s, nexus_dispatch::AgentState::Offline);
                    if let Some(handle) = spawned.lock().expect("spawned set poisoned").remove(s) {
                        handle.abort();
                    }
                    presence.registry().detach(s, &TransportHandle::EventLoop);
                    if raw_stream_writers
                        .lock()
                        .expect("raw stream writer set poisoned")
                        .remove(s)
                    {
                        presence.registry().detach(s, &TransportHandle::RawStream);
                    }
                    release_all_native_forwarders(&native_forwarders, &presence, s);
                    unresponsive_strikes.remove(s);
                    if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                        break;
                    }
                    if let Ok(changed) = nexus_store::repos::Inbox::new(&store)
                        .mark_recipient_injecting_outcome_unknown(
                            s,
                            "delivery outcome unknown because the harness became unresponsive or exited",
                        )
                        .await
                    {
                        if changed > 0 {
                            presence.project_delivery_settlements(s).await;
                        }
                    }
                    if shutdown.is_cancelled() || presence.is_background_offline_fenced() {
                        break;
                    }
                    tracing::warn!(
                        target: "nexus::presence",
                        session = %s,
                        reason = %failure_reason,
                        "marking session not_responding after input-health failure"
                    );
                    if let Err(error) = presence.materialize_not_responding(s).await {
                        tracing::warn!(
                            target: "nexus::presence",
                            session = %s,
                            error = %error,
                            "failed to materialize not_responding harness presence"
                        );
                    }
                }
            }
        });
        *self
            .heartbeat_keeper
            .lock()
            .expect("heartbeat keeper handle poisoned") = Some(handle);
    }
}
