//! Loopback bridge for a headed plugin runtime's native plugin.
//!
//! The headed runtime is not driven by tmux keystrokes. The daemon binds this bridge as the
//! [`HarnessInput`](nexus_pty::HarnessInput) for the headed session, while an in-process
//! native plugin polls the loopback endpoint for pending turns, submits them through
//! the runtime's native `prompt_async`, and reports completion on `session.idle`. Because
//! [`send_turn`](OpenCodePluginInput::send_turn) only returns after that completion callback, the
//! existing realtime drain loop keeps its crash-safe "ack after turn finished" semantics. The plugin
//! sends explicit prompt agent/model metadata on each turn so resumed sessions do not fall
//! back to a stale model from their prior history. It also treats the runtime's generic idle status
//! as a completion/poll-resume signal so a stale native `busy` flag cannot leave Nexus turns queued.
//! The explicitly granted ACP text profile instead requires owned synchronous `/message` evidence.

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::daemon::subagents::{HarnessSubagentSink, RuntimeSubagentRegistry, SubagentSourceSink};
use async_trait::async_trait;
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use nexus_agent::adapter::NativeModelReporting;
use nexus_common::input_receipt::{matches_input_with_kind, InputReceiptKind};
use nexus_contracts::events::{AgentUpdateKind, ChildResolution, ChildStream, WsEvent};
use nexus_contracts::ids::SessionId;
use nexus_contracts::ports::EventSink;
use nexus_contracts::{RuntimeSubagentKind, RuntimeSubagentSummary};
use nexus_harness_core::HookRecordPort;
use nexus_harness_opencode::hooks as opencode_hooks;
use nexus_harness_opencode::model_selection::{ModelSelection, NativeCatalog, Selection};
use nexus_harness_opencode::plugin_bridge::{self, OpenCodeTelemetry};
pub use nexus_harness_opencode::plugin_files::{write_opencode_plugin_files, OpenCodePluginFiles};
use nexus_pty::{HarnessInput, TurnAcceptanceObserver, TurnCompletionEvidence};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify};
use uuid::Uuid;

/// Default bounded timeout for persisting one OpenCode plugin lifecycle hook record so a slow or
/// hung [`HookRecordPort`] never stalls the loopback HTTP bridge.
const DEFAULT_HOOK_RECORD_APPEND_TIMEOUT_MS: u64 = 2_000;

pub const OPENCODE_PROVIDER_ERROR_PREFIX: &str =
    nexus_harness_opencode::plugin_bridge::PROVIDER_ERROR_PREFIX;

/// Trusted construction policy; never supplied by a child or a public request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenCodeHeadedAcpPolicy {
    Deny,
    ExistingNativePolicy,
}

#[path = "opencode_plugin_bridge_acp.rs"]
mod acp;

impl OpenCodeHeadedAcpPolicy {
    /// Read only the trusted Core-process setting, before child launch environment is built.
    pub fn from_core_setting(
        value: Option<&std::ffi::OsStr>,
    ) -> Result<Self, OpenCodePluginBridgeError> {
        match value.and_then(std::ffi::OsStr::to_str) {
            None if value.is_none() => Ok(Self::Deny),
            Some("deny") => Ok(Self::Deny),
            Some("existing-native-policy") => Ok(Self::ExistingNativePolicy),
            _ => Err(OpenCodePluginBridgeError::Model(
                "invalid trusted headed native ACP policy".into(),
            )),
        }
    }
}

/// Runtime knobs for the native plugin bridge.
#[derive(Debug, Clone)]
pub struct OpenCodePluginBridgeOptions {
    /// Maximum time the daemon waits for the plugin to report turn completion. Production launches
    /// use a long timeout; tests tighten it so a broken completion path fails quickly.
    pub turn_timeout: Duration,
}

impl Default for OpenCodePluginBridgeOptions {
    fn default() -> Self {
        Self {
            turn_timeout: Duration::from_secs(20 * 60),
        }
    }
}

/// The loopback endpoint and bearer token injected into the native plugin process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodePluginEndpoint {
    base_url: String,
    token: String,
    ready_owner: String,
}

impl OpenCodePluginEndpoint {
    /// Base URL for the loopback bridge, for example `http://127.0.0.1:43123`.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Bearer token required on every plugin request.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Opaque per-launch ready-file association. This is not an authentication/observer token.
    pub(crate) fn ready_owner(&self) -> &str {
        &self.ready_owner
    }
}

/// Live bridge handle. Dropping it shuts down the loopback server and marks the bound input dead.
pub struct OpenCodePluginBridge {
    endpoint: OpenCodePluginEndpoint,
    input: Arc<OpenCodePluginInput>,
    state: Arc<BridgeState>,
    shutdown: Mutex<Option<oneshot::Sender<()>>>,
}

impl OpenCodePluginBridge {
    pub async fn start_with_acp_policy(
        session_id: SessionId,
        agent_id: nexus_contracts::AgentId,
        events: Arc<dyn EventSink>,
        options: OpenCodePluginBridgeOptions,
        reporting: Option<NativeModelReporting>,
        policy: OpenCodeHeadedAcpPolicy,
    ) -> Result<Self, OpenCodePluginBridgeError> {
        let bridge = match reporting {
            Some(reporting) => Self::start_observed(session_id, events, options, reporting).await,
            None => Self::start(session_id, events, options).await,
        }?;
        if policy == OpenCodeHeadedAcpPolicy::ExistingNativePolicy {
            *bridge.state.acp_authority.lock().unwrap() = Some(agent_id);
        }
        Ok(bridge)
    }

    /// Capture a provisional model owner before polling native setup. The ready handshake, not an
    /// incoming message, subsequently binds its root. Root activation remains the caller's job.
    pub async fn start_observed(
        session_id: SessionId,
        events: Arc<dyn EventSink>,
        options: OpenCodePluginBridgeOptions,
        reporting: NativeModelReporting,
    ) -> Result<Self, OpenCodePluginBridgeError> {
        let reporter = ModelReporter {
            reporting,
            root: None,
            seen: HashSet::new(),
            seen_bytes: 0,
            telemetry: Default::default(),
            telemetry_sequences: HashMap::new(),
            telemetry_id_bytes: 0,
        };
        if reporter.reporting.profile().backend().as_str() != plugin_bridge::MODEL_BACKEND
            || !reporter
                .reporting
                .sink()
                .accepts_profile(reporter.reporting.profile().identity())
        {
            return Err(OpenCodePluginBridgeError::Model(
                "captured model profile is unavailable".into(),
            ));
        }
        Self::start_inner(session_id, events, options, Some(reporter)).await
    }

    /// Bind only the exact root read from this launch's ready handshake; never a model event.
    /// Bind the native root child events must name. Immutable: a second call with the same
    /// root is a no-op that returns true, a different root or an empty one is refused, and a
    /// dead bridge binds nothing.
    pub fn bind_child_root(&self, root: &str) -> bool {
        if !self.state.alive.load(Ordering::SeqCst) || root.trim().is_empty() {
            return false;
        }
        let newly_bound = {
            let mut bound = self.state.child_root.lock().unwrap();
            match bound.as_deref() {
                Some(existing) => {
                    if existing == root {
                        false
                    } else {
                        return false;
                    }
                }
                None => {
                    *bound = Some(root.to_string());
                    true
                }
            }
        };
        if newly_bound {
            spawn_bridge_hook_record(
                &self.state,
                "session.bound",
                json!({ "nativeSessionId": root }),
            );
            notify_model_state(&self.state);
        }
        true
    }

    /// Attach a [`HookRecordPort`] (`T-209` / `T-341`) to record strictly body-free coarse
    /// OpenCode plugin lifecycle events. First attachment wins; subsequent calls are ignored.
    ///
    /// Observational audit recording here is best-effort and decoupled from live turn acceptance
    /// and completion truth (distinct from fail-closed permission/elicitation requests).
    pub fn attach_hook_record_port(&self, port: Arc<dyn HookRecordPort>) {
        let _ = self.state.hook_record_port.set(port);
    }

    /// Attach a [`nexus_harness_core::HookDecisionPort`] so OpenCode `permission.ask` requests
    /// are brokered through the unified Nexus permissions lane.
    pub fn attach_decision_port(&self, port: Arc<dyn nexus_harness_core::HookDecisionPort>) {
        let _ = self.state.decision_port.set(port);
    }

    /// Builder variant of [`Self::attach_hook_record_port`].
    pub fn with_hook_record_port(self, port: Arc<dyn HookRecordPort>) -> Self {
        self.attach_hook_record_port(port);
        self
    }

    pub fn set_model_state_publisher(&self, publisher: Arc<dyn Fn(Value) + Send + Sync>) {
        let _ = self.state.model_state_publisher.set(publisher);
    }

    /// Attach a [`RuntimeSubagentRegistry`] so verified OpenCode plugin child sessions are counted
    /// strictly from native `/child` lifecycle events (no screen parsing).
    pub fn attach_subagent_registry(
        &self,
        agent_id: Option<String>,
        registry: Arc<RuntimeSubagentRegistry>,
    ) {
        if let Some(aid) = agent_id.as_deref() {
            registry.bind_agent(&self.state.session_id.0, aid);
        }
        let _ = self
            .state
            .subagents
            .set((agent_id, HarnessSubagentSink::opencode(registry)));
    }

    /// Override the bounded append timeout for [`HookRecordPort`] calls (used in hermetic tests).
    pub fn set_hook_record_timeout(&self, timeout: Duration) {
        let ms = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
        self.state
            .hook_record_timeout_ms
            .store(ms, Ordering::SeqCst);
    }

    /// Builder variant of [`Self::set_hook_record_timeout`].
    pub fn with_hook_record_timeout(self, timeout: Duration) -> Self {
        self.set_hook_record_timeout(timeout);
        self
    }

    pub fn bind_model_root(&self, root: &str) -> bool {
        // The launch handshake binds one root for every lane this bridge publishes.
        self.bind_child_root(root);
        let mut reporter = self.state.model.lock().unwrap();
        let Some(model) = reporter.as_mut() else {
            return false;
        };
        if !self.state.alive.load(Ordering::SeqCst)
            || root.trim().is_empty()
            || model.root.as_deref().is_some_and(|old| old != root)
            || !model.reporting.sink().bind_native_root(root)
        {
            return false;
        }
        model.root = Some(root.into());
        true
    }

    /// Exclude reporting shutdown while a synchronous activation callback checks captured ownership.
    /// The supervisor additionally excludes replacement of this bridge in its runtime registry.
    pub fn with_current_model_binding<T>(
        &self,
        reporting: &NativeModelReporting,
        callback: impl FnOnce(&str) -> T,
    ) -> Option<T> {
        let guard = self.state.model.lock().unwrap();
        let model = guard.as_ref()?;
        if !self.state.alive.load(Ordering::SeqCst)
            || !model.reporting.same_owner(reporting)
            || !reporting
                .sink()
                .accepts_profile(reporting.profile().identity())
        {
            return None;
        }
        Some(callback(model.root.as_deref()?))
    }

    /// Re-attach a freshly claimed model observer to this still-live plugin bridge ONLY when its
    /// prior observer was revoked/closed. Never replaces an already-active observer or changes the
    /// bound native session root.
    pub fn reattach_model_reporting(&self, reporting: NativeModelReporting) -> Option<String> {
        let mut guard = self.state.model.lock().unwrap();
        if !self.state.alive.load(Ordering::SeqCst) {
            return None;
        }
        if guard.as_ref().is_some_and(|existing| {
            existing
                .reporting
                .sink()
                .accepts_profile(existing.reporting.profile().identity())
        }) {
            return None;
        }
        let root = guard
            .as_ref()
            .and_then(|existing| existing.root.clone())
            .or_else(|| self.state.child_root.lock().unwrap().clone())?;
        if !reporting.sink().bind_native_root(&root) {
            return None;
        }
        *guard = Some(ModelReporter {
            reporting,
            root: Some(root.clone()),
            seen: HashSet::new(),
            seen_bytes: 0,
            telemetry: OpenCodeTelemetry::default(),
            telemetry_sequences: HashMap::new(),
            telemetry_id_bytes: 0,
        });
        Some(root)
    }
    /// Start a token-authenticated loopback bridge for one headed plugin runtime Nexus session.
    pub async fn start(
        session_id: SessionId,
        events: Arc<dyn EventSink>,
        options: OpenCodePluginBridgeOptions,
    ) -> Result<Self, OpenCodePluginBridgeError> {
        Self::start_inner(session_id, events, options, None).await
    }

    async fn start_inner(
        session_id: SessionId,
        events: Arc<dyn EventSink>,
        options: OpenCodePluginBridgeOptions,
        model: Option<ModelReporter>,
    ) -> Result<Self, OpenCodePluginBridgeError> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let endpoint = OpenCodePluginEndpoint {
            base_url: format!("http://{addr}"),
            token: Uuid::new_v4().to_string(),
            ready_owner: Uuid::new_v4().to_string(),
        };
        let state = Arc::new(BridgeState {
            session_id,
            token: endpoint.token.clone(),
            events,
            turn_timeout: options.turn_timeout,
            turns: Mutex::new(Turns::default()),
            next_id: AtomicU64::new(1),
            notify: Notify::new(),
            interrupts: Mutex::new(InterruptQueue::default()),
            interrupt_notify: Notify::new(),
            alive: AtomicBool::new(true),
            owner_id: Uuid::new_v4().to_string(),
            owner_valid: AtomicBool::new(true),
            native_busy: AtomicBool::new(false),
            status_observed: AtomicBool::new(false),
            revision: AtomicU64::new(0),
            model: Mutex::new(model),
            child_root: Mutex::new(None),
            acp_authority: Mutex::new(None),
            acp_budget: Default::default(),
            acp_scopes: Default::default(),
            hook_record_port: OnceLock::new(),
            decision_port: OnceLock::new(),
            hook_instance_id: nexus_common::new_binding_id(),
            hook_sequence: AtomicU64::new(0),
            hook_record_timeout_ms: AtomicU64::new(DEFAULT_HOOK_RECORD_APPEND_TIMEOUT_MS),
            model_state_publisher: OnceLock::new(),
            subagents: OnceLock::new(),
        });
        let app = Router::new()
            .route("/turn/next", get(next_turn))
            .route("/turn/:id/bind", post(bind_turn))
            .route("/turn/:id/accepted", post(accept_turn))
            .route("/turn/:id/model-selection", post(take_model_selection))
            .route("/turn/:id/complete", post(complete_turn))
            .route("/turn/:id/error", post(error_turn))
            .route("/status", post(plugin_status))
            .route("/interrupt/next", get(next_interrupt))
            .route("/interrupt/:id/ack", post(ack_interrupt))
            .route("/turn/:id/acp-result", post(acp::result))
            .route("/turn/:id/acp-error", post(acp::error))
            .route("/event", post(plugin_event))
            .route("/permission", post(plugin_permission))
            .route("/child", post(plugin_child_event))
            .route("/model", post(plugin_model))
            .route("/model-catalog", post(plugin_model_catalog))
            .with_state(state.clone());
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let maintenance = state.clone();
        tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            });
            let server = std::future::IntoFuture::into_future(server);
            tokio::pin!(server);
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            let outcome = loop {
                tokio::select! {
                    result = &mut server => break result,
                    _ = tick.tick() => acp::maintain(&maintenance),
                }
            };
            if let Err(err) = outcome {
                tracing::warn!(target: "nexus::opencode_plugin_bridge", error = %err, "bridge server exited with error");
            }
        });
        let input = Arc::new(OpenCodePluginInput {
            state: state.clone(),
        });
        Ok(Self {
            endpoint,
            input,
            state,
            shutdown: Mutex::new(Some(shutdown_tx)),
        })
    }

    /// Register an active turn handle for integration tests exercising `/turn/:id/error`.
    pub fn register_turn_for_test(&self) -> (String, oneshot::Receiver<Result<(), String>>) {
        let turn_id = format!("turn_test_{}", uuid::Uuid::new_v4().simple());
        let (tx, rx) = oneshot::channel();
        let mut turns = self.state.turns.lock().unwrap();
        turns.active.insert(
            turn_id.clone(),
            ActiveTurn {
                text: String::new(),
                receipt_kind: InputReceiptKind::exact_prompt(),
                completion: tx,
                observer: None,
                accepted_signal: None,
                binding: None,
                selection_checked: true,
                selection: None,
                accepting: false,
                accepted: true,
                acp: None,
                deadline: tokio::time::Instant::now() + Duration::from_secs(30),
            },
        );
        (turn_id, rx)
    }

    /// Loopback address and bearer token that the native plugin must use.
    pub fn endpoint(&self) -> &OpenCodePluginEndpoint {
        &self.endpoint
    }

    /// Bound transport input. The daemon registers this under the session's [`PtyTransport`].
    pub fn input(&self) -> Arc<OpenCodePluginInput> {
        self.input.clone()
    }

    /// Seed adopted turn state (`VerifiedIdle` or `NativeOpen`) from OpenCode's native SQLite
    /// `event` table when the bridge has not yet received a live `/status` or `/complete` callback.
    /// Never overwrites live plugin status and returns `None` if the history is empty or unclear.
    pub async fn seed_adopted_turn_state_from_db(
        &self,
        db_path: &std::path::Path,
        opencode_session_id: &str,
    ) -> Option<bool> {
        if !self.state.alive.load(Ordering::SeqCst)
            || !self.state.owner_valid.load(Ordering::SeqCst)
            || self.state.status_observed.load(Ordering::SeqCst)
            || opencode_session_id.trim().is_empty()
            || !db_path.exists()
        {
            return None;
        }
        let db = nexus_store::Store::open(&db_path.to_string_lossy())
            .await
            .ok()?;
        let mut rows = db
            .conn
            .query(
                "SELECT seq, type, data FROM event
                 WHERE aggregate_id = ?1
                 ORDER BY seq DESC
                 LIMIT 256",
                libsql::params![opencode_session_id],
            )
            .await
            .ok()?;
        let mut parsed = Vec::new();
        while let Some(row) = rows.next().await.ok()? {
            let seq: i64 = row.get(0).ok()?;
            let event_type: String = row.get(1).ok()?;
            let data_raw: String = row.get(2).ok()?;
            let data: Value = serde_json::from_str(&data_raw).ok()?;
            parsed.push(nexus_agent::adapter::opencode::native::OpenCodeEventRow {
                seq,
                event_type,
                data,
            });
        }
        parsed.reverse();
        let busy = classify_opencode_adopted_events(&parsed)?;
        if !self.state.alive.load(Ordering::SeqCst)
            || !self.state.owner_valid.load(Ordering::SeqCst)
        {
            return None;
        }
        if self
            .state
            .status_observed
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.state.native_busy.store(busy, Ordering::SeqCst);
            self.state.revision.fetch_add(1, Ordering::SeqCst);
            Some(busy)
        } else {
            None
        }
    }

    /// Acquire exclusive mode-switch teardown admission for a live headed OpenCode plugin bridge
    /// after positively verifying `VerifiedIdle`, zero queued/active turns, and live ownership.
    pub(crate) fn try_acquire_idle_teardown_guard(
        &self,
    ) -> Result<OpenCodeIdleTeardownGuard, String> {
        let mut turns = self.state.turns.lock().unwrap();
        if !self.state.alive.load(Ordering::SeqCst)
            || !self.state.owner_valid.load(Ordering::SeqCst)
        {
            return Err("headed OpenCode plugin bridge is no longer alive".into());
        }
        if turns.teardown_held {
            return Err(
                "a mode switch teardown is already in progress for this OpenCode runtime".into(),
            );
        }
        if self.state.native_busy.load(Ordering::SeqCst)
            || !turns.queue.is_empty()
            || !turns.active.is_empty()
        {
            return Err(
                "an active OpenCode turn is in flight; wait until the agent is idle".into(),
            );
        }
        if !self.state.status_observed.load(Ordering::SeqCst) {
            return Err(
                "native OpenCode turn state is unknown; refusing mode switch without verified idle evidence"
                    .into(),
            );
        }
        turns.teardown_held = true;
        Ok(OpenCodeIdleTeardownGuard {
            state: self.state.clone(),
        })
    }

    /// Stop the loopback server. Best-effort; also wakes any long-polling plugin request.
    pub fn shutdown(&self) {
        {
            let mut model = self.state.model.lock().unwrap();
            self.state.alive.store(false, Ordering::SeqCst);
            self.state.owner_valid.store(false, Ordering::SeqCst);
            self.state.native_busy.store(false, Ordering::SeqCst);
            model.take(); // Revoke before releasing native reporting exclusion.
        }
        self.state.notify.notify_waiters();
        self.state.interrupt_notify.notify_waiters();
        acp::revoke_all(&self.state);
        let mut turns = self.state.turns.lock().unwrap();
        turns.queue.clear();
        turns.active.clear();
        drop(turns);
        let mut interrupts = self.state.interrupts.lock().unwrap();
        interrupts.queue.clear();
        interrupts.active.clear();
        drop(interrupts);
        if let Some((_, sink)) = self.state.subagents.get() {
            sink.clear_all(&self.state.session_id.0);
        }
        if let Some(tx) = self.shutdown.lock().unwrap().take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for OpenCodePluginBridge {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// `HarnessInput` implementation that waits for the native plugin to finish each turn.
pub struct OpenCodePluginInput {
    state: Arc<BridgeState>,
}

#[async_trait]
impl HarnessInput for OpenCodePluginInput {
    fn acp_config_methods(&self) -> std::collections::BTreeSet<&'static str> {
        [nexus_contracts::headed_models::QUEUE_MODEL_SWITCH]
            .into_iter()
            .collect()
    }

    async fn acp_state(&self) -> Result<Value, nexus_contracts::ContractError> {
        Ok(build_acp_state(&self.state))
    }

    async fn acp_call(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, nexus_contracts::RpcError> {
        use nexus_contracts::{
            codes,
            headed_models::{QueuedModelSwitchParams, QUEUE_MODEL_SWITCH},
            ContractError,
        };
        if method != QUEUE_MODEL_SWITCH {
            return Err(ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: "native configuration method is not offered".into(),
            }
            .into());
        }
        let params: QueuedModelSwitchParams =
            serde_json::from_value(params).map_err(|_| ContractError {
                code: codes::INVALID_PARAMS,
                message: "invalid model selection".into(),
            })?;
        let check = super::services::acp_session::capture_configure_check()?;
        let reply = {
            let bound = self.state.child_root.lock().unwrap();
            let mut turns = self.state.turns.lock().unwrap();
            if bound.is_none()
                || params.session_id != self.state.session_id.0
                || !self.state.alive.load(Ordering::SeqCst)
                || !self.state.owner_valid.load(Ordering::SeqCst)
            {
                return Err(ContractError {
                    code: codes::INVALID_PARAMS,
                    message: "native model binding unavailable".into(),
                }
                .into());
            }
            let reply = turns.models.queue(&self.state.owner_id, params, check)?;
            self.state.revision.fetch_add(1, Ordering::SeqCst);
            reply
        };
        notify_model_state(&self.state);
        Ok(reply)
    }

    async fn attach_acp(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        acp::attach(&self.state, target)
    }

    fn uses_native_plugin_bridge(&self) -> bool {
        true
    }

    async fn send_bus_turn(
        &self,
        text: &str,
        _context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.send_captured(text, InputReceiptKind::bus_from_envelope(text), None)
            .await
    }

    async fn send_bus_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
        _context: &nexus_pty::bus_paste::BusTurnContext,
    ) -> Result<(), String> {
        self.send_captured(
            text,
            InputReceiptKind::bus_from_envelope(text),
            Some(observer),
        )
        .await
    }

    async fn submit_bus_prompt_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<nexus_contracts::BusPromptAdmission, String> {
        self.send_captured(
            text,
            InputReceiptKind::bus_from_envelope(text),
            Some(observer),
        )
        .await?;
        Ok(nexus_contracts::BusPromptAdmission::Submitted)
    }
    async fn send_turn(&self, text: &str) -> Result<(), String> {
        self.send_captured(text, InputReceiptKind::exact_prompt(), None)
            .await
    }

    async fn send_turn_observed(
        &self,
        text: &str,
        observer: Arc<dyn TurnAcceptanceObserver>,
    ) -> Result<(), String> {
        // Only the bound native persisted-user callback admits the display echo.
        // Terminal completion must not publish a second, late synthetic input.
        self.send_captured(text, InputReceiptKind::exact_prompt(), Some(observer))
            .await
    }

    fn turn_completion_evidence(&self) -> TurnCompletionEvidence {
        TurnCompletionEvidence::Terminal
    }

    fn has_observed_open_turn(&self) -> bool {
        if !self.state.alive.load(Ordering::SeqCst)
            || !self.state.owner_valid.load(Ordering::SeqCst)
        {
            return false;
        }
        if self.state.native_busy.load(Ordering::SeqCst) {
            return true;
        }
        let turns = self.state.turns.lock().unwrap();
        !turns.queue.is_empty() || !turns.active.is_empty()
    }

    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        if !self.state.alive.load(Ordering::SeqCst)
            || !self.state.owner_valid.load(Ordering::SeqCst)
        {
            return nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::Unavailable,
                ..Default::default()
            };
        }
        let open = self.has_observed_open_turn();
        let stamp = Some(nexus_contracts::TurnObservationStamp {
            owner: self.state.owner_id.clone(),
            revision: self.state.revision.load(Ordering::SeqCst),
        });
        if open {
            nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::NativeOpen,
                stamp,
                steer_capability: nexus_contracts::SteerCapability::InterruptAndSend,
                ..Default::default()
            }
        } else if self.state.status_observed.load(Ordering::SeqCst) {
            nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::VerifiedIdle,
                stamp,
                steer_capability: nexus_contracts::SteerCapability::InterruptAndSend,
                ..Default::default()
            }
        } else {
            nexus_contracts::TurnObservation {
                state: nexus_contracts::TurnState::Unknown,
                stamp: None,
                steer_capability: nexus_contracts::SteerCapability::None,
                ..Default::default()
            }
        }
    }

    fn invalidate_observation_owner(&self) {
        self.state.owner_valid.store(false, Ordering::SeqCst);
        self.state.native_busy.store(false, Ordering::SeqCst);
        self.state.revision.fetch_add(1, Ordering::SeqCst);
        acp::revoke_all(&self.state);
        let mut interrupts = self.state.interrupts.lock().unwrap();
        interrupts.queue.clear();
        interrupts.active.clear();
        drop(interrupts);
        self.state.interrupt_notify.notify_waiters();
    }

    async fn interrupt_active_turn(&self) -> Result<(), String> {
        if !self.is_alive() || !self.state.owner_valid.load(Ordering::SeqCst) {
            return Err("plugin bridge is not alive".to_string());
        }
        let id = self
            .state
            .next_id
            .fetch_add(1, Ordering::SeqCst)
            .to_string();
        let (tx, rx) = oneshot::channel();
        let _claim = PendingInterrupt {
            state: self.state.clone(),
            id: id.clone(),
        };
        {
            let mut interrupts = self.state.interrupts.lock().unwrap();
            if !self.is_alive() || !self.state.owner_valid.load(Ordering::SeqCst) {
                return Err("plugin bridge is not alive".into());
            }
            interrupts
                .queue
                .push_back(QueuedInterrupt { id, completion: tx });
        }
        self.state.interrupt_notify.notify_one();
        match tokio::time::timeout(Duration::from_secs(5), rx).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_closed)) => Err("plugin interrupt channel closed".to_string()),
            Err(_elapsed) => Err("plugin interrupt timed out".to_string()),
        }
    }

    fn is_alive(&self) -> bool {
        self.state.alive.load(Ordering::SeqCst)
    }

    fn check_prompt_readiness(&self) -> nexus_pty::PromptReadiness {
        if self.state.alive.load(Ordering::SeqCst) {
            nexus_pty::PromptReadiness::Ready
        } else {
            nexus_pty::PromptReadiness::NotReady("opencode_plugin_dead".into())
        }
    }
}

impl OpenCodePluginInput {
    async fn send_captured(
        &self,
        text: &str,
        receipt_kind: InputReceiptKind,
        observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    ) -> Result<(), String> {
        if !self.is_alive() {
            return Err(plugin_bridge::ERR_BRIDGE_NOT_ALIVE.to_string());
        }
        let turn_id = self
            .state
            .next_id
            .fetch_add(1, Ordering::SeqCst)
            .to_string();
        let (tx, rx) = oneshot::channel();
        // An observed input settles at the headed plugin runtime's own persisted-user callback
        // (`/accepted`), not at turn completion: the turn then runs on while this returns.
        let (accepted_tx, accepted_rx) = if observer.is_some() {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let mut claim = PendingTurn {
            state: self.state.clone(),
            id: turn_id.clone(),
            armed: true,
        };
        {
            let mut turns = self.state.turns.lock().unwrap();
            if !self.is_alive() {
                return Err(plugin_bridge::ERR_BRIDGE_NOT_ALIVE.into());
            }
            if turns.teardown_held {
                return Err("opencode runtime is undergoing mode-switch teardown".into());
            }
            let turn = QueuedTurn {
                id: turn_id,
                text: text.to_string(),
                receipt_kind,
                completion: tx,
                observer,
                accepted: accepted_tx,
                acp: None,
            };
            // Lens prompts go ahead of bus input the plugin has not taken yet.
            if crate::daemon::input_priority::is_operator_prompt() {
                turns.queue.push_front(turn);
            } else {
                turns.queue.push_back(turn);
            }
            self.state.revision.fetch_add(1, Ordering::SeqCst);
        }
        self.state.notify.notify_one();
        let completion = async {
            match rx.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => Err(err),
                Err(_closed) => Err(plugin_bridge::ERR_COMPLETION_CHANNEL_CLOSED.to_string()),
            }
        };
        let outcome = tokio::time::timeout(self.state.turn_timeout, async {
            match accepted_rx {
                Some(accepted) => {
                    tokio::pin!(completion);
                    tokio::select! {
                        biased;
                        result = &mut completion => result,
                        Ok(()) = accepted => {
                            // Accepted into the headed plugin runtime's context: the running turn
                            // keeps its entry (and the bridge's busy evidence) until the plugin
                            // completes it.
                            claim.armed = false;
                            Ok(())
                        }
                    }
                }
                None => completion.await,
            }
        })
        .await;
        match outcome {
            Ok(result) => result,
            Err(_elapsed) => Err(nexus_pty::headed_delivery_uncertain_error(
                plugin_bridge::ERR_INPUT_RECEIPT_TIMED_OUT,
            )),
        }
    }
}

struct PendingTurn {
    state: Arc<BridgeState>,
    id: String,
    armed: bool,
}
impl Drop for PendingTurn {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut turns = self.state.turns.lock().unwrap();
        turns.queue.retain(|turn| turn.id != self.id);
        turns.finish_model(
            &self.id,
            &self.state.owner_id,
            "model_selection_outcome_unknown",
        );
        turns.active.remove(&self.id);
    }
}

/// Exclusive mode-switch teardown fence for an idle headed OpenCode plugin bridge.
pub(crate) struct OpenCodeIdleTeardownGuard {
    state: Arc<BridgeState>,
}

impl Drop for OpenCodeIdleTeardownGuard {
    fn drop(&mut self) {
        self.state.turns.lock().unwrap().teardown_held = false;
    }
}

#[derive(Default)]
struct Turns {
    queue: VecDeque<QueuedTurn>,
    active: HashMap<String, ActiveTurn>,
    models: ModelSelection,
    teardown_held: bool,
}

impl Turns {
    fn finish_model(&mut self, turn_id: &str, owner: &str, reason: &str) {
        if let Some(selection) = self
            .active
            .get_mut(turn_id)
            .and_then(|turn| turn.selection.take())
        {
            self.models.reject(owner, &selection, reason);
        }
    }
}

struct ActiveTurn {
    text: String,
    receipt_kind: InputReceiptKind,
    completion: oneshot::Sender<Result<(), String>>,
    observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    /// Signalled once the native persisted-user callback (`/accepted`) admitted this input.
    accepted_signal: Option<oneshot::Sender<()>>,
    binding: Option<NativeInputBinding>,
    selection_checked: bool,
    selection: Option<Selection>,
    accepting: bool,
    accepted: bool,
    acp: Option<Arc<acp::Operation>>,
    deadline: tokio::time::Instant,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct NativeInputBinding {
    #[serde(rename = "sessionID")]
    session_id: String,
    #[serde(rename = "messageID")]
    message_id: String,
}

struct PendingInterrupt {
    state: Arc<BridgeState>,
    id: String,
}
impl Drop for PendingInterrupt {
    fn drop(&mut self) {
        let mut interrupts = self.state.interrupts.lock().unwrap();
        interrupts.queue.retain(|req| req.id != self.id);
        interrupts.active.remove(&self.id);
    }
}

#[derive(Default)]
struct InterruptQueue {
    queue: VecDeque<QueuedInterrupt>,
    active: HashMap<String, oneshot::Sender<Result<(), String>>>,
}

struct QueuedInterrupt {
    id: String,
    completion: oneshot::Sender<Result<(), String>>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginInterrupt {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PluginInterruptAck {
    ok: bool,
    error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PluginStatus {
    busy: bool,
}

struct BridgeState {
    session_id: SessionId,
    token: String,
    events: Arc<dyn EventSink>,
    turn_timeout: Duration,
    turns: Mutex<Turns>,
    next_id: AtomicU64,
    notify: Notify,
    interrupts: Mutex<InterruptQueue>,
    interrupt_notify: Notify,
    alive: AtomicBool,
    owner_id: String,
    owner_valid: AtomicBool,
    native_busy: AtomicBool,
    status_observed: AtomicBool,
    revision: AtomicU64,
    model: Mutex<Option<ModelReporter>>,
    /// The immutable native root this bridge publishes children for, bound once by the
    /// launch handshake (`bind_child_root`, also set by `bind_model_root`). Child events name
    /// their root in the body, and the route accepts only this one.
    child_root: Mutex<Option<String>>,
    acp_authority: Mutex<Option<nexus_contracts::AgentId>>,
    acp_budget: Arc<Mutex<acp::Budget>>,
    acp_scopes: Mutex<Vec<std::sync::Weak<acp::Scope>>>,
    hook_record_port: OnceLock<Arc<dyn HookRecordPort>>,
    decision_port: OnceLock<Arc<dyn nexus_harness_core::HookDecisionPort>>,
    hook_instance_id: String,
    hook_sequence: AtomicU64,
    hook_record_timeout_ms: AtomicU64,
    model_state_publisher: OnceLock<Arc<dyn Fn(Value) + Send + Sync>>,
    subagents: OnceLock<(Option<String>, HarnessSubagentSink)>,
}

fn build_acp_state(state: &BridgeState) -> Value {
    let root = state.child_root.lock().unwrap().clone();
    let turns = state.turns.lock().unwrap();
    let available = state.alive.load(Ordering::SeqCst)
        && state.owner_valid.load(Ordering::SeqCst)
        && root.is_some()
        && turns.models.available();
    let methods: std::collections::BTreeSet<&'static str> = if available {
        [nexus_contracts::headed_models::QUEUE_MODEL_SWITCH]
            .into_iter()
            .collect()
    } else {
        Default::default()
    };
    json!({
        "backend": "headed", "initialize": null, "session": null,
        "revision": state.revision.load(Ordering::SeqCst),
        "nativeSessionId": root, "methods": methods,
        "modelCatalog": available.then(|| turns.models.catalog()),
        "reason": (!available).then_some("native_model_catalog_unavailable"),
        "modelSwitch": turns.models.facts(&state.owner_id)
    })
}

fn notify_model_state(state: &BridgeState) {
    if let Some(publisher) = state.model_state_publisher.get() {
        publisher(build_acp_state(state));
    }
}

struct ModelReporter {
    reporting: NativeModelReporting,
    root: Option<String>,
    seen: HashSet<String>,
    seen_bytes: usize,
    telemetry: OpenCodeTelemetry,
    // Private event order, including removal tombstones. Not a native token counter or turn ID.
    telemetry_sequences: HashMap<String, u64>,
    telemetry_id_bytes: usize,
}
impl Drop for ModelReporter {
    fn drop(&mut self) {
        self.reporting.sink().revoke();
    }
}

impl ModelReporter {
    fn observe(&mut self, info: &Value) -> bool {
        use nexus_contracts::model_report::ModelEvidenceValue;
        if !self
            .reporting
            .sink()
            .accepts_profile(self.reporting.profile().identity())
        {
            return false;
        }
        let Some(root) = self.root.as_deref() else {
            return true;
        };
        if let Some(envelope) = info.get("telemetry") {
            let Some(native) = info.get("info") else {
                return true;
            };
            if native.get("sessionID").and_then(Value::as_str) != Some(root) {
                return true;
            }
            if envelope.get("unavailable") == Some(&Value::Bool(true)) {
                return false;
            }
            let Some(id) = native
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| nexus_contracts::telemetry::TelemetryId::new(*id).is_ok())
            else {
                return true;
            };
            let Some(sequence) = envelope
                .get("sequence")
                .and_then(Value::as_u64)
                .filter(|n| *n > 0 && *n <= 9_007_199_254_740_991)
            else {
                return true;
            };
            if self
                .telemetry_sequences
                .get(id)
                .is_some_and(|old| *old >= sequence)
            {
                return true;
            }
            if !self.telemetry_sequences.contains_key(id) {
                if self.telemetry_sequences.len() >= 4096
                    || id.len() > 262144usize.saturating_sub(self.telemetry_id_bytes)
                {
                    return false;
                }
                self.telemetry_id_bytes += id.len();
            }
            self.telemetry_sequences.insert(id.to_owned(), sequence);
            let updates = if envelope.get("removed") == Some(&Value::Bool(true)) {
                self.telemetry.remove(id, root)
            } else {
                self.telemetry.observe_with_reserve(
                    native,
                    &envelope["contextCapacity"],
                    &envelope["outputReserve"],
                    root,
                    nexus_common::now(),
                )
            };
            for update in updates {
                let Some(profile) = self.reporting.profile().telemetry() else {
                    continue;
                };
                let capability = match &update {
                    nexus_contracts::telemetry::NativeTelemetryUpdate::Usage { .. } => {
                        profile.usage()
                    }
                    nexus_contracts::telemetry::NativeTelemetryUpdate::Context { .. } => {
                        profile.context()
                    }
                    _ => continue,
                };
                if capability.capability() == nexus_contracts::ModelEvidenceCapability::Supported
                    && !self.reporting.sink().observe_telemetry(update)
                {
                    return false;
                }
            }
            return true;
        }
        // Once this message's selection is accepted, later partial snapshots of that same
        // message must not clear it or refresh it as new evidence.
        if info.get("sessionID").and_then(Value::as_str) == Some(root)
            && info
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| self.seen.contains(id))
        {
            return true;
        }
        let Some(update) = plugin_bridge::selected_model(info, root, nexus_common::now()) else {
            return true;
        };
        let message = match &update.value {
            ModelEvidenceValue::Observed(value) => value.native_message_id.clone(),
            _ => None,
        };
        if let Some(message) = message.as_ref() {
            if self.seen.contains(message) {
                return true;
            }
            if self.seen.len() >= 4096
                || message.len() > 262144usize.saturating_sub(self.seen_bytes)
            {
                return false;
            }
        }
        if !self.reporting.sink().observe(update) {
            return false;
        }
        if let Some(message) = message {
            self.seen_bytes += message.len();
            self.seen.insert(message);
        }
        true
    }
}

struct QueuedTurn {
    id: String,
    text: String,
    receipt_kind: InputReceiptKind,
    completion: oneshot::Sender<Result<(), String>>,
    observer: Option<Arc<dyn TurnAcceptanceObserver>>,
    accepted: Option<oneshot::Sender<()>>,
    acp: Option<Arc<acp::Operation>>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginTurn {
    id: String,
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    acp: Option<acp::NativePrompt>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PluginTurnError {
    error: Option<String>,
    provider_error: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct PluginEvent {
    kind: AgentUpdateKind,
    #[serde(default)]
    data: Value,
}

/// Errors returned when the loopback server cannot start.
#[derive(Debug, Error)]
pub enum OpenCodePluginBridgeError {
    #[error("{}", nexus_harness_opencode::plugin_bridge::format_bridge_io_error(.0))]
    Io(#[from] std::io::Error),
    #[error("native model reporting: {0}")]
    Model(String),
}

async fn plugin_model_catalog(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(catalog): Json<NativeCatalog>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let accepted = {
        let root = state.child_root.lock().unwrap();
        let mut turns = state.turns.lock().unwrap();
        if root.as_deref() != Some(&catalog.session_id)
            || !state.alive.load(Ordering::SeqCst)
            || !state.owner_valid.load(Ordering::SeqCst)
        {
            return StatusCode::CONFLICT.into_response();
        }
        let accepted = turns.models.set_catalog(catalog.options);
        state.revision.fetch_add(1, Ordering::SeqCst);
        accepted
    };
    if accepted {
        notify_model_state(&state);
        StatusCode::NO_CONTENT
    } else {
        StatusCode::BAD_REQUEST
    }
    .into_response()
}

async fn take_model_selection(
    State(state): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    Json(binding): Json<NativeInputBinding>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let reply = {
        let root = state.child_root.lock().unwrap();
        let mut turns = state.turns.lock().unwrap();
        if root.as_deref() != Some(&binding.session_id)
            || !state.alive.load(Ordering::SeqCst)
            || !state.owner_valid.load(Ordering::SeqCst)
        {
            return StatusCode::CONFLICT.into_response();
        }
        let Turns { active, models, .. } = &mut *turns;
        let Some(turn) = active.get_mut(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if turn.binding.as_ref() != Some(&binding) || turn.accepted {
            return StatusCode::CONFLICT.into_response();
        }
        if !turn.selection_checked {
            turn.selection_checked = true;
            turn.selection = models.take(&state.owner_id);
        } else if turn
            .selection
            .as_ref()
            .is_some_and(|selection| !models.recheck(&state.owner_id, selection))
        {
            // The same prepared prompt may return after native activity. Never
            // claim another model choice for this turn.
            turn.selection = None;
        }
        state.revision.fetch_add(1, Ordering::SeqCst);
        match &turn.selection {
            Some(selection) => Some(selection.native_override()),
            None => None,
        }
    };
    notify_model_state(&state);
    match reply {
        Some(selection) => Json(selection).into_response(),
        None => StatusCode::NO_CONTENT.into_response(),
    }
}

async fn plugin_model(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(info): Json<Value>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut confirmed = false;
    {
        if let Some(root) = state.child_root.lock().unwrap().as_deref() {
            let mut turns = state.turns.lock().unwrap();
            if state.alive.load(Ordering::SeqCst) && state.owner_valid.load(Ordering::SeqCst) {
                if let Some(selection) = turns.active.values_mut().find_map(|turn| {
                    let binding = turn.binding.as_ref()?;
                    if binding.session_id == root
                        && turn
                            .selection
                            .as_ref()?
                            .matches(&info, root, &binding.message_id)
                    {
                        turn.selection.take()
                    } else {
                        None
                    }
                }) {
                    turns.models.confirm(&state.owner_id, &selection, root);
                    state.revision.fetch_add(1, Ordering::SeqCst);
                    confirmed = true;
                }
            }
        }
    }
    if confirmed {
        notify_model_state(&state);
    }
    let mut model = state.model.lock().unwrap();
    if state.alive.load(Ordering::SeqCst)
        && model.as_mut().is_some_and(|model| !model.observe(&info))
    {
        model.take();
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn next_turn(State(state): State<Arc<BridgeState>>, headers: HeaderMap) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let timeout = tokio::time::sleep(Duration::from_secs(25));
    tokio::pin!(timeout);
    loop {
        if !state.alive.load(Ordering::SeqCst) {
            return StatusCode::NO_CONTENT.into_response();
        }
        {
            let mut turns = state.turns.lock().unwrap();
            if !state.alive.load(Ordering::SeqCst) {
                return StatusCode::NO_CONTENT.into_response();
            }
            while let Some(turn) = turns.queue.pop_front() {
                if turn.acp.as_ref().is_some_and(|op| op.is_retired()) {
                    continue;
                }
                let native = turn.acp.as_ref().map(|operation| operation.native());
                turns.active.insert(
                    turn.id.clone(),
                    ActiveTurn {
                        text: turn.text.clone(),
                        receipt_kind: turn.receipt_kind,
                        completion: turn.completion,
                        observer: turn.observer,
                        accepted_signal: turn.accepted,
                        binding: native.as_ref().map(|native| native.binding.clone()),
                        selection_checked: false,
                        selection: None,
                        accepting: false,
                        accepted: false,
                        acp: turn.acp,
                        deadline: tokio::time::Instant::now() + state.turn_timeout,
                    },
                );
                return Json(PluginTurn {
                    id: turn.id,
                    text: turn.text,
                    acp: native,
                })
                .into_response();
            }
        }
        tokio::select! {
            _ = state.notify.notified() => {}
            _ = &mut timeout => return StatusCode::NO_CONTENT.into_response(),
        }
    }
}

async fn bind_turn(
    State(state): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    Json(binding): Json<NativeInputBinding>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !binding.session_id.starts_with("ses_")
        || !binding.message_id.starts_with("msg_")
        || binding.session_id.len() > 4096
        || binding.message_id.len() > 4096
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    {
        let mut turns = state.turns.lock().unwrap();
        let Some(turn) = turns.active.get_mut(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if !state.alive.load(Ordering::SeqCst)
            || turn
                .acp
                .as_ref()
                .is_some_and(|operation| operation.is_retired())
            || turn.binding.as_ref().is_some_and(|old| old != &binding)
        {
            return StatusCode::CONFLICT.into_response();
        }
        turn.binding = Some(binding.clone());
    }
    append_bridge_hook_record(
        &state,
        "turn.bound",
        json!({
            "turnId": id,
            "nativeSessionId": binding.session_id,
            "nativeMessageId": binding.message_id,
        }),
    )
    .await;
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct NativeInputReceipt {
    #[serde(flatten)]
    binding: NativeInputBinding,
    text: Option<String>,
}

async fn accept_turn(
    State(state): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    Json(receipt): Json<NativeInputReceipt>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let binding = receipt.binding;
    let (observer, canonical_echo) = {
        let mut turns = state.turns.lock().unwrap();
        let Some(turn) = turns.active.get_mut(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if !state.alive.load(Ordering::SeqCst) || turn.binding.as_ref() != Some(&binding) {
            return StatusCode::CONFLICT.into_response();
        }
        if !receipt
            .text
            .as_deref()
            .is_some_and(|text| matches_input_with_kind(&turn.receipt_kind, &turn.text, text))
        {
            return StatusCode::CONFLICT.into_response();
        }
        if turn.accepting {
            // Never replay the observer or acknowledge its still-pending effect.
            return StatusCode::CONFLICT.into_response();
        }
        let observer = if turn.accepted {
            None
        } else {
            turn.observer.clone()
        };
        turn.accepting = true;
        (observer, turn.observer.is_some())
    };
    // Admission linearizes under the exact captured turn lock; no await holds it.
    if let Some(observer) = observer {
        observer.accepted().await;
    }
    {
        let mut turns = state.turns.lock().unwrap();
        let Some(turn) = turns.active.get_mut(&id) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        if !state.alive.load(Ordering::SeqCst) || turn.binding.as_ref() != Some(&binding) {
            return StatusCode::CONFLICT.into_response();
        }
        turn.accepting = false;
        turn.accepted = true;
        if let Some(signal) = turn.accepted_signal.take() {
            let _ = signal.send(());
        }
    }
    append_bridge_hook_record(
        &state,
        "turn.accepted",
        json!({
            "turnId": id,
            "nativeSessionId": binding.session_id,
            "nativeMessageId": binding.message_id,
            "canonicalEcho": canonical_echo,
        }),
    )
    .await;
    Json(json!({"canonicalEcho": canonical_echo})).into_response()
}

async fn complete_turn(
    State(state): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let turn = {
        let mut turns = state.turns.lock().unwrap();
        if turns.active.get(&id).is_some_and(|turn| turn.acp.is_some()) {
            return StatusCode::CONFLICT.into_response();
        }
        if turns.active.get(&id).is_some_and(|turn| turn.accepting) {
            return StatusCode::CONFLICT.into_response();
        }
        turns.finish_model(&id, &state.owner_id, "native_model_confirmation_missing");
        turns.active.remove(&id)
    };
    if let Some(turn) = turn {
        state.status_observed.store(true, Ordering::SeqCst);
        state.revision.fetch_add(1, Ordering::SeqCst);
        if let Some((_, sink)) = state.subagents.get() {
            sink.registry()
                .record_hook_event(&state.session_id.0, "Stop", None);
        }
        let native_session_id = turn
            .binding
            .as_ref()
            .map(|b| b.session_id.clone())
            .or_else(|| state.child_root.lock().unwrap().clone());
        let outcome_ok = !(turn.observer.is_some() && !turn.accepted);
        let outcome = if outcome_ok {
            Ok(())
        } else {
            Err(nexus_pty::headed_delivery_uncertain_error(
                plugin_bridge::ERR_INPUT_RECEIPT_MISSING,
            ))
        };
        let _ = turn.completion.send(outcome);
        let mut payload = json!({
            "turnId": id,
            "status": if outcome_ok { "completed" } else { "uncertain" },
        });
        if let Some(root) = native_session_id {
            payload["nativeSessionId"] = Value::String(root);
        }
        append_bridge_hook_record(&state, "turn.completed", payload).await;
        StatusCode::NO_CONTENT.into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "unknown turn" })),
        )
            .into_response()
    }
}

async fn error_turn(
    State(state): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<PluginTurnError>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let turn = {
        let mut turns = state.turns.lock().unwrap();
        if turns.active.get(&id).is_some_and(|turn| turn.acp.is_some()) {
            return StatusCode::CONFLICT.into_response();
        }
        turns.finish_model(&id, &state.owner_id, "native_turn_failed");
        turns.active.remove(&id)
    };
    if let Some(turn) = turn {
        state.status_observed.store(true, Ordering::SeqCst);
        state.revision.fetch_add(1, Ordering::SeqCst);
        if let Some((_, sink)) = state.subagents.get() {
            sink.registry()
                .record_hook_event(&state.session_id.0, "StopFailure", None);
        }
        let native_session_id = turn
            .binding
            .as_ref()
            .map(|b| b.session_id.clone())
            .or_else(|| state.child_root.lock().unwrap().clone());
        let has_provider_error = body
            .provider_error
            .as_ref()
            .is_some_and(|value| !value.is_null());
        let raw_reason = body.error.clone();
        let message = plugin_turn_error_message(body);
        if let Some(nexus_contracts::ports::InjectError::ProviderLimit(limit)) =
            nexus_harness_opencode::plugin_bridge::classify_provider_error(
                &state.session_id,
                &message,
            )
        {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let reason_text = raw_reason
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("{:?}", limit.reason));
            let mut event_data = json!({
                "kind": "proxy_error",
                "state": "failed",
                "tier": "proxy",
                "errorKind": "rate_limit",
                "status": 429,
                "quotaExhausted": true,
                "ts": now_ms,
                "sessionId": state.session_id.0,
                "harness": "opencode",
                "provider": limit.provider.unwrap_or_else(|| "opencode".into()),
                "model": limit.model,
                "resetAt": limit.reset_hint.as_ref().map(|h| h.unix_ms),
                "source": limit.source,
                "reason": reason_text,
            });
            if let Some(hint) = limit.reset_hint.as_ref() {
                event_data["retryAfterMs"] = json!(hint.unix_ms.saturating_sub(now_ms));
            }
            state
                .events
                .emit(WsEvent::AgentUpdate {
                    session_id: state.session_id.clone(),
                    kind: AgentUpdateKind::DeliveryStatus,
                    data: event_data,
                })
                .await;
        }
        let _ = turn.completion.send(Err(message));
        let mut payload = json!({
            "turnId": id,
            "hasProviderError": has_provider_error,
        });
        if let Some(root) = native_session_id {
            payload["nativeSessionId"] = Value::String(root);
        }
        append_bridge_hook_record(&state, "turn.error", payload).await;
        StatusCode::NO_CONTENT.into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "unknown turn" })),
        )
            .into_response()
    }
}

async fn plugin_status(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(body): Json<PluginStatus>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if state.alive.load(Ordering::SeqCst) && state.owner_valid.load(Ordering::SeqCst) {
        let prev_busy = state.native_busy.swap(body.busy, Ordering::SeqCst);
        let was_observed = state.status_observed.swap(true, Ordering::SeqCst);
        state.revision.fetch_add(1, Ordering::SeqCst);
        if !body.busy {
            if let Some((_, sink)) = state.subagents.get() {
                sink.registry()
                    .record_hook_event(&state.session_id.0, "Stop", None);
            }
        }
        if !was_observed || prev_busy != body.busy {
            let native_root = state.child_root.lock().unwrap().clone();
            let mut payload = json!({ "busy": body.busy });
            if let Some(root) = native_root {
                payload["nativeSessionId"] = Value::String(root);
            }
            append_bridge_hook_record(&state, "session.status", payload).await;
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn next_interrupt(State(state): State<Arc<BridgeState>>, headers: HeaderMap) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let timeout = tokio::time::sleep(Duration::from_secs(25));
    tokio::pin!(timeout);
    loop {
        if !state.alive.load(Ordering::SeqCst) || !state.owner_valid.load(Ordering::SeqCst) {
            return StatusCode::NO_CONTENT.into_response();
        }
        {
            let mut interrupts = state.interrupts.lock().unwrap();
            if !state.alive.load(Ordering::SeqCst) || !state.owner_valid.load(Ordering::SeqCst) {
                return StatusCode::NO_CONTENT.into_response();
            }
            if let Some(req) = interrupts.queue.pop_front() {
                interrupts.active.insert(req.id.clone(), req.completion);
                return Json(PluginInterrupt { id: req.id }).into_response();
            }
        }
        tokio::select! {
            _ = state.interrupt_notify.notified() => {}
            _ = &mut timeout => return StatusCode::NO_CONTENT.into_response(),
        }
    }
}

async fn ack_interrupt(
    State(state): State<Arc<BridgeState>>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<PluginInterruptAck>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let waiter = state.interrupts.lock().unwrap().active.remove(&id);
    if let Some(waiter) = waiter {
        let outcome = if body.ok {
            Ok(())
        } else {
            Err(body
                .error
                .unwrap_or_else(|| "plugin abort failed".to_string()))
        };
        let _ = waiter.send(outcome);
        StatusCode::NO_CONTENT.into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "unknown interrupt" })),
        )
            .into_response()
    }
}

fn plugin_turn_error_message(body: PluginTurnError) -> String {
    let message = body
        .error
        .unwrap_or_else(|| plugin_bridge::ERR_TURN_FAILED.to_string());
    if let Some(provider_error) = body.provider_error.filter(|value| !value.is_null()) {
        return format!(
            "{OPENCODE_PROVIDER_ERROR_PREFIX}{}",
            json!({
                "error": message,
                "providerError": provider_error,
            })
        );
    }
    message
}

async fn plugin_permission(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some(port) = state.decision_port.get().cloned() else {
        return (
            StatusCode::OK,
            Json(json!({ "status": "deny", "reason": "no_decision_port" })),
        )
            .into_response();
    };
    let req_id = body
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(|s| format!("opencode:{}:{}", state.session_id.0, s))
        .unwrap_or_else(|| {
            format!(
                "opencode:{}:{}",
                state.session_id.0,
                uuid::Uuid::new_v4().simple()
            )
        });
    let title = body
        .get("title")
        .and_then(Value::as_str)
        .or_else(|| body.get("type").and_then(Value::as_str))
        .map(|s| s.chars().take(160).collect::<String>());
    let tool_call_id = body
        .get("callID")
        .or_else(|| body.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("opencode_permission")
        .to_string();
    let perm_req = nexus_harness_core::PermissionRequestRecord {
        request_id: req_id,
        session_id: state.session_id.0.clone(),
        runtime_id: state.session_id.0.clone(),
        harness: "opencode".to_string(),
        mode: nexus_harness_core::HarnessMode::Headed,
        tool_call_id,
        tool_title: title,
        options: vec![
            nexus_harness_core::PermissionOptionSpec {
                option_id: "allow_once".to_string(),
                name: "Allow once".to_string(),
                kind: nexus_harness_core::PermissionOptionKindSpec::AllowOnce,
            },
            nexus_harness_core::PermissionOptionSpec {
                option_id: "allow_always".to_string(),
                name: "Always allow".to_string(),
                kind: nexus_harness_core::PermissionOptionKindSpec::AllowAlways,
            },
            nexus_harness_core::PermissionOptionSpec {
                option_id: "reject_once".to_string(),
                name: "Deny".to_string(),
                kind: nexus_harness_core::PermissionOptionKindSpec::RejectOnce,
            },
        ],
        deadline_ms: Some(300_000),
        raw_input: Some(body),
    };
    match port.request_permission(perm_req).await {
        Ok(nexus_harness_core::PermissionDecisionOutcome::Selected { option_id, .. })
            if option_id == "allow_once" || option_id == "allow_always" =>
        {
            (
                StatusCode::OK,
                Json(json!({ "status": "allow", "optionId": option_id })),
            )
                .into_response()
        }
        Ok(nexus_harness_core::PermissionDecisionOutcome::Selected { option_id, .. }) => (
            StatusCode::OK,
            Json(json!({ "status": "deny", "optionId": option_id })),
        )
            .into_response(),
        Ok(nexus_harness_core::PermissionDecisionOutcome::Cancelled { .. }) | Err(_) => {
            (StatusCode::OK, Json(json!({ "status": "deny" }))).into_response()
        }
    }
}

async fn plugin_event(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(body): Json<PluginEvent>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Value::Object(mut map) = body.data else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "event data must be a JSON object" })),
        )
            .into_response();
    };
    // C-TOOL v1 tool payloads are deliberately bounded and portable-JSON normalized before
    // entering EventSink so oversized, binary, deep, wide, or non-portable values cannot break
    // downstream recording hooks.
    let data = if body.kind == AgentUpdateKind::ToolCall {
        Value::Object(nexus_transcript::sanitize_tool_call_object(map))
    } else {
        ensure_opencode_plugin_event_id(body.kind, &mut map);
        Value::Object(map)
    };
    // T-209 / T-341: record-first strictly body-free coarse lifecycle events (never text/thinking/
    // user_input deltas) with bounded non-fatal persistence before publishing downstream.
    match body.kind {
        AgentUpdateKind::ToolCall => {
            let native_root = state.child_root.lock().unwrap().clone();
            let metadata =
                opencode_hooks::sanitize_opencode_tool_metadata(&data, native_root.as_deref());
            append_bridge_hook_record(&state, "tool.call", metadata).await;
        }
        AgentUpdateKind::TurnEnd => {
            let native_root = state.child_root.lock().unwrap().clone();
            let mut payload = json!({});
            if let Some(root) = native_root {
                payload["nativeSessionId"] = Value::String(root);
            }
            append_bridge_hook_record(&state, "turn.end", payload).await;
        }
        _ => {}
    }
    state
        .events
        .emit(WsEvent::AgentUpdate {
            session_id: state.session_id.clone(),
            kind: body.kind,
            data,
        })
        .await;
    StatusCode::NO_CONTENT.into_response()
}

fn ensure_opencode_plugin_event_id(
    kind: AgentUpdateKind,
    map: &mut serde_json::Map<String, Value>,
) {
    let has_non_empty = |map: &serde_json::Map<String, Value>, keys: &[&str]| {
        keys.iter().any(|k| {
            map.get(*k)
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|v| !v.is_empty())
        })
    };
    match kind {
        AgentUpdateKind::Text | AgentUpdateKind::Thinking => {
            if !has_non_empty(map, &["itemId", "item_id"]) {
                let fallback = map
                    .get("nativeMessageId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        let prefix = if kind == AgentUpdateKind::Text {
                            "opencode_msg"
                        } else {
                            "opencode_thought"
                        };
                        format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
                    });
                map.insert("itemId".into(), Value::String(fallback));
            }
        }
        AgentUpdateKind::UserInput => {
            if !has_non_empty(map, &["clientMessageId", "client_message_id"]) {
                let fallback = map
                    .get("nativeMessageId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("opencode_user_{}", uuid::Uuid::new_v4().simple()));
                map.insert("clientMessageId".into(), Value::String(fallback));
            }
        }
        _ => {}
    }
}

/// One native child stream update from the plugin: a subagent session's part, status or idle,
/// attributed by the plugin (harness-owned) and routed to the child lane, never the parent's.
#[derive(Debug, Deserialize)]
struct PluginChildEvent {
    child: ChildStream,
    kind: AgentUpdateKind,
    #[serde(rename = "sourceRef")]
    source_ref: String,
    #[serde(default)]
    data: Value,
}

async fn plugin_child_event(
    State(state): State<Arc<BridgeState>>,
    headers: HeaderMap,
    Json(body): Json<PluginChildEvent>,
) -> Response {
    if !authorized(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if body.child.harness != nexus_harness_opencode::HARNESS_ID
        || body.child.root.is_empty()
        || body.source_ref.is_empty()
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    // Child publication is bound to the launch-captured root, never to the caller's claim.
    let bound = state.child_root.lock().unwrap().clone();
    match bound.as_deref() {
        None => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "root_unbound" })),
            )
                .into_response();
        }
        Some(root) if root != body.child.root => {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": "root_mismatch" })),
            )
                .into_response();
        }
        Some(_) => {}
    }
    let mut data = body.data;
    if let Value::Object(ref mut map) = data {
        if body.kind != AgentUpdateKind::ToolCall {
            ensure_opencode_plugin_event_id(body.kind, map);
        }
    }
    if let Some((agent_id, sink)) = state.subagents.get() {
        if body.child.resolution == ChildResolution::LineageVerified {
            let child_key = body
                .child
                .locator
                .strip_prefix("opencode:session/")
                .unwrap_or(body.child.locator.as_str())
                .trim();
            if !child_key.is_empty() {
                let subagent_id = format!("opencode-subagent-{child_key}");
                match body.kind {
                    AgentUpdateKind::TurnEnd => {
                        sink.remove_live(&state.session_id.0, &subagent_id);
                    }
                    AgentUpdateKind::UserInput
                    | AgentUpdateKind::Text
                    | AgentUpdateKind::Thinking
                    | AgentUpdateKind::ToolCall
                    | AgentUpdateKind::Plan
                    | AgentUpdateKind::Compaction => {
                        let task = data
                            .get("title")
                            .or_else(|| data.get("tool"))
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        sink.upsert_live(
                            &state.session_id.0,
                            agent_id.as_deref(),
                            RuntimeSubagentSummary {
                                id: subagent_id,
                                who: "opencode subagent".to_string(),
                                kind: RuntimeSubagentKind::OpenCodeSubagent,
                                task,
                                started_at: nexus_common::now(),
                                model: None,
                                live: true,
                            },
                        );
                    }
                    _ => {}
                }
            }
        }
    }
    state
        .events
        .emit(WsEvent::ChildAgentUpdate {
            session_id: state.session_id.clone(),
            child: body.child,
            kind: body.kind,
            source_ref: body.source_ref,
            data,
        })
        .await;
    StatusCode::NO_CONTENT.into_response()
}

fn authorized(state: &BridgeState, headers: &HeaderMap) -> bool {
    bearer_token(headers)
        .or_else(|| header_value(headers, "x-nexus-token"))
        .is_some_and(|token| token == state.token)
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = header_value(headers, "authorization")?;
    value.strip_prefix("Bearer ")
}

fn header_value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

fn build_bridge_hook_record(
    state: &BridgeState,
    event: &'static str,
    payload: Value,
) -> Option<(
    Arc<dyn HookRecordPort>,
    nexus_harness_core::HarnessHookRecord,
    Duration,
)> {
    let port = state.hook_record_port.get()?.clone();
    let seq = state.hook_sequence.fetch_add(1, Ordering::Relaxed) + 1;
    let record = opencode_hooks::opencode_plugin_hook_record(
        event,
        &state.session_id.0,
        &state.session_id.0,
        &state.hook_instance_id,
        seq,
        now_ms(),
        payload,
    )?;
    let timeout = Duration::from_millis(state.hook_record_timeout_ms.load(Ordering::SeqCst).max(1));
    Some((port, record, timeout))
}

async fn persist_bridge_hook_record(
    port: Arc<dyn HookRecordPort>,
    record: nexus_harness_core::HarnessHookRecord,
    timeout: Duration,
) {
    let occurrence_id = record.occurrence_id.clone();
    let event = record.event.clone();
    let session_id = record.session_id.clone();
    match tokio::time::timeout(timeout, port.append_record(record)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => {
            tracing::warn!(
                target: "nexus::opencode_plugin_bridge",
                occurrence_id = %occurrence_id,
                event = %event,
                session_id = %session_id,
                %error,
                "failed to persist opencode plugin hook record"
            );
        }
        Err(_) => {
            tracing::warn!(
                target: "nexus::opencode_plugin_bridge",
                occurrence_id = %occurrence_id,
                event = %event,
                session_id = %session_id,
                timeout_ms = timeout.as_millis() as u64,
                "timed out persisting opencode plugin hook record"
            );
        }
    }
}

async fn append_bridge_hook_record(state: &BridgeState, event: &'static str, payload: Value) {
    if let Some((port, record, timeout)) = build_bridge_hook_record(state, event, payload) {
        persist_bridge_hook_record(port, record, timeout).await;
    }
}

fn spawn_bridge_hook_record(state: &Arc<BridgeState>, event: &'static str, payload: Value) {
    if let Some((port, record, timeout)) = build_bridge_hook_record(state, event, payload) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(persist_bridge_hook_record(port, record, timeout));
        }
    }
}

/// Classify an ordered tail of OpenCode native `event` table rows into `Some(true)` (open turn),
/// `Some(false)` (verified idle), or `None` (inconclusive / empty).
pub(crate) fn classify_opencode_adopted_events(
    rows: &[nexus_agent::adapter::opencode::native::OpenCodeEventRow],
) -> Option<bool> {
    let mut busy: Option<bool> = None;
    for row in rows {
        match row.event_type.as_str() {
            "session.idle" | "session.idle.1" | "session.error" | "session.error.1"
            | "turn.completed" | "turn.error" | "turn.end" => {
                busy = Some(false);
            }
            "session.status" | "session.status.1" => {
                if let Some(status_type) = row.data.pointer("/status/type").and_then(Value::as_str)
                {
                    match status_type {
                        "idle" => busy = Some(false),
                        "busy" | "retry" => busy = Some(true),
                        _ => {}
                    }
                } else if let Some(flag) = row.data.get("busy").and_then(Value::as_bool) {
                    busy = Some(flag);
                }
            }
            "message.updated" | "message.updated.1" => {
                if let Some(info) = row.data.get("info") {
                    match info.get("role").and_then(Value::as_str) {
                        Some("user") => busy = Some(true),
                        Some("assistant") => {
                            if info.get("error").is_some_and(|v| !v.is_null()) {
                                busy = Some(false);
                            } else if let Some(finish) = info.get("finish").and_then(Value::as_str)
                            {
                                if finish == "tool-calls" {
                                    busy = Some(true);
                                } else if matches!(
                                    finish,
                                    "stop"
                                        | "end_turn"
                                        | "length"
                                        | "content-filter"
                                        | "error"
                                        | "cancelled"
                                        | "aborted"
                                ) {
                                    busy = Some(false);
                                }
                            } else if info
                                .pointer("/time/completed")
                                .is_some_and(|v| v.is_i64() || v.is_u64())
                            {
                                busy = Some(false);
                            }
                        }
                        _ => {}
                    }
                }
            }
            "message.part.updated" | "message.part.updated.1" => {
                if let Some(part) = row.data.get("part") {
                    match part.get("type").and_then(Value::as_str) {
                        Some("step-start") => busy = Some(true),
                        Some("step-finish") => {
                            let reason =
                                part.get("reason").and_then(Value::as_str).unwrap_or("stop");
                            if reason == "tool-calls" {
                                busy = Some(true);
                            } else if matches!(
                                reason,
                                "stop" | "end_turn" | "length" | "error" | "cancelled" | "aborted"
                            ) {
                                busy = Some(false);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    busy
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<OpenCodePluginBridge>();
    assert_send_sync::<OpenCodePluginInput>();
    assert_send_sync::<SocketAddr>();
}
