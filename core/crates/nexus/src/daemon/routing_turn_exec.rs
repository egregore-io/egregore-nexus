//! `RoutingTurnExec` — per-session turn router for codex app-server, PTY, and ACP agents.
//!
//! Dispatches each turn to the right backend in priority order:
//! 1. **codex app-server bound** → deliver via [`CodexAppServerTransport`] (`turn/start` RPC)
//! 2. **PTY bound** → deliver via [`PtyTransport`] (native TUI, bracketed-paste write)
//! 3. **neither** → headless path: delegate to the ACP [`AgentTurnExecutionPort`]
//!
//! `launch` and `remove` are NOT routed here — app.rs handles those directly per-path.

use std::sync::Arc;

use async_trait::async_trait;

use nexus_common::{render_identified_input_for, render_injected_turn_for};
use nexus_contracts::ids::{AgentId, SessionId};
use nexus_contracts::ports::{
    AgentTurnExecutionPort, ContractError, EventSink, IdentityPort, InjectError, InjectResult,
    InputHealth, PortResult,
};
use nexus_contracts::{
    AcpSessionPort, NexusBatch, RemoveRequest, RemoveResponse, SpawnRequest, SpawnResponse,
    SteerCapability, SteerResponse, WsEvent,
};
use nexus_harness_codex::CodexAppServerTransport;

use crate::daemon::acp_turn_dispatch;
use crate::daemon::delivery_confirmation::DeliveryConfirmationTracker;
use crate::daemon::gateway_stream_socket::GatewayStreamPublisher;
use crate::daemon::headed_acp::{HeadedAcpPolicy, HeadedRequestPort};
use crate::daemon::pty_supervisor::PtySupervisor;
use crate::daemon::pty_transport::{configuration_outcome_unknown, PtyTransport};
use crate::daemon::routed_acp_sessions::RoutedAcpSessionPort;

/// Daemon hook for app-server auth/setup state transitions observed during turn delivery.
#[async_trait]
pub(crate) trait CodexSetupStateHook: Send + Sync {
    async fn on_operator_action(
        &self,
        session: &SessionId,
        binding: &nexus_harness_codex::app_server::transport::CodexViewerReadiness,
    );
    async fn on_turn_accepted(
        &self,
        session: &SessionId,
        binding: &nexus_harness_codex::app_server::transport::CodexViewerReadiness,
    );
}

#[async_trait]
pub(crate) trait TurnSignInHook: Send + Sync {
    async fn on_turn_result(&self, session: &SessionId, result: &Result<(), InjectError>);
    async fn on_prompt_result(&self, session: &SessionId, result: &PortResult<()>);
}

/// Text delivery and per-method configuration share existing runtime bindings. Live protocol
/// attachment is routed independently; configuration never launches a replacement backend.
pub struct RoutingTurnExec {
    codex: CodexAppServerTransport,
    pty: PtyTransport,
    acp: Arc<dyn AgentTurnExecutionPort>,
    acp_sessions: Option<Arc<dyn AcpSessionPort>>,
    identity: Option<Arc<dyn IdentityPort>>,
    supervisor: Option<Arc<PtySupervisor>>,
    delivery_confirmation: Arc<std::sync::OnceLock<Arc<DeliveryConfirmationTracker>>>,
    codex_setup_hook: Arc<std::sync::OnceLock<Arc<dyn CodexSetupStateHook>>>,
    sign_in_hook: Arc<std::sync::OnceLock<Arc<dyn TurnSignInHook>>>,
}

impl RoutingTurnExec {
    pub fn new(
        codex: CodexAppServerTransport,
        pty: PtyTransport,
        acp: Arc<dyn AgentTurnExecutionPort>,
    ) -> Self {
        Self {
            codex,
            pty,
            acp,
            acp_sessions: None,
            identity: None,
            supervisor: None,
            delivery_confirmation: Arc::new(std::sync::OnceLock::new()),
            codex_setup_hook: Arc::new(std::sync::OnceLock::new()),
            sign_in_hook: Arc::new(std::sync::OnceLock::new()),
        }
    }

    pub fn with_delivery_confirmation(
        self,
        tracker: Arc<DeliveryConfirmationTracker>,
    ) -> Self {
        let _ = self.delivery_confirmation.set(tracker);
        self
    }

    pub(crate) fn delivery_confirmation_slot(
        &self,
    ) -> Arc<std::sync::OnceLock<Arc<DeliveryConfirmationTracker>>> {
        self.delivery_confirmation.clone()
    }

    fn bus_batch_ids(
        batch: &NexusBatch,
        accepted_event: Option<&WsEvent>,
    ) -> (String, Vec<String>) {
        let individual: Vec<String> = if !batch.message_ids.is_empty() {
            batch.message_ids.iter().map(|id| id.0.clone()).collect()
        } else if let Some(WsEvent::AgentUpdate { data, .. }) = accepted_event {
            data.get("messageIds")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                        .map(ToOwned::to_owned)
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        if let Some(WsEvent::AgentUpdate { data, .. }) = accepted_event {
            if let Some(cid) = data
                .get("clientMessageId")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return (cid.to_owned(), individual);
            }
        }
        let batch_id = if individual.is_empty() {
            "bus:empty".to_string()
        } else {
            format!("bus:{}", individual.join(","))
        };
        (batch_id, individual)
    }

    fn bus_event_ids(accepted_event: &WsEvent) -> Option<(String, Vec<String>)> {
        let WsEvent::AgentUpdate {
            kind: nexus_contracts::AgentUpdateKind::UserInput,
            data,
            ..
        } = accepted_event
        else {
            return None;
        };
        let cid = data
            .get("clientMessageId")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| s.starts_with("bus:"))
            .map(ToOwned::to_owned)?;
        let individual: Vec<String> = data
            .get("messageIds")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        Some((cid, individual))
    }

    fn rendered_bus_batch_text(&self, recipient: &SessionId, batch: &NexusBatch) -> String {
        if self.bound_acp_port(recipient).is_some()
            || self.codex.is_bound(recipient)
            || self.pty.is_bound(recipient)
        {
            render_identified_input_for(batch, &recipient.0)
        } else {
            render_injected_turn_for(batch, &recipient.0)
        }
    }

    fn register_bus_prompt_ref(
        &self,
        recipient: &SessionId,
        client_message_id: &str,
        individual_ids: &[String],
        text: &str,
    ) {
        let Some(tracker) = self.delivery_confirmation.get() else {
            return;
        };
        if self.bound_acp_port(recipient).is_some() || self.pty.is_bound(recipient) {
            tracker.expect_bus_typed(&recipient.0, text, client_message_id, individual_ids);
        } else {
            tracker.note_delivered_prompt(&recipient.0, client_message_id, text);
        }
    }

    fn forget_bus_prompt_ref(&self, session_id: &str, client_message_id: &str) {
        if let Some(tracker) = self.delivery_confirmation.get() {
            tracker.forget_bus_typed(session_id, client_message_id);
        }
    }

    fn contract_never_entered_harness(err: &ContractError) -> bool {
        if err.code == nexus_contracts::codes::DELIVERY_UNCERTAIN
            || err.message.starts_with("headed_delivery_uncertain:")
        {
            return false;
        }
        let lower = err.message.to_ascii_lowercase();
        !lower.contains("outcome unknown") && !lower.contains("uncertain")
    }

    fn inject_error_never_entered_harness(err: &InjectError) -> bool {
        match err {
            InjectError::Deferred { .. }
            | InjectError::OperatorAction(_)
            | InjectError::OperatorActionHold { .. } => true,
            InjectError::Contract(contract) => Self::contract_never_entered_harness(contract),
            InjectError::ProviderLimit(_)
            | InjectError::ProviderError(_)
            | InjectError::CompletionTimeout { .. } => false,
        }
    }

    /// Mount an explicit [`AcpSessionPort`] so bound headed/priority sessions dispatch prompts
    /// and bus batches strictly through the ACP session port (refusing non-ACP owners with no
    /// raw PTY fallback).
    pub fn with_acp_session_port(mut self, acp_sessions: Arc<dyn AcpSessionPort>) -> Self {
        self.acp_sessions = Some(acp_sessions);
        self
    }

    pub fn with_identity(mut self, identity: Arc<dyn IdentityPort>) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Build and mount the daemon-internal [`RoutedAcpSessionPort`] for production dispatch.
    /// Serves headed Claude, headed agy, headed Hermes, headed OpenCode, headed Codex app-server,
    /// and headless ACP through the single ACP session port, while refusing owners without an ACP
    /// adapter with zero fallback.
    pub(crate) fn with_daemon_acp_sessions(
        self,
        headless: Arc<dyn AcpSessionPort>,
        gateway_stream: Option<GatewayStreamPublisher>,
        headed_requests: Arc<std::sync::OnceLock<Arc<dyn HeadedRequestPort>>>,
    ) -> Self {
        let priority = self.codex.clone();
        let codex_acp = self
            .codex
            .acp_session_port_from_setting(Some("existing-unattended"))
            .expect("valid daemon-internal codex ACP setting");
        let updates = gateway_stream.unwrap_or_else(|| GatewayStreamPublisher::new(256));
        let port = Arc::new(
            RoutedAcpSessionPort::new(
                self.pty.clone(),
                headless,
                move |session| priority.is_bound(session) || priority.is_app_server_live(session),
            )
            .with_priority_port(codex_acp)
            .with_headed_terminal(HeadedAcpPolicy::ExistingNativePolicy, Some(updates))
            .with_headed_requests_slot(headed_requests)
            .with_internal_headed_dispatch(),
        );
        self.with_acp_session_port(port)
    }

    /// Returns the daemon-internal `AcpSessionPort` for PTY-bound sessions whose ACP adapter
    /// exposes admission-level settlement (`headed_acp`: Claude, agy, Hermes) AND for non-ACP
    /// PTY owners (so they are refused with `Unsupported` and zero raw PTY fallback).
    ///
    /// Structured JSON-RPC / HTTP plugin transports that already bypass raw PTY writes and whose
    /// external ACP lane settles only on full turn completion (`CodexAppServerTransport` and
    /// `OpenCodePluginBridge`) stay on their structured transports in Slice 1 so busy-session
    /// queuing and admission-level settlement remain intact.
    fn bound_acp_port(&self, recipient: &SessionId) -> Option<&Arc<dyn AcpSessionPort>> {
        let port = self.acp_sessions.as_ref()?;
        if self.codex.is_bound(recipient) || self.codex.is_app_server_live(recipient) {
            return None;
        }
        (self.pty.is_bound(recipient) && !self.pty.uses_native_plugin_bridge(recipient))
            .then_some(port)
    }

    async fn resolve_agent_id(&self, recipient: &SessionId) -> Option<AgentId> {
        let identity = self.identity.as_ref()?;
        identity
            .resolve("", &recipient.0)
            .await
            .ok()
            .and_then(|caller| caller.agent_id)
    }

    pub(crate) fn with_supervisor(mut self, supervisor: Arc<PtySupervisor>) -> Self {
        self.supervisor = Some(supervisor);
        self
    }

    pub(crate) fn codex_setup_hook_slot(
        &self,
    ) -> Arc<std::sync::OnceLock<Arc<dyn CodexSetupStateHook>>> {
        self.codex_setup_hook.clone()
    }

    pub(crate) fn sign_in_hook_slot(
        &self,
    ) -> Arc<std::sync::OnceLock<Arc<dyn TurnSignInHook>>> {
        self.sign_in_hook.clone()
    }

    fn turn_backend(&self, recipient: &SessionId) -> &dyn AgentTurnExecutionPort {
        if self.codex.is_bound(recipient) {
            &self.codex
        } else if self.pty.is_bound(recipient) {
            &self.pty
        } else {
            self.acp.as_ref()
        }
    }

    fn observation_backend(&self, recipient: &SessionId) -> &dyn AgentTurnExecutionPort {
        if self.codex.claims_turn_observation(recipient) {
            &self.codex
        } else {
            self.turn_backend(recipient)
        }
    }

    fn app_server(&self, recipient: &SessionId) -> Option<&CodexAppServerTransport> {
        let backend = &self.codex;
        (backend.is_bound(recipient) || backend.is_app_server_live(recipient)).then_some(backend)
    }

    fn all_transports(&self) -> [&dyn AgentTurnExecutionPort; 3] {
        [&self.codex, &self.pty, self.acp.as_ref()]
    }

    fn configuration_route_changed(&self, recipient: &SessionId, selected_headless: bool) -> bool {
        self.app_server(recipient).is_some() || (selected_headless && self.pty.is_bound(recipient))
    }

    fn codex_setup_screen_held(&self, recipient: &SessionId) -> bool {
        self.supervisor
            .as_ref()
            .is_some_and(|supervisor| supervisor.codex_setup_screen_held(recipient))
    }

    fn capture_structured_readiness(
        &self,
        recipient: &SessionId,
    ) -> Option<nexus_harness_codex::app_server::transport::CodexViewerReadiness> {
        self.app_server(recipient)?
            .capture_viewer_readiness(recipient)
            .ok()
    }
}

#[async_trait]
impl AgentTurnExecutionPort for RoutingTurnExec {
    /// Every transport holds input while the session has an open question or permission request
    /// (the hook-decision broker also carries headless ACP permission requests) or while a fresh
    /// headless ACP launch is handing over its initial prompt.
    fn bus_delivery_held(&self, recipient: &SessionId) -> bool {
        self.acp.bus_delivery_held(recipient)
            || self
                .supervisor
                .as_ref()
                .is_some_and(|supervisor| supervisor.bus_delivery_waiting_on_question(recipient))
    }

    async fn acp_state(&self, recipient: &SessionId) -> PortResult<serde_json::Value> {
        if let Some(backend) = self.app_server(recipient) {
            let mut state = if backend.is_bound(recipient) {
                backend.headed_model_state(recipient).await?
            } else {
                serde_json::json!({"nativeSessionId": null, "methods": [], "reason": "awaiting_native_thread"})
            };
            state["backend"] = "headed".into();
            state["revision"] = 0.into();
            state["initialize"] = serde_json::Value::Null;
            state["session"] = serde_json::Value::Null;
            return Ok(state);
        }
        let input = self.pty.capture_acp_input(recipient);
        let selected_headless = input.is_none();
        let result = if let Some(input) = input {
            input.acp_state().await
        } else {
            self.acp.acp_state(recipient).await
        };
        if self.configuration_route_changed(recipient, selected_headless) {
            return Err(ContractError {
                code: nexus_contracts::codes::INVALID_PARAMS,
                message: "ACP configuration route changed during read".into(),
            });
        }
        result
    }

    async fn acp_call(
        &self,
        recipient: &SessionId,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        if let Some(backend) = self.app_server(recipient) {
            if method == nexus_contracts::headed_models::QUEUE_MODEL_SWITCH
                && backend.is_bound(recipient)
            {
                return backend
                    .queue_model_switch(
                        recipient,
                        params,
                        super::services::acp_session::capture_configure_check()?,
                    )
                    .await
                    .map_err(Into::into);
            }
            if matches!(
                method,
                nexus_contracts::history_ops::SESSION_FORK
                    | nexus_contracts::history_ops::NEXUS_SESSION_FORK
            ) && backend.is_bound(recipient)
            {
                let last_turn_id = params
                    .get("lastTurnId")
                    .or_else(|| params.get("nativeTurnId"))
                    .and_then(serde_json::Value::as_str);
                let forked_thread_id = backend
                    .thread_fork(recipient, last_turn_id)
                    .await?;
                return Ok(serde_json::json!({
                    "sessionId": forked_thread_id,
                    "threadId": forked_thread_id,
                }));
            }
            return Err(ContractError {
                code: nexus_contracts::codes::METHOD_NOT_FOUND,
                message: "headed transport has no native ACP configuration API".into(),
            }
            .into());
        }
        let input = self.pty.capture_acp_input(recipient);
        let selected_headless = input.is_none();
        if selected_headless && method == nexus_contracts::headed_models::QUEUE_MODEL_SWITCH {
            return Err(ContractError {
                code: nexus_contracts::codes::METHOD_NOT_FOUND,
                message: "queued native switch requires a headed binding".into(),
            }
            .into());
        }
        // Selection/preflight and captured-owner checks precede dispatch, but cannot undo a native
        // mutation already accepted while the future was pending. Native implementations must
        // fence their own emission boundary; no whole-operation routing lock or replay is added.
        let result = if let Some(input) = input {
            input.acp_call(method, params).await
        } else {
            self.acp.acp_call(recipient, method, params).await
        };
        if self.configuration_route_changed(recipient, selected_headless) {
            return Err(configuration_outcome_unknown().into());
        }
        result
    }
    async fn inject_turn(&self, recipient: &SessionId, batch: &NexusBatch) -> PortResult<()> {
        if self.bus_delivery_held(recipient) {
            return Err(InjectError::Deferred {
                session: recipient.clone(),
                reason: "waiting on a question".into(),
                retry_after_ms: Some(0),
            }
            .into());
        }
        let codex_binding = self.capture_structured_readiness(recipient);
        if let Some(binding) = &codex_binding {
            if self.codex_setup_screen_held(recipient) {
                if let Some(hook) = self.codex_setup_hook.get() {
                    hook.on_operator_action(recipient, binding).await;
                }
                return Err(ContractError {
                    code: -32004,
                    message: nexus_pty::headed_operator_action_deferred_error(
                        nexus_pty::WAITING_FOR_SETUP,
                    ),
                });
            }
        }
        let (bus_cid, bus_individual) = Self::bus_batch_ids(batch, None);
        let bus_text = self.rendered_bus_batch_text(recipient, batch);
        self.register_bus_prompt_ref(recipient, &bus_cid, &bus_individual, &bus_text);
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            let text = render_identified_input_for(batch, &recipient.0);
            let trace_ids: Vec<String> = batch.message_ids.iter().map(|id| id.0.clone()).collect();
            crate::daemon::delivery_timeline::with_delivery_trace(
                recipient.0.clone(),
                trace_ids,
                acp_turn_dispatch::dispatch_prompt(
                    port.as_ref(),
                    recipient,
                    agent_id,
                    &text,
                    "bus",
                    None,
                ),
            )
            .await
            .map_err(acp_turn_dispatch::AcpDispatchError::into_contract_error)
        } else {
            self.turn_backend(recipient)
                .inject_turn(recipient, batch)
                .await
        };
        if let Err(err) = &result {
            if Self::contract_never_entered_harness(err) {
                self.forget_bus_prompt_ref(&recipient.0, &bus_cid);
            }
        }
        if let Some(binding) = &codex_binding {
            if binding.is_current() {
                if let Some(hook) = self.codex_setup_hook.get() {
                    match &result {
                        Ok(()) => hook.on_turn_accepted(recipient, binding).await,
                        Err(err) if err.message.contains("operator action required") => {
                            hook.on_operator_action(recipient, binding).await;
                        }
                        Err(_) => {}
                    }
                }
            }
        }
        result
    }

    async fn inject_turn_observed(
        &self,
        recipient: &SessionId,
        batch: &NexusBatch,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> InjectResult<()> {
        // A request may open while the dispatcher is persisting its pre-entry claim.
        if self.bus_delivery_held(recipient) {
            return Err(InjectError::Deferred {
                session: recipient.clone(),
                reason: "waiting on a question".into(),
                retry_after_ms: Some(0),
            });
        }
        let codex_binding = self.capture_structured_readiness(recipient);
        if let Some(binding) = &codex_binding {
            if self.codex_setup_screen_held(recipient) {
                if let Some(hook) = self.codex_setup_hook.get() {
                    hook.on_operator_action(recipient, binding).await;
                }
                return Err(InjectError::OperatorActionHold {
                    session: recipient.clone(),
                    reason: format!("operator action required: {}", nexus_pty::WAITING_FOR_SETUP),
                    retry_after_ms: Some(10_000),
                });
            }
        }
        let (bus_cid, bus_individual) = Self::bus_batch_ids(batch, Some(&accepted_event));
        let bus_text = self.rendered_bus_batch_text(recipient, batch);
        self.register_bus_prompt_ref(recipient, &bus_cid, &bus_individual, &bus_text);
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            let text = render_identified_input_for(batch, &recipient.0);
            let trace_ids: Vec<String> = batch.message_ids.iter().map(|id| id.0.clone()).collect();
            crate::daemon::delivery_timeline::with_delivery_trace(
                recipient.0.clone(),
                trace_ids,
                acp_turn_dispatch::inject_turn_observed(
                    port.as_ref(),
                    recipient,
                    agent_id,
                    &text,
                    events,
                    accepted_event,
                ),
            )
            .await
        } else {
            self.turn_backend(recipient)
                .inject_turn_observed(recipient, batch, events, accepted_event)
                .await
        };
        if let Err(err) = &result {
            if Self::inject_error_never_entered_harness(err) {
                self.forget_bus_prompt_ref(&recipient.0, &bus_cid);
            }
        }
        if let Some(binding) = &codex_binding {
            if binding.is_current() {
                if let Some(hook) = self.codex_setup_hook.get() {
                    match &result {
                        Ok(()) => hook.on_turn_accepted(recipient, binding).await,
                        Err(
                            InjectError::OperatorAction(_) | InjectError::OperatorActionHold { .. },
                        ) => {
                            hook.on_operator_action(recipient, binding).await;
                        }
                        Err(_) => {}
                    }
                }
            }
        }
        if let Some(hook) = self.sign_in_hook.get() {
            hook.on_turn_result(recipient, &result).await;
        }
        result
    }

    async fn prompt(&self, recipient: &SessionId, text: String) -> PortResult<()> {
        let codex_binding = self.capture_structured_readiness(recipient);
        if let Some(binding) = &codex_binding {
            if self.codex_setup_screen_held(recipient) {
                if let Some(hook) = self.codex_setup_hook.get() {
                    hook.on_operator_action(recipient, binding).await;
                }
                return Err(ContractError {
                    code: -32004,
                    message: nexus_pty::headed_operator_action_deferred_error(
                        nexus_pty::WAITING_FOR_SETUP,
                    ),
                });
            }
        }
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            acp_turn_dispatch::dispatch_prompt(
                port.as_ref(),
                recipient,
                agent_id,
                &text,
                "operator",
                None,
            )
            .await
            .map_err(acp_turn_dispatch::AcpDispatchError::into_contract_error)
        } else {
            self.turn_backend(recipient).prompt(recipient, text).await
        };
        if let Some(hook) = self.sign_in_hook.get() {
            hook.on_prompt_result(recipient, &result).await;
        }
        if let Some(binding) = &codex_binding {
            if binding.is_current() {
                if let Some(hook) = self.codex_setup_hook.get() {
                    match &result {
                        Ok(()) => hook.on_turn_accepted(recipient, binding).await,
                        Err(err) if err.message.contains("operator action required") => {
                            hook.on_operator_action(recipient, binding).await;
                        }
                        Err(_) => {}
                    }
                }
            }
        }
        result
    }

    async fn prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<()> {
        let codex_binding = self.capture_structured_readiness(recipient);
        if let Some(binding) = &codex_binding {
            if self.codex_setup_screen_held(recipient) {
                if let Some(hook) = self.codex_setup_hook.get() {
                    hook.on_operator_action(recipient, binding).await;
                }
                return Err(ContractError {
                    code: -32004,
                    message: nexus_pty::headed_operator_action_deferred_error(
                        nexus_pty::WAITING_FOR_SETUP,
                    ),
                });
            }
        }
        let bus_ids = Self::bus_event_ids(&accepted_event);
        if let Some((cid, individual)) = bus_ids.as_ref() {
            self.register_bus_prompt_ref(recipient, cid, individual, &text);
        }
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            acp_turn_dispatch::dispatch_prompt(
                port.as_ref(),
                recipient,
                agent_id,
                &text,
                "operator",
                Some((events, accepted_event)),
            )
            .await
            .map_err(acp_turn_dispatch::AcpDispatchError::into_contract_error)
        } else {
            self.turn_backend(recipient)
                .prompt_observed(recipient, text, events, accepted_event)
                .await
        };
        if let (Some((cid, _)), Err(err)) = (bus_ids.as_ref(), &result) {
            if Self::contract_never_entered_harness(err) {
                self.forget_bus_prompt_ref(&recipient.0, cid);
            }
        }
        if let Some(binding) = &codex_binding {
            if binding.is_current() {
                if let Some(hook) = self.codex_setup_hook.get() {
                    match &result {
                        Ok(()) => hook.on_turn_accepted(recipient, binding).await,
                        Err(err) if err.message.contains("operator action required") => {
                            hook.on_operator_action(recipient, binding).await;
                        }
                        Err(_) => {}
                    }
                }
            }
        }
        result
    }

    async fn queue_prompt_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::BusPromptAdmission> {
        let codex_binding = self.capture_structured_readiness(recipient);
        if let Some(binding) = &codex_binding {
            if self.codex_setup_screen_held(recipient) {
                if let Some(hook) = self.codex_setup_hook.get() {
                    hook.on_operator_action(recipient, binding).await;
                }
                return Err(ContractError {
                    code: -32004,
                    message: nexus_pty::headed_operator_action_deferred_error(
                        nexus_pty::WAITING_FOR_SETUP,
                    ),
                });
            }
        }
        let bus_ids = Self::bus_event_ids(&accepted_event);
        if let Some((cid, individual)) = bus_ids.as_ref() {
            self.register_bus_prompt_ref(recipient, cid, individual, &text);
        }
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            acp_turn_dispatch::queue_prompt_observed(
                port.as_ref(),
                recipient,
                agent_id,
                &text,
                events,
                accepted_event,
            )
            .await
        } else {
            self.turn_backend(recipient)
                .queue_prompt_observed(recipient, text, events, accepted_event)
                .await
        };
        if let (Some((cid, _)), Err(err)) = (bus_ids.as_ref(), &result) {
            if Self::contract_never_entered_harness(err) {
                self.forget_bus_prompt_ref(&recipient.0, cid);
            }
        }
        if let Some(binding) = &codex_binding {
            if binding.is_current() {
                if let Some(hook) = self.codex_setup_hook.get() {
                    match &result {
                        Ok(_) => hook.on_turn_accepted(recipient, binding).await,
                        Err(err) if err.message.contains("operator action required") => {
                            hook.on_operator_action(recipient, binding).await;
                        }
                        Err(_) => {}
                    }
                }
            }
        }
        result
    }

    async fn admit_operator_prompt(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<nexus_contracts::OperatorPromptAdmission> {
        let codex_binding = self.capture_structured_readiness(recipient);
        if let Some(binding) = &codex_binding {
            if self.codex_setup_screen_held(recipient) {
                if let Some(hook) = self.codex_setup_hook.get() {
                    hook.on_operator_action(recipient, binding).await;
                }
                return Err(ContractError {
                    code: -32004,
                    message: nexus_pty::headed_operator_action_deferred_error(
                        nexus_pty::WAITING_FOR_SETUP,
                    ),
                });
            }
        }
        let bus_ids = Self::bus_event_ids(&accepted_event);
        if let Some((cid, individual)) = bus_ids.as_ref() {
            self.register_bus_prompt_ref(recipient, cid, individual, &text);
        }
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            acp_turn_dispatch::admit_operator_prompt(
                port.as_ref(),
                recipient,
                agent_id,
                &text,
                events,
                accepted_event,
            )
            .await
        } else {
            self.turn_backend(recipient)
                .admit_operator_prompt(recipient, text, events, accepted_event)
                .await
        };
        if let (Some((cid, _)), Err(err)) = (bus_ids.as_ref(), &result) {
            if Self::contract_never_entered_harness(err) {
                self.forget_bus_prompt_ref(&recipient.0, cid);
            }
        }
        if let Some(binding) = &codex_binding {
            if binding.is_current() {
                if let Some(hook) = self.codex_setup_hook.get() {
                    match &result {
                        Ok(_) => hook.on_turn_accepted(recipient, binding).await,
                        Err(err) if err.message.contains("operator action required") => {
                            hook.on_operator_action(recipient, binding).await;
                        }
                        Err(_) => {}
                    }
                }
            }
        }
        result
    }

    async fn steer_observed(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
    ) -> PortResult<SteerResponse> {
        let bus_ids = Self::bus_event_ids(&accepted_event);
        if let Some((cid, individual)) = bus_ids.as_ref() {
            self.register_bus_prompt_ref(recipient, cid, individual, &text);
        }
        let result = if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            acp_turn_dispatch::steer_observed(
                port.as_ref(),
                recipient,
                agent_id,
                &text,
                events,
                accepted_event,
            )
            .await
        } else {
            self.turn_backend(recipient)
                .steer_observed(recipient, text, events, accepted_event)
                .await
        };
        if let (Some((cid, _)), Err(err)) = (bus_ids.as_ref(), &result) {
            if Self::contract_never_entered_harness(err) {
                self.forget_bus_prompt_ref(&recipient.0, cid);
            }
        }
        result
    }

    fn steer_capability(&self, recipient: &SessionId) -> SteerCapability {
        self.observation_backend(recipient).steer_capability(recipient)
    }

    fn busy_input_behavior(&self, recipient: &SessionId) -> nexus_contracts::BusyInputBehavior {
        self.turn_backend(recipient).busy_input_behavior(recipient)
    }

    fn accepts_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.turn_backend(recipient)
            .accepts_prompt_while_busy(recipient)
    }

    fn admits_operator_prompt_while_busy(&self, recipient: &SessionId) -> bool {
        self.turn_backend(recipient)
            .admits_operator_prompt_while_busy(recipient)
    }

    fn settles_bus_turn_at_receipt(&self, recipient: &SessionId) -> bool {
        self.turn_backend(recipient)
            .settles_bus_turn_at_receipt(recipient)
    }

    fn request_fast_turn_observation(&self, recipient: &SessionId) {
        self.observation_backend(recipient)
            .request_fast_turn_observation(recipient);
    }

    fn observe_turn(&self, recipient: &SessionId) -> nexus_contracts::TurnObservation {
        self.observation_backend(recipient).observe_turn(recipient)
    }

    fn is_idle_for_queue(&self, recipient: &SessionId) -> bool {
        self.observation_backend(recipient)
            .is_idle_for_queue(recipient)
    }

    fn observe_native_queue(
        &self,
        recipient: &SessionId,
    ) -> Option<nexus_contracts::NativeQueueState> {
        self.observation_backend(recipient)
            .observe_native_queue(recipient)
    }

    async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
        if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            match acp_turn_dispatch::stop_active_turn(
                port.as_ref(),
                recipient,
                agent_id,
                nexus_contracts::ports::StopMode::InterruptOnly,
            )
            .await
            {
                Ok(()) => return Ok(()),
                Err(
                    acp_turn_dispatch::AcpDispatchError::Unsupported
                    | acp_turn_dispatch::AcpDispatchError::Port(
                        nexus_contracts::AcpPortError::Unsupported
                        | nexus_contracts::AcpPortError::UnsupportedMethod,
                    ),
                ) => {}
                Err(err) => return Err(err.into_contract_error()),
            }
        }
        self.observation_backend(recipient)
            .interrupt_active_turn(recipient)
            .await
    }

    async fn compact(&self, recipient: &SessionId) -> PortResult<()> {
        self.compact_with_instructions(recipient, None).await
    }

    async fn compact_with_instructions(
        &self,
        recipient: &SessionId,
        instructions: Option<&str>,
    ) -> PortResult<()> {
        if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            match acp_turn_dispatch::compact(port.as_ref(), recipient, agent_id, instructions).await
            {
                Ok(_) => return Ok(()),
                Err(
                    acp_turn_dispatch::AcpDispatchError::Unsupported
                    | acp_turn_dispatch::AcpDispatchError::Port(
                        nexus_contracts::AcpPortError::Unsupported
                        | nexus_contracts::AcpPortError::UnsupportedMethod,
                    ),
                ) => {}
                Err(err) => return Err(err.into_contract_error()),
            }
        }
        self.turn_backend(recipient)
            .compact_with_instructions(recipient, instructions)
            .await
    }

    async fn stop_active_turn(
        &self,
        recipient: &SessionId,
        mode: nexus_contracts::ports::StopMode,
    ) -> PortResult<()> {
        if let Some(port) = self.bound_acp_port(recipient) {
            let agent_id = self.resolve_agent_id(recipient).await;
            match acp_turn_dispatch::stop_active_turn(port.as_ref(), recipient, agent_id, mode)
                .await
            {
                Ok(()) => return Ok(()),
                Err(
                    acp_turn_dispatch::AcpDispatchError::Unsupported
                    | acp_turn_dispatch::AcpDispatchError::Port(
                        nexus_contracts::AcpPortError::Unsupported
                        | nexus_contracts::AcpPortError::UnsupportedMethod,
                    ),
                ) => {}
                Err(err) => return Err(err.into_contract_error()),
            }
        }
        self.turn_backend(recipient)
            .stop_active_turn(recipient, mode)
            .await
    }

    async fn send_queued_now(&self, recipient: &SessionId) -> PortResult<bool> {
        self.turn_backend(recipient)
            .send_queued_now(recipient)
            .await
    }

    fn is_harness_alive(&self, recipient: &SessionId) -> Option<bool> {
        // Prefer the owner of the agent process when multiple transports are bound:
        //
        // 1. codex: checked first so a session with a codex app-server binding is not
        //    accidentally resolved through the PTY path (a session can be bound in both
        //    during the startup window; codex must win). A live app-server process alone is not
        //    agent liveness; the Codex turn client must be bound to the actual session.
        //
        // 2. pty: CRITICAL — PtyTransport::is_harness_alive returns Some(false) for an
        //    UNBOUND session (no binding → no harness → not alive). Without the is_bound
        //    guard here, every headless (never-pty-bound) session would wrongly read as
        //    dead — re-creating the zombie bug fixed for tmux.
        //
        // 3. acp: fallthrough for fully headless sessions.
        if let Some(alive) = self.codex.is_harness_alive(recipient) {
            // A confirmed child exit takes precedence over a still-open viewer.
            Some(alive)
        } else if self.codex.is_app_server_live(recipient) {
            // Pre-thread window: a FRESH headed codex has no Codex
            // thread until its first turn, so the turn client is not yet bound — but the
            // daemon-owned app-server is running. That is a live harness. Without this arm
            // the probe fell through to ACP (which does not know the session → Some(false))
            // and the heartbeat keeper killed every idle headed codex at its first tick.
            // "App-server alone is not agent liveness" still holds for TURN DISPATCH — the
            // is_bound arm above stays the only turn route.
            Some(true)
        } else if self.pty.is_bound(recipient) {
            self.pty.is_harness_alive(recipient)
        } else {
            self.acp.is_harness_alive(recipient)
        }
    }

    fn check_harness_input_health(&self, recipient: &SessionId) -> Option<InputHealth> {
        if let Some(backend) = self.app_server(recipient) {
            Some(if backend.is_harness_alive(recipient).unwrap_or(true) {
                InputHealth::Healthy
            } else {
                InputHealth::Dead
            })
        } else if self.pty.is_bound(recipient) {
            self.pty.check_harness_input_health(recipient)
        } else {
            self.acp.check_harness_input_health(recipient)
        }
    }

    fn check_prompt_readiness(&self, recipient: &SessionId) -> nexus_contracts::PromptReadiness {
        if let Some(backend) = self.app_server(recipient) {
            backend.check_prompt_readiness(recipient)
        } else if self.pty.is_bound(recipient) {
            self.pty.check_prompt_readiness(recipient)
        } else {
            self.acp.check_prompt_readiness(recipient)
        }
    }

    fn active_turn_sessions(&self) -> Vec<SessionId> {
        let mut sessions = Vec::new();
        for transport in self.all_transports() {
            sessions.extend(transport.active_turn_sessions());
        }
        sessions.sort_by(|left, right| left.0.cmp(&right.0));
        sessions.dedup();
        sessions
    }

    fn shutdown_drain_turn_sessions(&self) -> Vec<SessionId> {
        let mut sessions = Vec::new();
        for transport in self.all_transports() {
            sessions.extend(transport.shutdown_drain_turn_sessions());
        }
        sessions.sort_by(|left, right| left.0.cmp(&right.0));
        sessions.dedup();
        sessions
    }

    async fn wait_for_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        self.turn_backend(recipient)
            .wait_for_turn_completion(recipient)
            .await
    }

    async fn wait_for_shutdown_turn_completion(&self, recipient: &SessionId) -> PortResult<()> {
        self.turn_backend(recipient)
            .wait_for_shutdown_turn_completion(recipient)
            .await
    }

    async fn submit_prompt_for_acceptance(
        &self,
        recipient: &SessionId,
        text: String,
        events: Arc<dyn EventSink>,
        accepted_event: WsEvent,
        fence: Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        self.turn_backend(recipient)
            .submit_prompt_for_acceptance(recipient, text, events, accepted_event, fence)
            .await
    }

    async fn flush_pending_projections(&self, timeout: std::time::Duration) {
        self.acp.flush_pending_projections(timeout).await
    }

    /// Not routed via this type — app.rs dispatches launch directly to the PTY supervisor or the
    /// ACP agent based on the harness kind in the spawn request.
    async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
        Err(ContractError {
            code: -32601,
            message: "routed at app.rs level, not via RoutingTurnExec".into(),
        })
    }

    /// Not routed via this type — app.rs dispatches remove directly to the correct path.
    async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
        Err(ContractError {
            code: -32601,
            message: "routed at app.rs level, not via RoutingTurnExec".into(),
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use nexus_contracts::batch::{BatchCounts, NexusBatch};
    use nexus_contracts::ids::SessionId;
    use nexus_pty::PtySession;
    use portable_pty::{CommandBuilder, PtySize};
    use std::sync::{Arc, Mutex};

    mod test_support {
        use std::path::PathBuf;
        use std::sync::{Arc, Mutex};

        use futures::{SinkExt, StreamExt};
        use tokio::net::UnixListener;
        use tokio_tungstenite::accept_async_with_config;
        use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
        use tokio_tungstenite::tungstenite::Message;

        type RecordedCalls = Arc<Mutex<Vec<serde_json::Value>>>;

        fn sock_path(prefix: &str, tag: &str) -> PathBuf {
            std::env::temp_dir().join(format!(
                "nexus-{}-test-{}-{}.sock",
                prefix,
                std::process::id(),
                tag
            ))
        }

        pub(crate) async fn spawn_fake_server(prefix: &str, tag: &str) -> (PathBuf, RecordedCalls) {
            let path = sock_path(prefix, tag);
            let _ = std::fs::remove_file(&path);
            let calls: RecordedCalls = Arc::new(Mutex::new(Vec::new()));
            let calls_clone = calls.clone();
            let listener = UnixListener::bind(&path).expect("bind fake server socket");
            tokio::spawn(async move {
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

        async fn handle_connection(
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

    // ---------------------------------------------------------------------------
    // Fake ACP implementation that records calls
    // ---------------------------------------------------------------------------

    #[derive(Clone, Default)]
    struct FakeAcp {
        inner: Arc<Mutex<FakeAcpState>>,
    }

    #[derive(Default)]
    struct FakeAcpState {
        inject_sessions: Vec<SessionId>,
        prompt_sessions: Vec<SessionId>,
        interrupt_sessions: Vec<SessionId>,
        idle_sessions: Vec<SessionId>,
        liveness: Option<bool>,
        fail_next_inject: std::collections::VecDeque<InjectError>,
    }

    impl FakeAcp {
        fn with_liveness(alive: Option<bool>) -> Self {
            let fake = FakeAcp::default();
            fake.inner.lock().unwrap().liveness = alive;
            fake
        }
        fn fail_next_inject(&self, err: InjectError) {
            self.inner.lock().unwrap().fail_next_inject.push_back(err);
        }
        fn mark_idle(&self, sid: SessionId) {
            self.inner.lock().unwrap().idle_sessions.push(sid);
        }
        fn inject_sessions(&self) -> Vec<SessionId> {
            self.inner.lock().unwrap().inject_sessions.clone()
        }
        fn prompt_sessions(&self) -> Vec<SessionId> {
            self.inner.lock().unwrap().prompt_sessions.clone()
        }
        fn interrupt_sessions(&self) -> Vec<SessionId> {
            self.inner.lock().unwrap().interrupt_sessions.clone()
        }
    }

    #[async_trait]
    impl AgentTurnExecutionPort for FakeAcp {
        async fn inject_turn(&self, recipient: &SessionId, _batch: &NexusBatch) -> PortResult<()> {
            self.inner
                .lock()
                .unwrap()
                .inject_sessions
                .push(recipient.clone());
            Ok(())
        }

        async fn inject_turn_observed(
            &self,
            recipient: &SessionId,
            _batch: &NexusBatch,
            _events: Arc<dyn EventSink>,
            _accepted_event: WsEvent,
        ) -> InjectResult<()> {
            let mut state = self.inner.lock().unwrap();
            if let Some(err) = state.fail_next_inject.pop_front() {
                return Err(err);
            }
            state.inject_sessions.push(recipient.clone());
            Ok(())
        }

        fn is_idle_for_queue(&self, recipient: &SessionId) -> bool {
            self.inner.lock().unwrap().idle_sessions.contains(recipient)
        }
        async fn launch(&self, _req: SpawnRequest) -> PortResult<SpawnResponse> {
            unimplemented!("not called in routing tests")
        }
        async fn remove(&self, _req: RemoveRequest) -> PortResult<RemoveResponse> {
            unimplemented!("not called in routing tests")
        }
        async fn prompt(&self, recipient: &SessionId, _text: String) -> PortResult<()> {
            self.inner
                .lock()
                .unwrap()
                .prompt_sessions
                .push(recipient.clone());
            Ok(())
        }
        fn steer_capability(&self, _recipient: &SessionId) -> SteerCapability {
            SteerCapability::InterruptAndSend
        }
        async fn interrupt_active_turn(&self, recipient: &SessionId) -> PortResult<()> {
            self.inner
                .lock()
                .unwrap()
                .interrupt_sessions
                .push(recipient.clone());
            Ok(())
        }
        fn is_harness_alive(&self, _recipient: &SessionId) -> Option<bool> {
            self.inner.lock().unwrap().liveness
        }
    }

    // ---------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------

    fn empty_batch() -> NexusBatch {
        NexusBatch {
            counts: BatchCounts {
                dms: 0,
                thread: 0,
                total: 0,
            },
            dms: vec![],
            threads: vec![],
            dm_message_ids: vec![],
            thread_message_ids: vec![],
            message_ids: vec![],
        }
    }

    fn bind_cat_session(
        transport: &PtyTransport,
        session: &SessionId,
    ) -> tokio::sync::broadcast::Receiver<Vec<u8>> {
        let pty = Arc::new(
            PtySession::spawn(
                CommandBuilder::new("cat"),
                PtySize {
                    rows: 24,
                    cols: 80,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            )
            .unwrap(),
        );
        let rx = pty.subscribe();
        transport.bind(session.clone(), pty as Arc<dyn nexus_pty::HarnessInput>);
        rx
    }

    #[derive(Default)]
    struct RecordingEvents(Mutex<Vec<WsEvent>>);

    #[async_trait]
    impl EventSink for RecordingEvents {
        async fn emit(&self, event: WsEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    // ---------------------------------------------------------------------------
    // Tests
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn inject_turn_routes_to_pty_when_bound_to_acp_when_not() {
        let transport = PtyTransport::default();
        let session_a = SessionId("s_pty".into());
        let session_b = SessionId("s_acp".into());

        let mut rx_a = bind_cat_session(&transport, &session_a);

        let fake_acp = FakeAcp::with_liveness(Some(true));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            transport,
            Arc::new(fake_acp.clone()),
        );

        let batch = empty_batch();

        // A → should reach the PTY (cat echoes the rendered batch)
        router.inject_turn(&session_a, &batch).await.unwrap();
        let saw_envelope = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let mut buf = Vec::new();
            while let Ok(c) = rx_a.recv().await {
                buf.extend_from_slice(&c);
                if String::from_utf8_lossy(&buf).contains("nexus-batch") {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false);
        assert!(
            saw_envelope,
            "inject_turn(A) must deliver the <nexus-batch> envelope to the PTY"
        );

        // A must NOT reach the fake ACP
        assert!(
            fake_acp.inject_sessions().is_empty(),
            "inject_turn(A) must NOT reach the fake ACP; got: {:?}",
            fake_acp.inject_sessions()
        );

        // B → should reach the fake ACP
        router.inject_turn(&session_b, &batch).await.unwrap();
        assert_eq!(
            fake_acp.inject_sessions(),
            vec![session_b.clone()],
            "inject_turn(B) must reach the fake ACP"
        );
    }

    #[tokio::test]
    async fn prompt_routes_to_pty_when_bound_to_acp_when_not() {
        let transport = PtyTransport::default();
        let session_a = SessionId("s_pty".into());
        let session_b = SessionId("s_acp".into());

        let mut rx_a = bind_cat_session(&transport, &session_a);

        let fake_acp = FakeAcp::with_liveness(Some(true));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            transport,
            Arc::new(fake_acp.clone()),
        );

        // A → PTY (cat echoes the raw text back)
        router
            .prompt(&session_a, "HELLO-PTY-9001".to_string())
            .await
            .unwrap();
        let saw_text = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let mut buf = Vec::new();
            while let Ok(c) = rx_a.recv().await {
                buf.extend_from_slice(&c);
                if String::from_utf8_lossy(&buf).contains("HELLO-PTY-9001") {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false);
        assert!(saw_text, "prompt(A) must deliver raw text to the PTY");

        // A must NOT reach the fake ACP
        assert!(
            fake_acp.prompt_sessions().is_empty(),
            "prompt(A) must NOT reach the fake ACP"
        );

        // B → fake ACP
        router
            .prompt(&session_b, "hello-acp".to_string())
            .await
            .unwrap();
        assert_eq!(
            fake_acp.prompt_sessions(),
            vec![session_b.clone()],
            "prompt(B) must reach the fake ACP"
        );
    }

    #[tokio::test]
    async fn unbound_non_native_session_redirects_with_atomic_interrupt_and_send() {
        let session = SessionId("s_acp_redirect".into());
        let fake_acp = FakeAcp::with_liveness(Some(true));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            PtyTransport::default(),
            Arc::new(fake_acp.clone()),
        );
        let events = Arc::new(RecordingEvents::default());
        let observation = router.observe_turn(&session);
        assert_eq!(observation.state, nexus_contracts::TurnState::Unknown);
        assert_eq!(observation.stamp, None);
        assert_eq!(
            observation.steer_capability,
            router.steer_capability(&session)
        );
        let response = router
            .steer_observed(
                &session,
                "redirect next".into(),
                events.clone(),
                WsEvent::AgentUpdate {
                    session_id: session.clone(),
                    kind: nexus_contracts::AgentUpdateKind::UserInput,
                    data: serde_json::json!({"text": "redirect next"}),
                },
            )
            .await
            .unwrap();

        assert_eq!(
            router.steer_capability(&session),
            SteerCapability::InterruptAndSend
        );
        assert_eq!(
            response.delivery,
            nexus_contracts::SteerDelivery::InterruptedAndStarted
        );
        assert_eq!(fake_acp.interrupt_sessions(), vec![session.clone()]);
        assert_eq!(fake_acp.prompt_sessions(), vec![session]);
        assert_eq!(events.0.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn explicit_interrupt_routes_to_native_transport_or_fallback_without_cross_delivery() {
        use nexus_harness_codex::app_server::CodexAppServerClient;

        let (sock, calls) =
            test_support::spawn_fake_server("interrupt", "native-and-fallback").await;
        let native_transport = CodexAppServerTransport::new();
        let native = SessionId("s_native_interrupt".into());
        let client = Arc::new(
            CodexAppServerClient::connect(&sock, "nexus-interrupt")
                .await
                .expect("client connect"),
        );
        native_transport.bind(native.clone(), client, "thread-native".into());
        native_transport
            .turn_tracker()
            .observe_active_turn("thread-native", "turn-native");

        let non_native = SessionId("s_fallback_interrupt".into());
        let fallback = FakeAcp::with_liveness(Some(true));
        let router = RoutingTurnExec::new(
            native_transport,
            PtyTransport::default(),
            Arc::new(fallback.clone()),
        );

        router.interrupt_active_turn(&native).await.unwrap();
        router.interrupt_active_turn(&non_native).await.unwrap();

        let recorded = calls.lock().unwrap();
        assert!(recorded.iter().any(|call| {
            call.get("method").and_then(|value| value.as_str()) == Some("turn/interrupt")
                && call.get("params")
                    == Some(&serde_json::json!({
                        "threadId": "thread-native",
                        "turnId": "turn-native"
                    }))
        }));
        drop(recorded);
        assert_eq!(fallback.interrupt_sessions(), vec![non_native]);
    }

    #[tokio::test]
    async fn is_harness_alive_routes_correctly_and_does_not_collapse_unbound_to_some_false() {
        let transport = PtyTransport::default();
        let session_a = SessionId("s_pty".into());
        let session_b = SessionId("s_acp_headless".into());

        // Bind session A to a live `cat` PTY — PtyTransport::is_harness_alive → Some(true)
        let _rx = bind_cat_session(&transport, &session_a);

        // The fake ACP reports Some(true) for any session it owns (B)
        let fake_acp = FakeAcp::with_liveness(Some(true));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            transport,
            Arc::new(fake_acp),
        );

        // A — PTY path: the cat process is alive → Some(true)
        assert_eq!(
            router.is_harness_alive(&session_a),
            Some(true),
            "is_harness_alive(A) must return Some(true) from the PTY path"
        );

        // B — ACP path: must NOT collapse to Some(false) (the zombie-bug guard).
        // If we wrongly called pty.is_harness_alive(B), we'd get Some(false) because B has no
        // PTY binding. The correct answer is the fake ACP's Some(true).
        assert_eq!(
            router.is_harness_alive(&session_b),
            Some(true),
            "is_harness_alive(B) must return Some(true) from the ACP path, NOT Some(false)"
        );
    }

    #[tokio::test]
    async fn codex_prethread_turn_observation_and_stop_do_not_fall_through() {
        let codex = CodexAppServerTransport::new();
        let session = SessionId("s_codex_prethread".into());
        let unrelated = SessionId("s_headless_only".into());
        codex.mark_live(session.clone());
        let fake_acp = FakeAcp::default();
        let router = RoutingTurnExec::new(codex.clone(), PtyTransport::default(), Arc::new(fake_acp.clone()));

        let observation = router.observe_turn(&session);
        assert_eq!(observation.state, nexus_contracts::TurnState::Unavailable);
        assert!(observation.stamp.is_none());
        assert_eq!(router.steer_capability(&session), SteerCapability::None);
        assert!(router.interrupt_active_turn(&session).await.is_err());
        assert!(fake_acp.interrupt_sessions().is_empty());

        // Unknown on an unrelated or de-registered route keeps legacy behavior.
        assert_eq!(router.observe_turn(&unrelated), fake_acp.observe_turn(&unrelated));
        codex.unmark_live(&session);
        assert_eq!(router.observe_turn(&session), fake_acp.observe_turn(&session));
        router.interrupt_active_turn(&session).await.unwrap();
        assert_eq!(fake_acp.interrupt_sessions(), vec![session]);
    }

    #[tokio::test]
    async fn codex_app_server_only_does_not_mask_dead_agent_session() {
        let codex = CodexAppServerTransport::new();
        let session = SessionId("s_codex_appserver_only".into());
        codex.mark_live(session.clone());

        let router = RoutingTurnExec::new(
            codex,
            PtyTransport::default(),
            Arc::new(FakeAcp::with_liveness(Some(false))),
        );

        assert_eq!(
            router.is_harness_alive(&session),
            Some(false),
            "app-server keepalive must not mask a dead/unbound Codex agent session"
        );
    }

    #[tokio::test]
    async fn launch_and_remove_return_minus_32601() {
        let transport = PtyTransport::default();
        let fake_acp = FakeAcp::default();
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            transport,
            Arc::new(fake_acp),
        );

        let launch_err = router
            .launch(SpawnRequest {
                kind: nexus_contracts::HarnessId::new("claude").unwrap(),
                name: None,
                identity_policy: None,
                cwd: None,
                project: None,
                role: None,
                initial_prompt: None,
                resume: None,
                harness_args: Vec::new(),
                headless: false,
                backend: None,
                auto_reply: None,
                launch_config: None,
                model: None,
                effort: None,
                return_when_starting: false,
            })
            .await
            .unwrap_err();
        assert_eq!(
            launch_err.code, -32601,
            "launch must return -32601; got: {}",
            launch_err.code
        );
        assert!(
            launch_err.message.contains("app.rs"),
            "launch error must mention app.rs; got: {}",
            launch_err.message
        );

        let remove_err = router
            .remove(RemoveRequest {
                agent_id: None,
                name: "any".into(),
                kill: false,
            })
            .await
            .unwrap_err();
        assert_eq!(
            remove_err.code, -32601,
            "remove must return -32601; got: {}",
            remove_err.code
        );
        assert!(
            remove_err.message.contains("app.rs"),
            "remove error must mention app.rs; got: {}",
            remove_err.message
        );
    }

    // -------------------------------------------------------------------------
    // Routing priority: codex-first
    // -------------------------------------------------------------------------

    /// Prove that a session bound in BOTH codex and PTY transports routes inject to codex, not PTY.
    /// Also prove that an unbound session falls through to ACP.
    /// Also documents is_harness_alive priority: codex-bound session returns Some(true) via codex path.
    #[tokio::test]
    async fn routing_is_codex_first_before_pty_before_acp() {
        use nexus_harness_codex::app_server::CodexAppServerClient;

        let (sock, calls) = test_support::spawn_fake_server("routing", "routing-priority").await;

        let codex_transport = CodexAppServerTransport::new();
        let pty_transport = PtyTransport::default();

        // Bind session A to BOTH codex and PTY transports.
        let session_a = SessionId("s_codex_and_pty".into());
        let client = Arc::new(
            CodexAppServerClient::connect(&sock, "nexus-inject")
                .await
                .expect("client connect"),
        );
        codex_transport.bind(session_a.clone(), client, "thread-a".to_string());
        // Also bind to PTY — codex must win.
        let _rx_a = bind_cat_session(&pty_transport, &session_a);

        // Session B: unbound in both codex and PTY — should fall to ACP.
        let session_b = SessionId("s_acp_only".into());

        let fake_acp = FakeAcp::default();
        let router =
            RoutingTurnExec::new(codex_transport, pty_transport, Arc::new(fake_acp.clone()));

        let native_observation = router.observe_turn(&session_a);
        assert!(native_observation.stamp.is_some());
        assert_eq!(
            native_observation.steer_capability,
            SteerCapability::NativeSteer
        );
        assert_eq!(
            router.observe_turn(&session_b),
            fake_acp.observe_turn(&session_b)
        );

        // A: bound in codex → inject goes to codex transport (fake server records it).
        router
            .inject_turn(&session_a, &empty_batch())
            .await
            .unwrap();
        {
            let recorded = calls.lock().unwrap();
            let codex_got_it = recorded
                .iter()
                .any(|v| v.get("method").and_then(|m| m.as_str()) == Some("turn/start"));
            assert!(
                codex_got_it,
                "inject_turn(A) must route to codex (turn/start), not PTY"
            );
        }
        // ACP must NOT have received session A.
        assert!(
            fake_acp.inject_sessions().is_empty(),
            "inject_turn(A) must NOT reach ACP; got: {:?}",
            fake_acp.inject_sessions()
        );

        // B: not bound anywhere → falls to ACP.
        router
            .inject_turn(&session_b, &empty_batch())
            .await
            .unwrap();
        assert_eq!(
            fake_acp.inject_sessions(),
            vec![session_b.clone()],
            "inject_turn(B) must fall through to ACP"
        );

        // is_harness_alive priority: session_a is bound in both codex and PTY;
        // codex is checked first, so the answer comes from the codex transport → Some(true).
        assert_eq!(
            router.is_harness_alive(&session_a),
            Some(true),
            "is_harness_alive(A) must return Some(true) via the codex path (not PTY)"
        );
    }

    #[test]
    fn is_idle_for_queue_delegates_to_acp_backend() {
        let idle_sid = SessionId("s_agy_idle".into());
        let busy_sid = SessionId("s_agy_busy".into());
        let fake_acp = FakeAcp::default();
        fake_acp.mark_idle(idle_sid.clone());
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            PtyTransport::default(),
            Arc::new(fake_acp),
        );
        assert!(
            router.is_idle_for_queue(&idle_sid),
            "RoutingTurnExec must delegate is_idle_for_queue to ACP backend"
        );
        assert!(
            !router.is_idle_for_queue(&busy_sid),
            "non-idle ACP session must remain false"
        );
    }

    #[tokio::test]
    async fn codex_pid_only_prompt_readiness_is_unknown_and_bound_channel_is_ready() {
        use nexus_contracts::PromptReadiness;
        use nexus_harness_codex::app_server::CodexAppServerClient;

        let codex = CodexAppServerTransport::new();
        let sid_pid_only = SessionId("s_codex_pid_only_readiness".into());
        let sid_bound = SessionId("s_codex_bound_readiness".into());

        // PID-only (live app-server process, no bound channel): must be Unknown, NEVER Ready.
        codex.mark_live_with_pid(sid_pid_only.clone(), std::process::id());

        let (sock, _calls) = test_support::spawn_fake_server("readiness", "codex-bound").await;
        let client = Arc::new(
            CodexAppServerClient::connect(&sock, "nexus-readiness")
                .await
                .expect("client connect"),
        );
        codex.bind(sid_bound.clone(), client, "thread-readiness".into());

        let router = RoutingTurnExec::new(
            codex.clone(),
            PtyTransport::default(),
            Arc::new(FakeAcp::with_liveness(Some(true))),
        );

        assert_eq!(
            router.check_prompt_readiness(&sid_pid_only),
            PromptReadiness::Unknown("app_server_pid_only_unbound".into()),
            "PID-only Codex runtime without a bound channel must report Unknown, not Ready"
        );
        assert_eq!(
            router.check_prompt_readiness(&sid_bound),
            PromptReadiness::Ready,
            "bound Codex runtime with open JSON-RPC channel must report Ready"
        );

        // Unbinding the channel while the PID stays live drops readiness back to Unknown.
        codex.mark_live_with_pid(sid_bound.clone(), std::process::id());
        codex.unbind(&sid_bound);
        assert_eq!(
            router.check_prompt_readiness(&sid_bound),
            PromptReadiness::Unknown("app_server_pid_only_unbound".into()),
            "unbound Codex session with only a live PID must not remain Ready"
        );
        codex.unmark_live(&sid_bound);
        assert_eq!(
            codex.check_prompt_readiness(&sid_bound),
            PromptReadiness::NotReady("app_server_not_bound".into())
        );
    }

    #[tokio::test]
    async fn real_acp_agent_prompt_readiness_routes_ready_through_routing_turn_exec() {
        use nexus_agent::{Adapter, AdapterRegistry, Agent, MockAdapter};
        use nexus_contracts::{HarnessId, PromptReadiness};
        use nexus_store::Store;

        // An un-instrumented AgentTurnExecutionPort default maps Healthy -> Unknown.
        let fallback_router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            PtyTransport::default(),
            Arc::new(FakeAcp::with_liveness(Some(true))),
        );
        assert_eq!(
            fallback_router.check_prompt_readiness(&SessionId("s_uninstrumented".into())),
            PromptReadiness::Unknown("no_positive_prompt_evidence".into())
        );

        // Real nexus_agent::Agent wired as RoutingTurnExec's ACP port reports positive Ready
        // once a live session is opened, and NotReady before registration or after detach.
        let store = Arc::new(Store::open(":memory:").await.unwrap());
        store.migrate().await.unwrap();
        let events: Arc<dyn EventSink> = Arc::new(RecordingEvents::default());
        let identity: Arc<dyn nexus_contracts::IdentityPort> = Arc::new(
            nexus_identity::Identity::new(
                store.clone(),
                events.clone(),
                &nexus_common::Config::default(),
            ),
        );
        let mut registry = AdapterRegistry::new();
        registry.register(
            &HarnessId::new("claude").unwrap(),
            Arc::new(|_| Arc::new(MockAdapter::new()) as Arc<dyn Adapter>),
        );
        let agent = Arc::new(Agent::new(registry, identity, events));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            PtyTransport::default(),
            agent.clone(),
        );

        let sid = SessionId("s_real_acp_ready".into());
        assert_eq!(
            router.check_prompt_readiness(&sid),
            PromptReadiness::NotReady("acp_session_not_registered".into())
        );

        agent
            .open_session_for(
                sid.clone(),
                "acp-ready-agent",
                "default",
                HarnessId::new("claude").unwrap(),
                Some("/tmp".into()),
                Vec::new(),
                None,
            )
            .await
            .expect("open live ACP session");

        assert_eq!(
            router.check_prompt_readiness(&sid),
            PromptReadiness::Ready,
            "healthy live headless ACP session must report Ready through RoutingTurnExec"
        );

        assert!(agent.detach_session(&sid, false).await);
        assert_eq!(
            router.check_prompt_readiness(&sid),
            PromptReadiness::NotReady("acp_session_not_registered".into())
        );
    }

    #[tokio::test]
    async fn bus_dispatch_registers_prompt_refs_for_single_multi_and_queued_turns() {
        use nexus_contracts::batch::BatchMessage;
        use nexus_contracts::{AgentUpdateKind, Kind, MessageId, Scope};
        use nexus_harness_core::wire::prompt_text_sha256;

        struct NoopSink;
        #[async_trait]
        impl EventSink for NoopSink {
            async fn emit(&self, _event: WsEvent) {}
        }

        let tracker = Arc::new(DeliveryConfirmationTracker::new());
        let fake_acp = FakeAcp::with_liveness(Some(true));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            PtyTransport::default(),
            Arc::new(fake_acp),
        )
        .with_delivery_confirmation(tracker.clone());

        let sid = SessionId("s_bus_refs_acp".into());
        let single_batch = NexusBatch {
            counts: BatchCounts {
                dms: 1,
                thread: 0,
                total: 1,
            },
            dms: vec![BatchMessage {
                id: MessageId("m_single_dm".into()),
                from: "operator".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: "Reply with exact text: SINGLE_OK".into(),
                truncated: false,
                auto_reply: false,
                relay: None,
                via: None,
                node: None,
            }],
            threads: vec![],
            dm_message_ids: vec![MessageId("m_single_dm".into())],
            thread_message_ids: vec![],
            message_ids: vec![MessageId("m_single_dm".into())],
        };
        let single_accepted = WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "text": "Reply with exact text: SINGLE_OK",
                "source": "bus",
                "clientMessageId": "bus:m_single_dm",
            }),
        };
        router
            .inject_turn_observed(&sid, &single_batch, Arc::new(NoopSink), single_accepted)
            .await
            .expect("single bus inject");

        let refs = tracker.recent_prompt_refs(&sid.0);
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].client_message_id, "bus:m_single_dm");
        assert_eq!(
            refs[0].text_sha256,
            prompt_text_sha256("Reply with exact text: SINGLE_OK")
        );

        let multi_batch = NexusBatch {
            counts: BatchCounts {
                dms: 2,
                thread: 0,
                total: 2,
            },
            dms: vec![
                BatchMessage {
                    id: MessageId("m_multi_a".into()),
                    from: "peer".into(),
                    kind: Kind::Agent,
                    scope: Scope::Dm,
                    thread: None,
                    topic: None,
                    body: "First message".into(),
                    truncated: false,
                    auto_reply: false,
                    relay: None,
                    via: None,
                    node: None,
                },
                BatchMessage {
                    id: MessageId("m_multi_b".into()),
                    from: "peer".into(),
                    kind: Kind::Agent,
                    scope: Scope::Dm,
                    thread: None,
                    topic: None,
                    body: "Second message".into(),
                    truncated: false,
                    auto_reply: false,
                    relay: None,
                    via: None,
                    node: None,
                },
            ],
            threads: vec![],
            dm_message_ids: vec![
                MessageId("m_multi_a".into()),
                MessageId("m_multi_b".into()),
            ],
            thread_message_ids: vec![],
            message_ids: vec![
                MessageId("m_multi_a".into()),
                MessageId("m_multi_b".into()),
            ],
        };
        let multi_rendered = render_injected_turn_for(&multi_batch, &sid.0);
        let multi_accepted = WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "text": multi_rendered,
                "source": "bus",
                "clientMessageId": "bus:m_multi_a,m_multi_b",
            }),
        };
        router
            .inject_turn_observed(&sid, &multi_batch, Arc::new(NoopSink), multi_accepted)
            .await
            .expect("multi bus inject");

        let queued_text = render_identified_input_for(&multi_batch, &sid.0);
        let queued_accepted = WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "text": queued_text,
                "source": "bus",
                "clientMessageId": "bus:m_queued_a,m_queued_b",
            }),
        };
        router
            .queue_prompt_observed(
                &sid,
                queued_text.clone(),
                Arc::new(NoopSink),
                queued_accepted,
            )
            .await
            .expect("queued bus dispatch");

        let refs = tracker.recent_prompt_refs(&sid.0);
        assert_eq!(refs.len(), 3);
        assert_eq!(refs[1].client_message_id, "bus:m_multi_a,m_multi_b");
        assert_eq!(refs[1].text_sha256, prompt_text_sha256(&multi_rendered));
        assert_eq!(refs[2].client_message_id, "bus:m_queued_a,m_queued_b");
        assert_eq!(refs[2].text_sha256, prompt_text_sha256(&queued_text));
    }

    #[tokio::test]
    async fn refused_pre_entry_bus_dm_does_not_steal_later_identical_dm() {
        use nexus_contracts::batch::BatchMessage;
        use nexus_contracts::{AgentUpdateKind, Kind, MessageId, Scope};
        use nexus_harness_core::wire::{
            match_prompt_origin_ref, prompt_text_sha256, AdapterLaneState, ExchangeCaller,
            PromptOriginRef,
        };

        struct NoopSink;
        #[async_trait]
        impl EventSink for NoopSink {
            async fn emit(&self, _event: WsEvent) {}
        }

        let tracker = Arc::new(DeliveryConfirmationTracker::new());
        let fake_acp = FakeAcp::with_liveness(Some(true));
        fake_acp.fail_next_inject(InjectError::Contract(ContractError {
            code: -32004,
            message: "no adapter ready for session".into(),
        }));
        let router = RoutingTurnExec::new(
            CodexAppServerTransport::new(),
            PtyTransport::default(),
            Arc::new(fake_acp),
        )
        .with_delivery_confirmation(tracker.clone());

        let sid = SessionId("s_refused_then_identical".into());
        let body = "Reply with exact text: IDENTICAL_DM_OK";
        let make_dm = |id: &str| NexusBatch {
            counts: BatchCounts {
                dms: 1,
                thread: 0,
                total: 1,
            },
            dms: vec![BatchMessage {
                id: MessageId(id.into()),
                from: "operator".into(),
                kind: Kind::Human,
                scope: Scope::Dm,
                thread: None,
                topic: None,
                body: body.into(),
                truncated: false,
                auto_reply: false,
                relay: None,
                via: None,
                node: None,
            }],
            threads: vec![],
            dm_message_ids: vec![MessageId(id.into())],
            thread_message_ids: vec![],
            message_ids: vec![MessageId(id.into())],
        };

        let dm_a = make_dm("m_refused_a");
        let ev_a = WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "text": body,
                "source": "bus",
                "clientMessageId": "bus:m_refused_a",
            }),
        };
        let err = router
            .inject_turn_observed(&sid, &dm_a, Arc::new(NoopSink), ev_a)
            .await
            .expect_err("first DM must fail pre-entry with InjectError::Contract");
        assert!(matches!(err, InjectError::Contract(_)));
        assert!(
            tracker.recent_prompt_refs(&sid.0).is_empty(),
            "refused pre-entry turn must clear its prompt ref immediately"
        );

        let dm_b = make_dm("m_delivered_b");
        let ev_b = WsEvent::AgentUpdate {
            session_id: sid.clone(),
            kind: AgentUpdateKind::UserInput,
            data: serde_json::json!({
                "text": body,
                "source": "bus",
                "clientMessageId": "bus:m_delivered_b",
            }),
        };
        router
            .inject_turn_observed(&sid, &dm_b, Arc::new(NoopSink), ev_b)
            .await
            .expect("second identical DM must succeed");

        let refs = tracker.recent_prompt_refs(&sid.0);
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].client_message_id, "bus:m_delivered_b");

        let prompt_refs: Vec<PromptOriginRef> = refs
            .into_iter()
            .map(|r| PromptOriginRef {
                client_message_id: r.client_message_id,
                text_sha256: r.text_sha256,
                turn_origin: Some("bus".into()),
                is_meta: false,
                wakeup_source: None,
            })
            .collect();
        let digest = prompt_text_sha256(body);
        let matched = match_prompt_origin_ref(
            &prompt_refs,
            std::slice::from_ref(&digest),
            Some(&digest),
            &ExchangeCaller {
                program: "claude".into(),
                session: sid.0.clone(),
                agent: "agent-1".into(),
                model: "claude-sonnet-4-6".into(),
                ..Default::default()
            },
            &AdapterLaneState::default(),
        )
        .expect("delivered DM B must match");
        assert_eq!(
            matched.client_message_id, "bus:m_delivered_b",
            "identical DM B must be attributed to B, never to refused DM A"
        );
    }
}
