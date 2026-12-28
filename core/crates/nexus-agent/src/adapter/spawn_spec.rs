//! Generic ACP adapter for **spawn-spec** (manifest-defined) harnesses.
//!
//! An ACP-pure harness is one whose entire integration is "spawn this command; it speaks ACP on
//! stdio". For those, no per-harness Rust is needed: the spawn command comes from a TOML manifest
//! (parsed at the composition root — see the `nexus` crate's `spawn_spec` module), the contract
//! side is a [`nexus_harness_core::GenericHarness`], and all protocol work lives in [`AcpEngine`].
//! The adapter below is the runtime half: it owns the resolved [`HarnessCommand`] and drives the
//! identical ACP path the code-owned adapters use (`session/new` / `session/load` /
//! `session/prompt` / `session/cancel`).
//!
//! Deliberately **not** here: harness-specific bootstrap (hook installs, config injection, or
//! other bespoke environment setup). A runtime that needs bespoke setup has outgrown a manifest
//! and should become a harness crate.

use async_trait::async_trait;

use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SteerCapability};

use super::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use super::{Adapter, AdapterInjectError, StreamEvent};

/// Adapter for a manifest-defined ACP-pure harness. Owns the resolved spawn command and the live
/// ACP engine; the protocol path is identical to the code-owned ACP adapters.
pub struct SpawnSpecAdapter {
    command: HarnessCommand,
    engine: AcpEngine,
    ctx: LaunchCtx,
}

impl SpawnSpecAdapter {
    /// Build the adapter for `id` over the manifest's base `command`, layered with the launch
    /// context: the launch cwd applies when the manifest doesn't pin one, and the launch env
    /// (agent identity vars) is appended after the manifest env so identity always wins.
    pub fn new(id: HarnessId, mut command: HarnessCommand, ctx: LaunchCtx) -> Self {
        if command.cwd.is_none() {
            command.cwd = ctx.cwd.clone();
        }
        command.env.extend(ctx.env.iter().cloned());
        Self {
            command,
            engine: AcpEngine::for_harness(id)
                .with_reporting(ctx.model_reporting.clone())
                .with_env_remove(ctx.env_remove.clone())
                .with_hook_context(ctx.hook_context.clone())
                .with_memory_limits(ctx.memory_limits.clone()),
            ctx,
        }
    }

    /// The resolved spawn command this adapter will run (program + args + cwd + env).
    pub fn command(&self) -> &HarnessCommand {
        &self.command
    }
}

#[async_trait]
impl Adapter for SpawnSpecAdapter {
    async fn attach_acp_observed(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
        observation: super::AcpPrimaryObservation,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp_observed(target, observation).await
    }
    async fn attach_acp(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp(target).await
    }
    async fn open_session(&self) -> Result<(), NexusError> {
        self.engine.spawn_and_initialize(&self.command).await?;
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.engine.spawn_and_initialize(&self.command).await?;
        self.engine
            .load_session(resume_key, self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.engine.inject(prompt).await
    }

    fn steer_capability(&self) -> SteerCapability {
        SteerCapability::InterruptAndSend
    }

    fn relay_mid_turn_user_input(&self, event: StreamEvent) -> bool {
        self.engine.relay_mid_turn_user_input(event)
    }

    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        nexus_contracts::TurnObservation {
            steer_capability: self.steer_capability(),
            ..self.engine.observe_turn()
        }
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.engine.cancel_active_turn().await
    }

    async fn stop_active_turn(&self) -> Result<(), NexusError> {
        self.engine.stop_active_turn_native().await
    }

    async fn inject_with_accepted_event(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
    ) -> Result<(), AdapterInjectError> {
        self.engine
            .inject_with_accepted_event(prompt, accepted_event)
            .await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(self.engine.take_updates())
    }

    async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<StreamEvent>, AdapterInjectError> {
        self.engine.inject_completion_observed(prompt).await
    }

    async fn kill(&self) {
        self.engine.kill().await
    }

    fn install_live(&self) -> Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>> {
        Some(self.engine.install_live())
    }

    fn clear_live(&self) {
        self.engine.clear_live()
    }

    fn is_alive(&self) -> bool {
        self.engine.native_owner_alive().unwrap_or(true)
    }

    fn native_owner_alive(&self) -> Option<bool> {
        self.engine.native_owner_alive()
    }

    fn runtime_process_ids(&self) -> Option<nexus_common::RuntimeProcessIds> {
        self.engine.runtime_process_ids()
    }

    async fn acp_session_id(&self) -> Option<String> {
        self.engine.acp_session_id().await
    }

    async fn acp_state(&self) -> Result<serde_json::Value, nexus_contracts::ContractError> {
        self.engine.acp_state().await
    }

    async fn acp_call(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, nexus_contracts::RpcError> {
        self.engine.acp_call(method, params).await
    }

    async fn new_session_only(&self) -> Result<(), NexusError> {
        // session/new on the already-connected engine (no re-spawn) — the resume-fail fallback.
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    fn is_turn_busy(&self) -> bool {
        self.engine.is_turn_busy()
    }

    fn try_lock_turn_for_teardown(&self) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        self.engine
            .try_lock_turn_owned()
            .map(|guard| Box::new(guard) as Box<dyn std::any::Any + Send + Sync>)
    }

    async fn wait_for_turn_idle(&self) {
        self.engine.wait_for_turn_idle().await
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        true
    }

    fn install_unsolicited_relay(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<super::UnsolicitedRelayItem>> {
        Some(self.engine.install_unsolicited_relay())
    }

    fn clear_unsolicited_relay(&self) {
        self.engine.clear_unsolicited_relay();
    }

    async fn inject_with_owned_live_relay(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<
            dyn FnOnce(Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>>) + Send,
        >,
    ) -> Result<nexus_contracts::BusTurnOutcome, super::AdapterInjectError> {
        self.engine
            .inject_with_owned_live_relay(prompt, accepted_event, on_turn_owned)
            .await
    }

    async fn submit_prompt_for_acceptance(
        &self,
        prompt: String,
        fence: std::sync::Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
        session_scope: Box<dyn super::SessionAcceptanceScope>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        self.engine
            .submit_prompt_for_acceptance(prompt, fence, session_scope)
            .await
    }
}
