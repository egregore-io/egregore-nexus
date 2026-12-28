//! The Hermes harness adapter (backend spec §5): injection over **ACP** — the one uniform
//! transport every harness uses. Hermes (Nous Research) speaks ACP natively via its `hermes acp`
//! subcommand (stdio JSON-RPC), so — like opencode and unlike claude/codex which shell out to an
//! npm ACP bridge — the spawn command is just the `hermes` binary itself. All real-protocol work
//! lives in [`AcpEngine`]; this adapter mirrors the codex/opencode adapters.
//!
//! `--accept-hooks` is passed by default so a daemon-spawned (non-TTY) Hermes auto-approves shell
//! hooks instead of blocking on a TTY prompt (mirrors claude/codex bypassing interactive gates).
//!
//! **Why hermes previously never came online, and the fix.** The shared ACP `session/new` path
//! injects a *stdio* `nexus-bus` MCP server into the request (see
//! [`super::super::engine::build_new_session_request`]). hermes REJECTS that: its `initialize`
//! advertises NO `mcpCapabilities` at all, and its `session/new` Pydantic schema does not accept
//! the engine's stdio MCP wire form — so a forced stdio entry makes `session/new` fail with
//! `-32602 Invalid params`, the session never opens, and the agent never reports online (verified
//! live against `hermes 0.17.0`). The fix mirrors opencode and is two-sided:
//!   1. The adapter sets [`LaunchCtx::suppress_acp_mcp`] so the engine does NOT put the stdio MCP
//!      server into hermes's `session/new`. Without the bad MCP entry, `session/new` succeeds and
//!      hermes comes online and replies over ACP. This is the proven online + reply path.
//!   2. The bus is reached via the **`nexus` CLI** (on the agent's PATH), documented in the
//!      installed `nexus-bus` skill — exactly like the claude adapter. A `mcp_servers.nexus-bus`
//!      `config.yaml` entry the hermes way ([`super::skill::write_hermes_mcp_config`]) is available
//!      but **OPT-IN** (`NEXUS_HERMES_BUS_MCP=1`): hermes connects configured MCP servers eagerly at
//!      ACP startup and that blocks `initialize` (verified live — even with a healthy server), so
//!      wiring it on by default would re-introduce the "never came online" bug. See `skill.rs`.
//! The HEADED (TUI) launch builder (`nexus-pty::command::harness_command`) likewise gives hermes a
//! BARE `hermes` (no claude `--mcp-config`, which hermes parses as a positional command and dies).
//!
//! The **real-binary spawn** ([`HermesAdapter::new`] / the [`crate::AdapterRegistry`] built-in)
//! is gated behind the `live` cargo feature: without `live`, `open_session` returns
//! [`NexusError::Adapter`] rather than launching a process. The always-enabled
//! [`HermesAdapter::with_command`] constructor lets the hermetic tests drive the full
//! `open → inject → stream` path against the fake ACP harness without `live`.

use std::path::Path;

use async_trait::async_trait;

use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SteerCapability};
use nexus_harness_core::{
    first_non_empty_env_in_context, native_harness_program, resolve_acp_cmd_override,
    resolve_harness_executable_in_context, NativeProcessPlatform, HERMES_BIN_ENV_VARS,
};

use super::super::engine::{AcpEngine, HarnessCommand, LaunchCtx, NativeAcpLaunch};
use super::super::{Adapter, AdapterInjectError, StreamEvent};

/// Hermes ACP adapter. Owns the resolved spawn command and the live ACP engine.
pub struct HermesAdapter {
    launch: NativeAcpLaunch,
    engine: AcpEngine,
    ctx: LaunchCtx,
    preparation_error: Option<String>,
}

impl HermesAdapter {
    /// Configured model evidence from the adapter's ACP metadata surface. This does not
    /// advertise per-turn/response model selection. Usage follows the pinned ACP producer's
    /// explicit scope; context and account sources are independent capabilities.
    pub fn model_reporting_profile() -> crate::adapter::AdapterModelReportingProfile {
        use crate::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
        use nexus_contracts::{
            ModelEvidenceCapability, ModelObservationSource, ModelReportBackend,
        };
        let source = ModelObservationSource::new("acp.config_options").unwrap();
        AdapterModelReportingProfile::new(
            ModelReportBackend::new("hermes.acp").unwrap(),
            ModelEvidenceCapability::Supported,
            ModelEvidenceCapability::Unverified,
            ModelEvidenceCapability::Unverified,
            AcpModelMetadataDialect::ConfigOptionsAndLegacyModels {
                config_options_source: source,
                legacy_models_source: ModelObservationSource::new("acp.models").unwrap(),
            },
        )
        .expect("builtin ACP reporting profile is valid")
        .with_telemetry({
            use crate::adapter::{
                AcpPromptUsageScope, AdapterTelemetryCapability, AdapterTelemetryReportingProfile,
            };
            AdapterTelemetryReportingProfile::new(
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(
                        ModelObservationSource::new(
                            nexus_harness_telemetry::HERMES_PROMPT_USAGE_SOURCE,
                        )
                        .unwrap(),
                    ),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(
                        ModelObservationSource::new(nexus_harness_telemetry::HERMES_CONTEXT_SOURCE)
                            .unwrap(),
                    ),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(ModelEvidenceCapability::Unsupported, None)
                    .unwrap(),
            )
            .with_prompt_usage(AcpPromptUsageScope::SessionCumulative)
            .expect("builtin ACP usage semantics have a captured source")
            .with_context_usage(crate::adapter::AcpContextUsageBasis::HermesRequestEstimate)
            .expect("builtin ACP context semantics have a captured source")
        })
    }

    /// Construct a Hermes adapter that will spawn the **real** `hermes acp` process for the given
    /// working directory.
    pub fn new(mut ctx: LaunchCtx) -> Self {
        // hermes rejects a stdio MCP server in ACP `session/new` (`-32602`), so suppress the
        // engine's stdio injection: the bus is wired via hermes's `config.yaml` written below.
        ctx.suppress_acp_mcp = true;
        let launch_cwd = ctx.cwd.as_deref().map(Path::new);
        let (mut launch, binary_error) = match resolve_launch(launch_cwd, &ctx.env) {
            Ok(cmd) => (cmd, None),
            Err(err) => (
                NativeAcpLaunch::explicit(HarnessCommand {
                    program: default_native_program(),
                    args: vec!["acp".into(), "--accept-hooks".into()],
                    cwd: ctx.cwd.clone(),
                    ..Default::default()
                }),
                Some(err),
            ),
        };
        let command = &mut launch.command;
        command.env = ctx.env.clone();
        let hub_error = if ctx.mcp_hub.is_some() || ctx.launch_config.is_some() {
            let hub = ctx.mcp_hub.clone();
            let nexus_exe = ctx
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_CLI")
                .map(|(_, v)| v.clone())
                .filter(|v| !v.trim().is_empty())
                .or_else(|| {
                    std::env::current_exe()
                        .ok()
                        .and_then(|p| p.to_str().map(str::to_string))
                })
                .unwrap_or_else(|| "nexus".to_string());
            match super::skill::prepare_hermes_acp_managed_overlay_with_launch_config(
                &ctx,
                hub.as_ref(),
                &nexus_exe,
            ) {
                Ok(managed_dir) => {
                    // Leave HERMES_HOME untouched so native .env, auth.json, auth.lock, and
                    // state.db keep full native ownership; apply MCP Hub and LaunchConfig
                    // overrides strictly via Hermes's native HERMES_MANAGED_DIR leaf overlay.
                    command.env.retain(|(k, _)| {
                        k != "HERMES_MANAGED_DIR"
                            && (hub.is_none()
                                || (k != nexus_common::NEXUS_MCP_URL_ENV
                                    && k != nexus_common::NEXUS_MCP_TOKEN_ENV))
                    });
                    command.env.push((
                        "HERMES_MANAGED_DIR".to_string(),
                        managed_dir.to_string_lossy().into_owned(),
                    ));
                    if let Some(hub) = hub {
                        command
                            .env
                            .push((nexus_common::NEXUS_MCP_URL_ENV.to_string(), hub.hub_url));
                        command
                            .env
                            .push((nexus_common::NEXUS_MCP_TOKEN_ENV.to_string(), hub.token));
                    } else if let Some(cwd) = &ctx.cwd {
                        // Without MCP Hub, still install legacy project config/bootstrap if opted in.
                        super::skill::install(cwd, &ctx);
                    }
                    None
                }
                Err(err) => Some(err),
            }
        } else {
            // Install launch-local bootstrap into hermes's project cwd: the `nexus-bus` skill (under
            // `.hermes/skills`), the bootstrap-register script, and — when opted in — the `nexus-bus`
            // MCP server entry in hermes's `config.yaml`.
            if let Some(cwd) = &ctx.cwd {
                super::skill::install(cwd, &ctx);
            }
            None
        };
        let preparation_error = hub_error.or(binary_error);
        let mut adapter = Self::build(launch, ctx);
        adapter.preparation_error = preparation_error;
        adapter
    }

    /// Construct a Hermes adapter over an explicit [`HarnessCommand`] (the hermetic tests point
    /// this at the fake ACP harness). The protocol path is identical to [`HermesAdapter::new`].
    pub fn with_command(command: HarnessCommand) -> Self {
        let ctx = LaunchCtx {
            cwd: command.cwd.clone(),
            suppress_acp_mcp: true,
            ..Default::default()
        };
        Self::with_command_and_context(command, ctx)
    }

    /// Construct over an explicit command with an already-captured launch context.
    /// The command is used verbatim; launch bootstrap/config preparation stays in `new`.
    /// Reporting is seeded before initialize through the same assembly as normal launches.
    pub fn with_command_and_context(command: HarnessCommand, ctx: LaunchCtx) -> Self {
        Self::build(NativeAcpLaunch::explicit(command), ctx)
    }

    fn build(launch: NativeAcpLaunch, mut ctx: LaunchCtx) -> Self {
        ctx.suppress_acp_mcp = true;
        Self {
            launch,
            engine: AcpEngine::for_harness(
                HarnessId::new("hermes").expect("builtin harness id is valid"),
            )
            .with_reporting(ctx.model_reporting.clone())
            .with_hook_context(ctx.hook_context.clone())
            .with_native_authentication_policy(ctx.native_authentication)
            .with_env_remove(ctx.env_remove.clone())
            .with_memory_limits(ctx.memory_limits.clone()),
            ctx,
            preparation_error: None,
        }
    }

    /// The resolved spawn command this adapter will run (program + args + cwd).
    pub fn command(&self) -> &HarnessCommand {
        &self.launch.command
    }

    /// Captured launch context for this adapter (`suppress_acp_mcp`, `mcp_hub`, etc.).
    pub fn launch_ctx(&self) -> &LaunchCtx {
        &self.ctx
    }

    /// Launch preparation error captured during construction, if any.
    pub fn preparation_error(&self) -> Option<&str> {
        self.preparation_error.as_deref()
    }
}

fn default_native_program() -> String {
    native_harness_program("hermes", NativeProcessPlatform::current())
        .expect("supported harness has a native executable")
        .into()
}

/// Resolve the exact subprocess to put **Hermes** into ACP mode in the intended launch context
/// (`cwd` + `env`).
///
/// Resolution order:
/// 1. Explicit non-empty `NEXUS_HERMES_ACP_CMD` (+ optional `NEXUS_HERMES_ACP_ARGS`, default
///    `acp --accept-hooks`). Empty or whitespace-only values are ignored as unset.
/// 2. Explicit non-empty `NEXUS_HERMES_BIN` (must be an absolute executable file; relative or
///    missing overrides fail closed).
/// 3. User-installed `hermes` (`hermes.exe` on Windows) resolved from launch-context `PATH`.
pub fn hermes_command_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<HarnessCommand, String> {
    resolve_launch(cwd, env).map(|launch| launch.command)
}

fn resolve_launch(cwd: Option<&Path>, env: &[(String, String)]) -> Result<NativeAcpLaunch, String> {
    NativeAcpLaunch::resolve(
        cwd,
        env,
        "NEXUS_HERMES_ACP_CMD",
        "NEXUS_HERMES_ACP_ARGS",
        &["acp", "--accept-hooks"],
        || {
            resolve_harness_executable_in_context("hermes", cwd, env)
                .map(|path| path.to_string_lossy().into_owned())
        },
    )
}

/// Resolve the exact subprocess to put **Hermes** into ACP mode.
///
/// Default: `hermes acp --accept-hooks` (ACP is built into the binary; `--accept-hooks` skips the
/// TTY shell-hook prompt for non-interactive daemon spawns). Overrides:
/// - `NEXUS_HERMES_ACP_CMD` — full program path (e.g. an absolute `hermes`); when set (non-empty),
///   `NEXUS_HERMES_ACP_ARGS` (whitespace-split) supplies its args (default `acp --accept-hooks`).
/// - `NEXUS_HERMES_BIN` — explicit Hermes binary path (run with `acp --accept-hooks`).
pub fn hermes_command(cwd: Option<String>) -> HarnessCommand {
    if let Some((program, args)) = resolve_acp_cmd_override(
        "NEXUS_HERMES_ACP_CMD",
        "NEXUS_HERMES_ACP_ARGS",
        &["acp", "--accept-hooks"],
        &[],
    ) {
        return HarnessCommand {
            program,
            args,
            cwd,
            ..Default::default()
        };
    }
    let program = first_non_empty_env_in_context(&[], HERMES_BIN_ENV_VARS)
        .map(|(_, value)| value)
        .unwrap_or_else(default_native_program);
    HarnessCommand {
        program,
        args: vec!["acp".into(), "--accept-hooks".into()],
        cwd,
        ..Default::default()
    }
}

#[async_trait]
impl Adapter for HermesAdapter {
    async fn attach_acp_observed(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
        observation: super::super::AcpPrimaryObservation,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp_observed(target, observation).await
    }
    async fn native_bootstrap_state(&self) -> super::super::engine::NativeBootstrapState {
        self.engine.native_bootstrap_state().await
    }

    async fn attach_acp_bootstrap(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
        proof: &super::super::engine::AcpAwaitingAuthentication,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp_bootstrap(target, proof).await
    }
    async fn take_initial_launch_completion(
        &self,
        proof: &super::super::engine::AcpAwaitingAuthentication,
    ) -> nexus_contracts::AcpPortResult<Option<super::super::engine::AcpInitialLaunchCompletion>>
    {
        self.engine.take_initial_launch_completion(proof).await
    }
    async fn adopt_initial_launch_completion(
        &self,
        receipt: std::sync::Arc<super::super::engine::AcpInitialLaunchCompletion>,
    ) -> nexus_contracts::AcpPortResult<super::super::engine::AcpInitialLaunchAdoption> {
        self.engine.adopt_initial_launch_completion(receipt).await
    }

    async fn attach_acp(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp(target).await
    }
    async fn open_session(&self) -> Result<(), NexusError> {
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        self.launch.spawn(&self.engine).await?;
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        self.launch.spawn(&self.engine).await?;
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

    fn is_alive(&self) -> bool {
        self.engine.native_owner_alive().unwrap_or(true)
    }

    fn native_owner_alive(&self) -> Option<bool> {
        self.engine.native_owner_alive()
    }

    fn install_live(&self) -> Option<tokio::sync::mpsc::UnboundedReceiver<StreamEvent>> {
        Some(self.engine.install_live())
    }

    fn clear_live(&self) {
        self.engine.clear_live()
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
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    fn is_turn_busy(&self) -> bool {
        self.engine.is_turn_busy()
    }

    async fn wait_for_turn_idle(&self) {
        self.engine.wait_for_turn_idle().await
    }

    fn install_unsolicited_relay(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<super::super::UnsolicitedRelayItem>> {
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
    ) -> Result<nexus_contracts::BusTurnOutcome, super::super::AdapterInjectError> {
        self.engine
            .inject_with_owned_live_relay(prompt, accepted_event, on_turn_owned)
            .await
    }

    async fn submit_prompt_for_acceptance(
        &self,
        prompt: String,
        fence: std::sync::Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
        session_scope: Box<dyn super::super::SessionAcceptanceScope>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        self.engine
            .submit_prompt_for_acceptance(prompt, fence, session_scope)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hermes_adapter_suppresses_acp_mcp() {
        // The adapter must mark its ctx so the engine drops the stdio MCP server from session/new —
        // hermes rejects a stdio MCP over ACP (`-32602`), so the bus is wired via config.yaml.
        let adapter = HermesAdapter::with_command(HarnessCommand {
            program: "hermes".into(),
            args: vec!["acp".into(), "--accept-hooks".into()],
            cwd: None,
            ..Default::default()
        });
        assert!(
            adapter.ctx.suppress_acp_mcp,
            "hermes must suppress ACP-injected MCP"
        );
    }
}
