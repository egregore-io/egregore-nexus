//! The Antigravity (`agy acp`) headless ACP adapter.
//!
//! Antigravity's Go CLI (`agy`) speaks ACP v1 natively over stdio via `agy acp`, honors the
//! stdio `nexus-bus` MCP server passed in `session/new` and `session/resume`, and supports silent
//! resumption via `session/resume` (unlike `session/load`, which replays historical turns).
//!
//! Launch environment policy:
//! - Sets `AGY_CLI_DISABLE_AUTO_UPDATE=1` unless explicitly overridden in `ctx.env`.
//! - Strips ambient `GEMINI_API_KEY`, `GOOGLE_API_KEY`, and `GOOGLE_GENAI_USE_VERTEXAI` from the
//!   inherited daemon environment (unless explicitly passed in `ctx.env`) so `agy` uses the
//!   user's cached Google account login instead of failing with 401 on an inherited key.
//! - Never passes permission-bypass flags (`--dangerously-skip-permissions`) and never spoofs
//!   client identity.

use std::path::Path;

use async_trait::async_trait;

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_agent::{Adapter, AdapterInjectError, StreamEvent};
use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SteerCapability};
use nexus_harness_core::{
    first_non_empty_env_in_context, native_harness_program, resolve_acp_cmd_override,
    resolve_harness_executable_in_context, NativeProcessPlatform, AGY_BIN_ENV_VARS,
};

/// Ambient API-key environment variables stripped by default when spawning `agy acp`, unless the
/// launch context explicitly supplies them.
pub const STRIPPED_AMBIENT_API_KEYS: &[&str] = &[
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
];

/// Antigravity (`agy acp`) adapter. Owns the resolved spawn command and the live ACP engine.
pub struct AntigravityAdapter {
    command: HarnessCommand,
    stripped_env: Vec<String>,
    engine: AcpEngine,
    ctx: LaunchCtx,
    preparation_error: Option<String>,
}

impl AntigravityAdapter {
    /// Configured model and telemetry reporting profile for `agy acp`.
    ///
    /// `agy acp` exposes the active model via `configOptions` (`category: "model"`), end-turn
    /// token usage via `PromptResponse.usage`, and live context occupancy via `usage_update`.
    pub fn model_reporting_profile() -> nexus_agent::adapter::AdapterModelReportingProfile {
        use nexus_agent::adapter::{
            AcpContextUsageBasis, AcpModelMetadataDialect, AcpPromptUsageScope,
            AdapterModelReportingProfile, AdapterTelemetryCapability,
            AdapterTelemetryReportingProfile,
        };
        use nexus_contracts::{
            ModelEvidenceCapability, ModelObservationSource, ModelReportBackend,
        };
        let source = ModelObservationSource::new("antigravity.acp.config_options").unwrap();
        AdapterModelReportingProfile::new(
            ModelReportBackend::new("antigravity.acp").unwrap(),
            ModelEvidenceCapability::Supported,
            ModelEvidenceCapability::Unverified,
            ModelEvidenceCapability::Unverified,
            AcpModelMetadataDialect::ConfigOptions { source },
        )
        .expect("builtin Antigravity ACP reporting profile is valid")
        .with_telemetry(
            AdapterTelemetryReportingProfile::new(
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(
                        ModelObservationSource::new(
                            nexus_harness_telemetry::ANTIGRAVITY_PROMPT_USAGE_SOURCE,
                        )
                        .unwrap(),
                    ),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(
                        ModelObservationSource::new(
                            nexus_harness_telemetry::ANTIGRAVITY_CONTEXT_SOURCE,
                        )
                        .unwrap(),
                    ),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(ModelEvidenceCapability::Unsupported, None)
                    .unwrap(),
            )
            .with_prompt_usage(AcpPromptUsageScope::LastPrompt)
            .expect("builtin Antigravity ACP usage semantics have a captured source")
            .with_context_usage(AcpContextUsageBasis::AntigravityUsageUpdate)
            .expect("builtin Antigravity ACP context semantics have a captured source"),
        )
    }

    /// Construct an Antigravity adapter that spawns the real `agy acp` binary for `ctx`.
    pub fn new(ctx: LaunchCtx) -> Self {
        let launch_cwd = ctx.cwd.as_deref().map(Path::new);
        let (mut command, binary_error) = match antigravity_command_in_context(launch_cwd, &ctx.env)
        {
            Ok(cmd) => (cmd, None),
            Err(err) => (
                HarnessCommand {
                    program: default_native_program(),
                    args: vec!["acp".into()],
                    cwd: ctx.cwd.clone(),
                    ..Default::default()
                },
                Some(err),
            ),
        };
        let has_auto_update = ctx
            .env
            .iter()
            .any(|(key, _)| key == "AGY_CLI_DISABLE_AUTO_UPDATE");
        if !has_auto_update {
            command
                .env
                .push(("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "1".into()));
        }
        command.env.extend(ctx.env.iter().cloned());
        let stripped_env: Vec<String> = STRIPPED_AMBIENT_API_KEYS
            .iter()
            .filter(|&&key| !ctx.env.iter().any(|(explicit, _)| explicit == key))
            .map(|&key| key.to_string())
            .collect();
        let mut adapter = Self::build(command, stripped_env, ctx);
        // Resolution and settings/bootstrap preparation are independent fail-closed gates.
        adapter.preparation_error =
            combine_preparation_errors([binary_error, adapter.preparation_error.take()]);
        adapter
    }

    /// Construct over an explicit [`HarnessCommand`] (used by hermetic tests against the fake ACP
    /// harness).
    pub fn with_command(command: HarnessCommand) -> Self {
        let ctx = LaunchCtx {
            cwd: command.cwd.clone(),
            ..Default::default()
        };
        Self::with_command_and_context(command, ctx)
    }

    /// Construct over an explicit command with an already-captured [`LaunchCtx`].
    pub fn with_command_and_context(command: HarnessCommand, ctx: LaunchCtx) -> Self {
        Self::build(command, Vec::new(), ctx)
    }

    fn build(mut command: HarnessCommand, mut stripped_env: Vec<String>, ctx: LaunchCtx) -> Self {
        for key in &ctx.env_remove {
            if !stripped_env.iter().any(|existing| existing == key) {
                stripped_env.push(key.clone());
            }
        }
        let (bootstrap, bootstrap_error) = match prepare_bus_bootstrap(&mut command, &ctx) {
            Ok(bootstrap) => (bootstrap, None),
            Err(error) => (None, Some(error)),
        };
        let hub_error = if let Some(hub) = ctx.mcp_hub.as_ref() {
            prepare_acp_mcp_hub_settings(&mut command, &ctx, hub, bootstrap.as_ref()).err()
        } else {
            if let Some(bootstrap) = bootstrap.as_ref() {
                insert_settings_arg(&mut command, &bootstrap.settings_path);
            }
            None
        };
        if bootstrap.is_some() {
            command.cwd = ctx
                .workspace_bootstrap
                .as_deref()
                .map(|path| path.to_string_lossy().into_owned());
        }
        let preparation_error = combine_preparation_errors([bootstrap_error, hub_error]);
        let engine = AcpEngine::for_harness(
            HarnessId::new(crate::HARNESS_ID).expect("builtin harness id is valid"),
        )
        .with_reporting(ctx.model_reporting.clone())
        .with_hook_context(ctx.hook_context.clone())
        // Keep model switching deferred until authenticated real-binary verification.
        // Configuration reports and non-model setters remain available.
        .with_model_configuration_verified(false)
        .with_env_remove(stripped_env.clone())
        .with_memory_limits(ctx.memory_limits.clone());
        Self {
            command,
            stripped_env,
            engine,
            ctx,
            preparation_error,
        }
    }

    /// The resolved spawn command this adapter will run (program + args + cwd + env).
    pub fn command(&self) -> &HarnessCommand {
        &self.command
    }

    /// Ambient environment variable names stripped before applying [`HarnessCommand::env`].
    pub fn stripped_env(&self) -> &[String] {
        &self.stripped_env
    }

    /// Launch preparation error captured during construction, if any.
    pub fn preparation_error(&self) -> Option<&str> {
        self.preparation_error.as_deref()
    }
}

fn combine_preparation_errors(errors: impl IntoIterator<Item = Option<String>>) -> Option<String> {
    let errors: Vec<String> = errors.into_iter().flatten().collect();
    if errors.is_empty() {
        None
    } else {
        Some(errors.join("; "))
    }
}

fn insert_settings_arg(command: &mut HarnessCommand, settings_path: &Path) {
    let insert_at = command
        .args
        .iter()
        .position(|arg| arg == "--")
        .unwrap_or(command.args.len());
    command.args.splice(
        insert_at..insert_at,
        [
            "--settings".into(),
            settings_path.to_string_lossy().into_owned(),
        ],
    );
}

fn ctx_env_value<'a>(env: &'a [(String, String)], key: &str) -> Option<&'a str> {
    env.iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .filter(|v| !v.trim().is_empty())
}

fn safe_acp_dir_component(raw: &str) -> String {
    let safe: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if safe.is_empty() {
        "session".to_string()
    } else {
        safe
    }
}

fn prepare_acp_mcp_hub_settings(
    command: &mut HarnessCommand,
    ctx: &LaunchCtx,
    hub: &nexus_common::McpHubLaunchConfig,
    bootstrap: Option<&crate::native::bridge::AcpBusBootstrap>,
) -> Result<(), String> {
    let id_hint = ctx_env_value(&ctx.env, "NEXUS_SESSION_ID")
        .or_else(|| ctx_env_value(&ctx.env, "NEXUS_AGENT_ID"))
        .or(ctx.bus_name.as_deref())
        .map(safe_acp_dir_component)
        .unwrap_or_else(|| format!("acp-{}", std::process::id()));
    let settings_path = if let Some(bootstrap) = bootstrap {
        bootstrap.settings_path.clone()
    } else if let Some(nexus_home) = ctx_env_value(&ctx.env, "NEXUS_HOME") {
        std::path::PathBuf::from(nexus_home)
            .join("agy-acp")
            .join(&id_hint)
            .join(crate::native::bridge::SETTINGS_FILE)
    } else {
        std::env::temp_dir()
            .join("nexus-agy-acp")
            .join(&id_hint)
            .join(crate::native::bridge::SETTINGS_FILE)
    };
    let (custom_settings, remaining_args) =
        crate::headed::extract_and_strip_settings_args(&command.args)
            .map_err(|err| format!("parse Antigravity ACP --settings override: {err}"))?;
    // Only a successful host-authorized bootstrap supplies this runtime-owned base. Its
    // strict, read-only copy of any operator settings already has mandatory private trust
    // applied. Never use an arbitrary user path as evidence of completed bootstrap.
    let resolved_custom = if let Some(bootstrap) = bootstrap {
        Some(bootstrap.settings_path.clone())
    } else {
        custom_settings.map(|raw| {
            let path = std::path::PathBuf::from(&raw);
            if path.is_relative() {
                if let Some(cwd) = command.cwd.as_deref() {
                    return std::path::Path::new(cwd).join(path);
                }
            }
            path
        })
    };
    let user_settings_path = ctx_env_value(&ctx.env, "NEXUS_ANTIGRAVITY_USER_SETTINGS_PATH")
        .map(std::path::PathBuf::from)
        .or_else(crate::native::bridge::default_user_settings_path);
    crate::native::bridge::write_acp_mcp_hub_settings_with_custom_base(
        &settings_path,
        user_settings_path.as_deref(),
        resolved_custom.as_deref(),
        hub,
    )
    .map_err(|err| format!("write Antigravity ACP MCP Hub settings: {err}"))?;
    command.args = remaining_args;
    insert_settings_arg(command, &settings_path);
    Ok(())
}

fn prepare_bus_bootstrap(
    command: &mut HarnessCommand,
    ctx: &LaunchCtx,
) -> Result<Option<crate::native::bridge::AcpBusBootstrap>, String> {
    let Some(private_workspace) = ctx.workspace_bootstrap.as_deref() else {
        return Ok(None);
    };
    if [
        ctx.bus_name.as_deref(),
        ctx.bus_project.as_deref(),
        ctx.bus_client_key.as_deref(),
    ]
    .iter()
    .any(|value| value.is_none_or(|value| value.trim().is_empty()))
    {
        return Err("Antigravity ACP bus bootstrap requires captured bus identity".into());
    }
    let (custom_settings, remaining_args) =
        crate::headed::extract_and_strip_settings_args(&command.args)
            .map_err(|error| format!("Antigravity ACP bus bootstrap settings: {error}"))?;
    let custom_settings = custom_settings.map(|raw| {
        let path = std::path::PathBuf::from(raw);
        if path.is_relative() {
            if let Some(cwd) = command.cwd.as_deref() {
                return Path::new(cwd).join(path);
            }
        }
        path
    });
    let bootstrap = crate::native::bridge::prepare_acp_bus_bootstrap_with_custom_base(
        private_workspace,
        custom_settings.as_deref(),
    )
    .map_err(|error| format!("Antigravity ACP bus bootstrap failed: {error}"))?;
    command.args = remaining_args;
    Ok(Some(bootstrap))
}

fn default_native_program() -> String {
    native_harness_program(crate::HARNESS_ID, NativeProcessPlatform::current())
        .expect("Antigravity has a native executable")
        .into()
}

/// Resolve the exact subprocess to launch **Antigravity** in ACP mode in the intended launch
/// context (`cwd` + `env`).
///
/// Resolution order:
/// 1. Explicit non-empty `NEXUS_ANTIGRAVITY_ACP_CMD` (+ optional `NEXUS_ANTIGRAVITY_ACP_ARGS`,
///    default `acp`). Empty or whitespace-only values are ignored as unset.
/// 2. Explicit non-empty `NEXUS_AGY_BIN` / `NEXUS_ANTIGRAVITY_BIN` (must be an absolute
///    executable file; relative or missing overrides fail closed).
/// 3. User-installed `agy` (`agy.exe` on Windows) resolved from launch-context `PATH`.
pub fn antigravity_command_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<HarnessCommand, String> {
    let cwd_string = cwd.map(|p| p.to_string_lossy().into_owned());
    if let Some((program, args)) = resolve_acp_cmd_override(
        "NEXUS_ANTIGRAVITY_ACP_CMD",
        "NEXUS_ANTIGRAVITY_ACP_ARGS",
        &["acp"],
        env,
    ) {
        return Ok(HarnessCommand {
            program,
            args,
            cwd: cwd_string,
            ..Default::default()
        });
    }
    let executable = resolve_harness_executable_in_context(crate::HARNESS_ID, cwd, env)?;
    Ok(HarnessCommand {
        program: executable.to_string_lossy().into_owned(),
        args: vec!["acp".into()],
        cwd: cwd_string,
        ..Default::default()
    })
}

/// Resolve the exact subprocess to launch **Antigravity** in ACP mode.
///
/// Default: `agy acp` (`agy.exe acp` on Windows). Overrides:
/// - `NEXUS_ANTIGRAVITY_ACP_CMD` — full program path; when set (non-empty),
///   `NEXUS_ANTIGRAVITY_ACP_ARGS` (whitespace-split) supplies its args (default `acp`).
/// - `NEXUS_AGY_BIN` / `NEXUS_ANTIGRAVITY_BIN` — explicit `agy` binary path (run with `acp`).
pub fn antigravity_command(cwd: Option<String>) -> HarnessCommand {
    if let Some((program, args)) = resolve_acp_cmd_override(
        "NEXUS_ANTIGRAVITY_ACP_CMD",
        "NEXUS_ANTIGRAVITY_ACP_ARGS",
        &["acp"],
        &[],
    ) {
        return HarnessCommand {
            program,
            args,
            cwd,
            ..Default::default()
        };
    }
    let program = first_non_empty_env_in_context(&[], AGY_BIN_ENV_VARS)
        .map(|(_, value)| value)
        .unwrap_or_else(default_native_program);
    HarnessCommand {
        program,
        args: vec!["acp".into()],
        cwd,
        ..Default::default()
    }
}

#[async_trait]
impl Adapter for AntigravityAdapter {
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
        self.engine.spawn_and_initialize(&self.command).await?;
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        self.engine.spawn_and_initialize(&self.command).await?;
        // Use `session/resume` exclusively: `agy acp` advertises
        // `agentCapabilities.sessionCapabilities.resume` and reopens the conversation silently
        // without replaying prior history turns. If the spawned server does not advertise
        // `sessionCapabilities.resume`, `resume_session` fails closed before dispatch rather than
        // falling back to `session/load` (which replays prior history); callers may recover on
        // the same live connection via `new_session_only()`.
        self.engine
            .resume_session(resume_key, self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.engine.inject(prompt).await
    }

    fn steer_capability(&self) -> SteerCapability {
        SteerCapability::InterruptAndSend
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.engine.cancel_active_turn().await
    }

    fn observe_turn(&self) -> nexus_contracts::TurnObservation {
        nexus_contracts::TurnObservation {
            steer_capability: self.steer_capability(),
            ..self.engine.observe_turn()
        }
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

    async fn inject_completion_observed(
        &self,
        prompt: String,
    ) -> Result<Vec<StreamEvent>, AdapterInjectError> {
        self.engine.inject_completion_observed(prompt).await
    }

    async fn stream_updates(&self) -> Result<Vec<StreamEvent>, NexusError> {
        Ok(self.engine.take_updates())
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

    async fn inject_with_owned_live_relay(
        &self,
        prompt: String,
        accepted_event: Option<StreamEvent>,
        on_turn_owned: Box<dyn FnOnce(tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) + Send>,
    ) -> Result<(), nexus_agent::AdapterInjectError> {
        self.engine
            .inject_with_owned_live_relay(prompt, accepted_event, on_turn_owned)
            .await
    }

    async fn submit_prompt_for_acceptance(
        &self,
        prompt: String,
        fence: std::sync::Arc<dyn nexus_contracts::ports::PromptAcceptanceFence>,
        session_scope: Box<dyn nexus_agent::adapter::SessionAcceptanceScope>,
    ) -> nexus_contracts::ports::PromptAcceptanceOutcome {
        self.engine
            .submit_prompt_for_acceptance(prompt, fence, session_scope)
            .await
    }
}
