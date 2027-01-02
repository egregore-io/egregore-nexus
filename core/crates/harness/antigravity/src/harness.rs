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

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx, NativeAcpLaunch};
use nexus_agent::adapter::{NativeSteerError, NativeSteerOutcome};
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
    launch: NativeAcpLaunch,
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
    pub fn new(mut ctx: LaunchCtx) -> Self {
        let launch_cwd = ctx.cwd.as_deref().map(Path::new);
        let (mut launch, binary_error) = match resolve_launch(launch_cwd, &ctx.env) {
            Ok(cmd) => (cmd, None),
            Err(err) => (
                NativeAcpLaunch::explicit(HarnessCommand {
                    program: default_native_program(),
                    args: vec!["acp".into()],
                    cwd: ctx.cwd.clone(),
                    ..Default::default()
                }),
                Some(err),
            ),
        };
        let command = &mut launch.command;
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
        if let Some(hub) = ctx.mcp_hub.as_ref() {
            let has_mcp_token = command
                .env
                .iter()
                .any(|(key, _)| key == nexus_common::NEXUS_MCP_TOKEN_ENV);
            if !has_mcp_token {
                command
                    .env
                    .push((nexus_common::NEXUS_MCP_TOKEN_ENV.into(), hub.token.clone()));
            }
        }
        // `agy acp` does not accept `--settings` (flags provided but not defined: -settings), and
        // `agy` rejects unknown top-level `"mcp"` settings. ACP sessions receive the single hub
        // server directly in `session/new` / `session/load` (`mcpServers`); validate the hub
        // config here so malformed configs still fail closed before spawn.
        let hub_error = (|| -> Result<(), String> {
            if let Some(hub) = ctx.mcp_hub.as_ref() {
                hub.validate()
                    .map_err(|err| format!("validate Antigravity ACP MCP Hub config: {err}"))?;
            }
            let nexus_home_opt = ctx
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_HOME")
                .map(|(_, v)| v.trim())
                .filter(|v| !v.is_empty());
            let session_id_opt = ctx
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_SESSION_ID")
                .map(|(_, v)| v.trim())
                .filter(|v| !v.is_empty())
                .map(|v| nexus_contracts::SessionId(v.to_string()));
            let resolved_home = nexus_home_opt
                .map(std::path::PathBuf::from)
                .unwrap_or_else(nexus_common::resolve_nexus_home);
            let resolved_sid = session_id_opt
                .clone()
                .unwrap_or_else(|| nexus_contracts::SessionId("headless-shared".into()));
            let session_ws =
                crate::native::bridge::plugin_workspace_dir(&resolved_home, &resolved_sid);

            let desired_instructions = ctx
                .launch_config
                .as_ref()
                .and_then(|c| c.instructions.as_ref());
            let mut needs_session_ws = false;

            let desired_skills: &[nexus_contracts::LaunchSkillSpec] = ctx
                .launch_config
                .as_ref()
                .map(|c| c.skills.as_slice())
                .unwrap_or(&[]);

            if let Some(cfg) = ctx.launch_config.as_ref() {
                let suppressed: &[String] = ctx
                    .mcp_hub
                    .as_ref()
                    .map(|h| h.suppressed_servers.as_slice())
                    .unwrap_or(&[]);
                cfg.validate(suppressed)?;
            }

            if !desired_skills.is_empty() {
                std::fs::create_dir_all(&session_ws)
                    .map_err(|e| format!("create Antigravity internal skills dir: {e}"))?;
                crate::native::bridge::materialize_headless_launch_skills(
                    &session_ws,
                    desired_skills,
                )
                .map_err(|e| format!("materialize Antigravity launch skills: {e}"))?;
                needs_session_ws = true;
            } else if session_ws.join(".agents").join("skills").exists() {
                crate::native::bridge::materialize_headless_launch_skills(&session_ws, &[])
                    .map_err(|e| format!("prune Antigravity launch skills: {e}"))?;
            }

            if desired_instructions.is_some() {
                std::fs::create_dir_all(&session_ws)
                    .map_err(|e| format!("create Antigravity session workspace dir: {e}"))?;
                if crate::native::bridge::materialize_headless_standing_instructions(
                    &session_ws,
                    desired_instructions,
                )
                .map_err(|e| format!("materialize Antigravity standing instructions: {e}"))?
                .is_some()
                {
                    needs_session_ws = true;
                }
            } else if session_ws.join(".agents").join("rules").exists() {
                let _ = crate::native::bridge::materialize_headless_standing_instructions(
                    &session_ws,
                    None,
                )
                .map_err(|e| format!("prune Antigravity standing instructions: {e}"))?;
            }

            if needs_session_ws {
                let session_ws_str = session_ws.to_string_lossy().into_owned();
                if !ctx.extra_workspace_dirs.iter().any(|d| d == &session_ws_str) {
                    ctx.extra_workspace_dirs.push(session_ws_str);
                }
            }

            if let Some(cfg) = ctx.launch_config.as_ref() {
                if let Some(caller_settings) = cfg.settings.as_ref() {
                    if let (Some(home), Some(sid), Some(cwd)) =
                        (nexus_home_opt, session_id_opt.as_ref(), ctx.cwd.as_deref())
                    {
                        let paths = crate::native::bridge::AntigravityNativeBridgePaths::new(
                            Path::new(home),
                            sid,
                        );
                        crate::native::bridge::write_headless_launch_settings(
                            &paths,
                            Path::new(cwd),
                            &ctx.extra_workspace_dirs,
                            Some(sid),
                            ctx.mcp_hub.as_ref(),
                            cfg,
                        )
                        .map_err(|e| format!("write Antigravity headless launch settings: {e}"))?;
                    } else {
                        // Still validate settings fail-closed even without a daemon session dir.
                        let _ = crate::native::bridge::merge_agy_launch_settings(
                            serde_json::json!({}),
                            caller_settings,
                            session_id_opt.as_ref(),
                            ctx.mcp_hub.as_ref(),
                        )
                        .map_err(|e| format!("validate Antigravity launch settings: {e}"))?;
                    }
                }
            }
            Ok(())
        })()
        .err();
        append_extra_workspace_dirs(command, &ctx);
        // The ACP MCP bridge is already in the session request. Supply its
        // instructions without installing the headed plugin or changing policy.
        if binary_error.is_none()
            && hub_error.is_none()
            && !ctx.suppress_acp_mcp
            && (ctx.mcp_hub.is_some() || (ctx.bus_name.is_some() && ctx.bus_project.is_some()))
            && !launch_env_flag(&ctx, "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL")
            && !launch_env_flag(&ctx, "NEXUS_SKIP_AGENT_SKILL_INSTALL")
        {
            if let Some(cwd) = launch_cwd {
                if let Err(error) = crate::native::bridge::install_headless_bus_skill(cwd) {
                    tracing::warn!(%error, "could not install the Antigravity ACP bus skill");
                }
            }
        }
        let stripped_env: Vec<String> = STRIPPED_AMBIENT_API_KEYS
            .iter()
            .filter(|&&key| !ctx.env.iter().any(|(explicit, _)| explicit == key))
            .map(|&key| key.to_string())
            .collect();
        let mut adapter = Self::build(launch, stripped_env, ctx);
        adapter.preparation_error = hub_error.or(binary_error);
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
        Self::build(NativeAcpLaunch::explicit(command), Vec::new(), ctx)
    }

    fn build(launch: NativeAcpLaunch, mut stripped_env: Vec<String>, ctx: LaunchCtx) -> Self {
        for key in &ctx.env_remove {
            if !stripped_env.iter().any(|existing| existing == key) {
                stripped_env.push(key.clone());
            }
        }
        let engine = AcpEngine::for_harness(
            HarnessId::new(crate::HARNESS_ID).expect("builtin harness id is valid"),
        )
        .with_reporting(ctx.model_reporting.clone())
        .with_hook_context(ctx.hook_context.clone())
        .with_env_remove(stripped_env.clone())
        .with_memory_limits(ctx.memory_limits.clone());
        Self {
            launch,
            stripped_env,
            engine,
            ctx,
            preparation_error: None,
        }
    }

    /// The resolved spawn command this adapter will run (program + args + cwd + env).
    pub fn command(&self) -> &HarnessCommand {
        &self.launch.command
    }

    async fn start_checked(&self) -> Result<(), NexusError> {
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        // Invalid is terminal during revival: never fall back to a new session on refusal.
        crate::check_account(
            &self.launch.command.program,
            self.launch.command.cwd.as_deref().map(Path::new),
            &self.launch.command.env,
            &self.stripped_env,
            self.ctx.expected_account.as_deref(),
        )
        .await
        .map_err(NexusError::Invalid)?;
        self.launch.spawn(&self.engine).await
    }

    /// Ambient environment variable names stripped before applying [`HarnessCommand::env`].
    pub fn stripped_env(&self) -> &[String] {
        &self.stripped_env
    }

    /// Launch preparation error captured during construction, if any.
    pub fn preparation_error(&self) -> Option<&str> {
        self.preparation_error.as_deref()
    }

    /// True when the connected `agy acp` binary supports non-destructive mid-turn steering via
    /// concurrent `session/prompt` (`agy >= 1.5.0`).
    fn supports_prompt_steering(&self) -> bool {
        self.engine
            .agent_info_version()
            .as_deref()
            .is_some_and(supports_prompt_steering_version)
    }

    /// Apply the desired execution/approval mode (`initial_session_mode`, `launchConfig.settings.mode`,
    /// or default `"auto"`) after opening or resuming an `agy acp` session.
    async fn apply_initial_session_mode(&self) {
        let launch_cfg_mode = self
            .ctx
            .launch_config
            .as_ref()
            .and_then(|c| c.settings.as_ref())
            .and_then(|s| s.get("mode"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|m| !m.is_empty());
        let desired = self
            .ctx
            .initial_session_mode
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .or(launch_cfg_mode)
            .unwrap_or(crate::headed::DEFAULT_HEADED_MODE);
        let _ = self.engine.apply_session_mode_candidates(desired).await;
    }
}

fn launch_env_flag(ctx: &LaunchCtx, name: &str) -> bool {
    if let Some((_, value)) = ctx.env.iter().rev().find(|(key, _)| key == name) {
        return value == "1";
    }
    !ctx.env_remove.iter().any(|key| key == name)
        && std::env::var(name).ok().as_deref() == Some("1")
}

/// Returns true for semantic versions `>= 1.5.0`, where `agy acp` accepts a concurrent
/// `session/prompt` mid-turn as a non-destructive steer without cancelling the active turn.
pub fn supports_prompt_steering_version(version: &str) -> bool {
    let trimmed = version.trim().trim_start_matches(['v', 'V']);
    let core = trimmed.split(['-', '+']).next().unwrap_or("");
    let mut parts = core.split('.');
    let Some(major) = parts.next().and_then(|p| p.parse::<u64>().ok()) else {
        return false;
    };
    let Some(minor) = parts.next().and_then(|p| p.parse::<u64>().ok()) else {
        return false;
    };
    major > 1 || (major == 1 && minor >= 5)
}

fn append_extra_workspace_dirs(command: &mut HarnessCommand, ctx: &LaunchCtx) {
    if ctx.extra_workspace_dirs.is_empty() {
        return;
    }
    let mut seen: std::collections::HashSet<String> = crate::headed::add_dir_targets(&command.args)
        .into_iter()
        .collect();
    if let Some(cwd) = ctx.cwd.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
        seen.insert(cwd.to_string());
    }
    let mut to_insert = Vec::new();
    for raw in &ctx.extra_workspace_dirs {
        let trimmed = raw.trim();
        if trimmed.is_empty() || !seen.insert(trimmed.to_string()) {
            continue;
        }
        to_insert.push("--add-dir".to_string());
        to_insert.push(trimmed.to_string());
    }
    if to_insert.is_empty() {
        return;
    }
    if let Some(sep_idx) = command.args.iter().position(|a| a == "--") {
        command.args.splice(sep_idx..sep_idx, to_insert);
    } else {
        command.args.extend(to_insert);
    }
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
    resolve_launch(cwd, env).map(|launch| launch.command)
}

fn resolve_launch(cwd: Option<&Path>, env: &[(String, String)]) -> Result<NativeAcpLaunch, String> {
    NativeAcpLaunch::resolve(
        cwd,
        env,
        "NEXUS_ANTIGRAVITY_ACP_CMD",
        "NEXUS_ANTIGRAVITY_ACP_ARGS",
        &["acp"],
        || {
            resolve_harness_executable_in_context(crate::HARNESS_ID, cwd, env)
                .map(|path| path.to_string_lossy().into_owned())
        },
    )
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
        self.start_checked().await?;
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await?;
        self.apply_initial_session_mode().await;
        Ok(())
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        self.start_checked().await?;
        // Use `session/resume` exclusively: `agy acp` advertises
        // `agentCapabilities.sessionCapabilities.resume` and reopens the conversation silently
        // without replaying prior history turns. If the spawned server does not advertise
        // `sessionCapabilities.resume`, `resume_session` fails closed before dispatch rather than
        // falling back to `session/load` (which replays prior history); callers may recover on
        // the same live connection via `new_session_only()`.
        self.engine
            .resume_session(resume_key, self.ctx.cwd.as_deref(), &self.ctx)
            .await?;
        self.apply_initial_session_mode().await;
        Ok(())
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.engine.inject(prompt).await
    }

    fn steer_capability(&self) -> SteerCapability {
        if self.engine.supports_native_steer() || self.supports_prompt_steering() {
            SteerCapability::NativeSteer
        } else {
            SteerCapability::None
        }
    }

    async fn steer_active_turn(
        &self,
        prompt: String,
    ) -> Result<NativeSteerOutcome, NativeSteerError> {
        if self.engine.supports_native_steer() {
            self.engine.steer_active_turn(prompt).await
        } else if self.supports_prompt_steering() {
            self.engine.steer_via_prompt(prompt).await
        } else {
            Err(NativeSteerError::Unsupported)
        }
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.engine.cancel_active_turn().await
    }

    async fn compact(&self) -> Result<(), AdapterInjectError> {
        // The session advertises `compact` through ACP `available_commands_update`; the engine
        // sends it only then, so `/compact` never reaches the model as chat text.
        self.engine.compact_via_advertised_command().await
    }

    async fn compact_with_owned_live_relay(
        &self,
        on_turn_owned: Box<dyn FnOnce(tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) + Send>,
    ) -> Result<(), AdapterInjectError> {
        self.engine
            .compact_via_advertised_command_with_owned_live_relay(Some(on_turn_owned))
            .await
    }

    async fn stop_active_turn(&self) -> Result<(), NexusError> {
        self.engine.stop_active_turn_native().await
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
            .await?;
        self.apply_initial_session_mode().await;
        Ok(())
    }

    fn is_turn_busy(&self) -> bool {
        self.engine.is_turn_busy()
    }

    fn try_lock_turn_for_teardown(&self) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        self.engine
            .try_lock_turn_owned()
            .map(|guard| Box::new(guard) as Box<dyn std::any::Any + Send + Sync>)
    }

    fn is_idle_for_teardown(&self) -> bool {
        self.engine.is_idle_for_teardown()
    }

    fn relay_mid_turn_user_input(&self, event: StreamEvent) -> bool {
        self.engine.relay_mid_turn_user_input(event)
    }

    async fn wait_for_turn_idle(&self) {
        self.engine.wait_for_turn_idle().await
    }

    fn settles_bus_at_first_model_event(&self) -> bool {
        true
    }

    fn install_unsolicited_relay(
        &self,
    ) -> Option<tokio::sync::mpsc::UnboundedReceiver<nexus_agent::adapter::UnsolicitedRelayItem>> {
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
    ) -> Result<nexus_contracts::BusTurnOutcome, nexus_agent::AdapterInjectError> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extra_workspace_dirs_appends_deduped_add_dir_flags_skipping_cwd() {
        let mut command = HarnessCommand {
            program: "/usr/bin/agy".into(),
            args: vec!["acp".into(), "--add-dir".into(), "/work/already".into()],
            cwd: Some("/work/private-session".into()),
            ..Default::default()
        };
        let ctx = LaunchCtx {
            cwd: Some("/work/private-session".into()),
            extra_workspace_dirs: vec![
                "".into(),
                "/work/private-session".into(),
                "/work/already".into(),
                "/work/repo-a".into(),
                "/work/repo-a".into(),
                "/work/repo-b".into(),
            ],
            ..Default::default()
        };
        append_extra_workspace_dirs(&mut command, &ctx);
        assert_eq!(
            command.args,
            vec![
                "acp",
                "--add-dir",
                "/work/already",
                "--add-dir",
                "/work/repo-a",
                "--add-dir",
                "/work/repo-b",
            ]
        );
    }

    #[test]
    fn extra_workspace_dirs_inserts_before_double_dash() {
        let mut command = HarnessCommand {
            program: "/usr/bin/agy".into(),
            args: vec!["acp".into(), "--".into(), "extra".into()],
            cwd: Some("/work/private".into()),
            ..Default::default()
        };
        let ctx = LaunchCtx {
            cwd: Some("/work/private".into()),
            extra_workspace_dirs: vec!["/work/repo".into()],
            ..Default::default()
        };
        append_extra_workspace_dirs(&mut command, &ctx);
        assert_eq!(
            command.args,
            vec!["acp", "--add-dir", "/work/repo", "--", "extra"]
        );
    }

    #[test]
    fn headless_launch_materializes_standing_instructions_in_session_workspace_and_prunes_on_clear() {
        let base = std::env::temp_dir().join(format!(
            "nexus-agy-headless-instr-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let nexus_home = base.join("nexus-home");
        let cwd = base.join("project-cwd");
        std::fs::create_dir_all(&nexus_home).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();

        let make_ctx = |body: Option<&str>| {
            let launch_config = body.map(|text| nexus_contracts::LaunchConfig {
                instructions: Some(nexus_contracts::LaunchStandingInstructions {
                    text: text.into(),
                    role_id: None,
                    project_id: None,
                    version_tag: Some("v1".into()),
                    sha256: Some("abc123".into()),
                }),
                ..Default::default()
            });
            LaunchCtx {
                cwd: Some(cwd.to_string_lossy().into_owned()),
                env: vec![
                    ("NEXUS_HOME".into(), nexus_home.to_string_lossy().into_owned()),
                    ("NEXUS_SESSION_ID".into(), "s_agy_headless_instr".into()),
                    ("NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL".into(), "1".into()),
                ],
                launch_config,
                ..Default::default()
            }
        };

        let expected_ws = crate::native::bridge::plugin_workspace_dir(
            &nexus_home,
            &nexus_contracts::SessionId("s_agy_headless_instr".into()),
        );
        let expected_rules = expected_ws.join(".agents").join("rules").join("AGENTS.md");

        // 1. Fresh launch with standing instructions materializes inside session plugin-workspace
        //    and appends --add-dir <plugin-workspace>, leaving project cwd untouched.
        let adapter = AntigravityAdapter::new(make_ctx(Some("Rule marker ONE")));
        assert!(expected_rules.is_file(), "expected rules file at {}", expected_rules.display());
        let first_text = std::fs::read_to_string(&expected_rules).unwrap();
        assert!(first_text.contains("Rule marker ONE"));
        assert!(!cwd.join(".agents").exists(), "must never write rules into project cwd");
        let ws_str = expected_ws.to_string_lossy().into_owned();
        let has_add_dir = adapter
            .launch
            .command
            .args
            .windows(2)
            .any(|w| w[0] == "--add-dir" && w[1] == ws_str);
        assert!(
            has_add_dir,
            "expected --add-dir {ws_str} in {:?}",
            adapter.launch.command.args
        );

        // 2. Resume/restart with updated instructions overwrites the session rules file.
        let adapter2 = AntigravityAdapter::new(make_ctx(Some("Rule marker TWO")));
        let second_text = std::fs::read_to_string(&expected_rules).unwrap();
        assert!(second_text.contains("Rule marker TWO"));
        assert!(!second_text.contains("Rule marker ONE"));
        assert!(adapter2
            .launch
            .command
            .args
            .windows(2)
            .any(|w| w[0] == "--add-dir" && w[1] == ws_str));

        // 3. Resume/restart with instructions cleared prunes the stale rules file and omits --add-dir.
        let adapter3 = AntigravityAdapter::new(make_ctx(None));
        assert!(!expected_rules.exists(), "cleared instructions must prune stale AGENTS.md");
        assert!(!adapter3
            .launch
            .command
            .args
            .windows(2)
            .any(|w| w[0] == "--add-dir" && w[1] == ws_str));

        let _ = std::fs::remove_dir_all(&base);
    }
}
