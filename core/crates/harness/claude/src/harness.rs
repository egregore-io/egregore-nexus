//! The Claude harness adapter (backend spec §5).
//!
//! Claude Code speaks ACP through the user's installed Claude Code ACP bridge
//! (`claude-agent-acp`, from `@agentclientprotocol/claude-agent-acp`), spawned as a subprocess
//! over stdio — the transport AionCore drives for the `claude` backend. We `initialize`, open a
//! session with `session/new` (Claude resumes via `session/load` when the bridge advertises it),
//! inject each turn as one `session/prompt`, and relay the `session/update` `AgentMessageChunk`s
//! back as [`StreamEvent`]s. All real-protocol work lives in [`AcpEngine`], so Claude and Codex
//! talk an identical ACP shape on the bus.
//!
//! Claude Code's own CLI also exposes a **stream-json** mode
//! (`claude --print --input-format stream-json --output-format stream-json`); that is the
//! documented fallback (see `RUN.md`) for environments without the ACP bridge, but the ACP
//! bridge is the canonical path here.
//!
//! The real-binary spawn ([`ClaudeAdapter::new`] / [`crate::register`]) resolves the
//! user's installed Claude ACP bridge and points it at the user's installed host `claude`
//! executable via `CLAUDE_CODE_EXECUTABLE` (checking a minimum version only when declared in the
//! adapter's package metadata). [`ClaudeAdapter::with_command`] lets the hermetic
//! tests drive the same `open -> inject -> stream` path against the fake ACP
//! harness without a real Claude installation.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::AsyncReadExt;

use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SteerCapability};

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_agent::{Adapter, AdapterInjectError, StreamEvent};
use nexus_harness_core::{
    first_non_empty_env_in_context, native_npm_runner,
    resolve_acp_cmd_override, resolve_executable_in_context, resolve_harness_executable_in_context,
    NativeProcessPlatform,
};

/// Default user-installed Claude Code ACP bridge binary name resolved from `PATH`.
pub const CLAUDE_ACP_ADAPTER_BINARY: &str = "claude-agent-acp";

/// Primary Nexus environment override for selecting a specific host `claude` binary.
pub const NEXUS_CLAUDE_BIN_ENV: &str = "NEXUS_CLAUDE_BIN";

/// Environment variable honored by `@agentclientprotocol/claude-agent-acp` (`claudeCliPath` /
/// `pathToClaudeCodeExecutable`) to select the host-installed `claude` CLI instead of any older
/// bundled SDK binary.
pub const CLAUDE_CODE_EXECUTABLE_ENV: &str = "CLAUDE_CODE_EXECUTABLE";

/// Maximum wall-clock wait for `<claude> --version` preflight before failing closed.
pub const DEFAULT_CLAUDE_VERSION_CHECK_TIMEOUT: Duration = Duration::from_secs(5);

const MAX_VERSION_OUTPUT_BYTES: u64 = 64 * 1024;
const MAX_PACKAGE_JSON_BYTES: u64 = 1024 * 1024;
const MAX_PACKAGE_JSON_ANCESTOR_LEVELS: usize = 3;
const MAX_CMD_SHIM_BYTES: u64 = 64 * 1024;

/// Claude (ACP bridge) adapter. Owns the resolved spawn command and the live ACP engine.
pub struct ClaudeAdapter {
    command: HarnessCommand,
    engine: AcpEngine,
    ctx: LaunchCtx,
    preparation_error: Option<String>,
    adapter_resolution_error: Option<String>,
    resolve_installed_claude: bool,
}

impl ClaudeAdapter {
    /// Configured model evidence from the adapter's ACP metadata surface. This does not
    /// advertise per-turn/response model selection. Usage follows the ACP producer's
    /// explicit scope; context and account sources are independent capabilities.
    pub fn model_reporting_profile() -> nexus_agent::adapter::AdapterModelReportingProfile {
        use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
        use nexus_contracts::{
            ModelEvidenceCapability, ModelObservationSource, ModelReportBackend,
        };
        let source = ModelObservationSource::new("claude.acp.config_options").unwrap();
        AdapterModelReportingProfile::new(
            ModelReportBackend::new("claude.acp").unwrap(),
            ModelEvidenceCapability::Supported,
            ModelEvidenceCapability::Unverified,
            ModelEvidenceCapability::Unverified,
            AcpModelMetadataDialect::ConfigOptions { source },
        )
        .expect("builtin ACP reporting profile is valid")
        .with_telemetry({
            use nexus_agent::adapter::{
                AcpPromptUsageScope, AdapterTelemetryCapability, AdapterTelemetryReportingProfile,
            };
            AdapterTelemetryReportingProfile::new(
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(ModelObservationSource::new("claude.acp.prompt.usage").unwrap()),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(ModelObservationSource::new("claude.acp.usage_update").unwrap()),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(ModelObservationSource::new("claude.acp.rate_limit.selected").unwrap()),
                )
                .unwrap(),
            )
            .with_prompt_usage(AcpPromptUsageScope::LastPrompt)
            .expect("builtin ACP usage semantics have a captured source")
            .with_context_usage(
                nexus_agent::adapter::AcpContextUsageBasis::ClaudeAssistantOrCompactionProxy,
            )
            .expect("builtin ACP context semantics have a captured source")
            .with_quota_dialect(nexus_agent::adapter::AcpQuotaDialect::ClaudeSelectedRateLimit)
            .expect("builtin Claude account extension has a captured source")
        })
    }

    /// Construct a Claude adapter that will spawn the **real** Claude Code ACP bridge for the
    /// given working directory. The exact invocation is [`claude_command_in_context`] (overridable
    /// via env). Every `ClaudeAdapter::new` open/resume — including custom `NEXUS_CLAUDE_ACP_CMD`
    /// overrides — resolves the host `claude` CLI in the launch context (`cwd` + `env`) and
    /// injects its canonical path via `CLAUDE_CODE_EXECUTABLE`. If the resolved adapter's
    /// `package.json` declares a minimum Claude Code version, Nexus verifies the installed CLI
    /// against that declared requirement before launch; otherwise the installed `claude` is used
    /// as-is.
    /// Bootstrap augmentation of `session_meta.claudeCode.options.settings` accepts inline
    /// objects only, not the upstream SDK's settings-file path form. Provider-managed settings
    /// files remain in their normal layers, without copying their hooks into the overlay.
    pub fn new(mut ctx: LaunchCtx) -> Self {
        // Install shared Nexus bootstrap files in Nexus internal storage (never into `ctx.cwd`),
        // even when `ctx.cwd` is `None`.
        crate::skill::install(ctx.cwd.as_deref().unwrap_or(""));
        let preparation_error = (|| -> Result<(), String> {
            if let Some(hub) = ctx.mcp_hub.as_ref() {
                hub.validate()?;
            }
            let suppressed: Vec<String> = ctx
                .mcp_hub
                .as_ref()
                .map(|h| h.suppressed_servers.clone())
                .unwrap_or_default();
            if let Some(cfg) = ctx.launch_config.as_ref() {
                if ctx.mcp_hub.is_some() {
                    // Grants Slice 2b: valid `launch_config.mcp_servers` are adopted into the Hub
                    // and never forwarded directly to Claude; validate schema + reserved names
                    // without rejecting adopted entries listed in `suppressed_servers`.
                    cfg.validate(&[])?;
                } else {
                    cfg.validate(&suppressed)?;
                }
            }
            add_launch_settings(&mut ctx)?;
            if let Some(shared_dir) = crate::skill::ensure_shared_bus_skill_dir() {
                let shared_str = shared_dir.to_string_lossy().into_owned();
                let options = ensure_claude_options(&mut ctx)?;
                let dirs = options
                    .entry("additionalDirectories")
                    .or_insert_with(|| serde_json::json!([]))
                    .as_array_mut()
                    .ok_or("Claude launch additionalDirectories must be an array")?;
                if !dirs.iter().any(|v| v.as_str() == Some(shared_str.as_str())) {
                    dirs.push(serde_json::Value::String(shared_str));
                }
            }
            // Claude can keep a dead HTTP connection after the Hub restarts.
            ctx.prefer_hub_proxy = true;
            if let Some(hub) = ctx.mcp_hub.clone() {
                let options = ensure_claude_options(&mut ctx)?;
                if matches!(options.get("settings"), Some(serde_json::Value::Null)) {
                    options.remove("settings");
                }
                let settings = options
                    .entry("settings")
                    .or_insert_with(|| serde_json::json!({}))
                    .as_object_mut()
                    .ok_or("Claude launch settings must be an object")?;
                crate::headed::apply_mcp_hub_settings(settings, &hub)?;
            }
            if let Some(cfg) = ctx.launch_config.clone() {
                if let Some(caller_settings) = cfg.settings.as_ref() {
                    let options = ensure_claude_options(&mut ctx)?;
                    if matches!(options.get("settings"), Some(serde_json::Value::Null)) {
                        options.remove("settings");
                    }
                    let existing_nexus = match options.remove("settings") {
                        Some(serde_json::Value::Object(map)) => map,
                        Some(_) => return Err("Claude launch settings must be an object".into()),
                        None => serde_json::Map::new(),
                    };
                    let mut merged =
                        crate::native::bridge::sanitize_caller_claude_settings(caller_settings);
                    nexus_contracts::deep_merge_json_overlay(&mut merged, existing_nexus);
                    options.insert("settings".into(), serde_json::Value::Object(merged));
                }
                if let Some(instr) = cfg.instructions.as_ref() {
                    let block = nexus_common::format_standing_instructions_block(instr);
                    let options = ensure_claude_options(&mut ctx)?;
                    let merged_sp = match options.get("systemPrompt") {
                        Some(serde_json::Value::Object(obj)) => {
                            let mut next = obj.clone();
                            let combined = match next.get("append").and_then(|v| v.as_str()) {
                                Some(existing) if !existing.trim().is_empty() => {
                                    format!("{}\n\n{}", existing.trim(), block)
                                }
                                _ => block,
                            };
                            next.insert("append".into(), serde_json::Value::String(combined));
                            serde_json::Value::Object(next)
                        }
                        Some(serde_json::Value::String(existing)) if !existing.trim().is_empty() => {
                            serde_json::Value::String(format!("{}\n\n{}", existing.trim(), block))
                        }
                        _ => serde_json::json!({
                            "type": "preset",
                            "preset": "claude_code",
                            "append": block,
                        }),
                    };
                    options.insert("systemPrompt".into(), merged_sp);
                }
                let bridge_paths = ctx
                    .env
                    .iter()
                    .rev()
                    .find(|(k, _)| k == "NEXUS_HOME")
                    .zip(
                        ctx.env
                            .iter()
                            .rev()
                            .find(|(k, _)| k == "NEXUS_SESSION_ID"),
                    )
                    .filter(|((_, home), (_, sid))| !home.trim().is_empty() && !sid.trim().is_empty())
                    .map(|((_, home), (_, sid))| {
                        crate::native::bridge::ClaudeNativeBridgePaths::new(
                            Path::new(home),
                            &nexus_contracts::SessionId(sid.clone()),
                        )
                    })
                    .or_else(|| {
                        ctx.cwd.as_deref().map(|cwd| {
                            crate::native::bridge::ClaudeNativeBridgePaths::from_bridge_dir(
                                Path::new(cwd).join(".nexus").join("claude-launch-bridge"),
                            )
                        })
                    });
                if let Some(paths) = bridge_paths {
                    if let Some(plugin_dir) =
                        crate::native::bridge::materialize_launch_skills_plugin(&paths, &cfg.skills)
                            .map_err(|e| format!("materialize Claude launch skills: {e}"))?
                    {
                        let options = ensure_claude_options(&mut ctx)?;
                        let plugins = options
                            .entry("plugins")
                            .or_insert_with(|| serde_json::json!([]))
                            .as_array_mut()
                            .ok_or("Claude launch options.plugins must be an array")?;
                        let plugin_path = plugin_dir.to_string_lossy().into_owned();
                        if !plugins
                            .iter()
                            .any(|p| p.get("path").and_then(|v| v.as_str()) == Some(plugin_path.as_str()))
                        {
                            plugins.push(serde_json::json!({
                                "type": "local",
                                "path": plugin_path,
                            }));
                        }
                    }
                }
            } else if let Some(paths) = ctx
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_HOME")
                .zip(
                    ctx.env
                        .iter()
                        .rev()
                        .find(|(k, _)| k == "NEXUS_SESSION_ID"),
                )
                .filter(|((_, home), (_, sid))| !home.trim().is_empty() && !sid.trim().is_empty())
                .map(|((_, home), (_, sid))| {
                    crate::native::bridge::ClaudeNativeBridgePaths::new(
                        Path::new(home),
                        &nexus_contracts::SessionId(sid.clone()),
                    )
                })
            {
                if paths.bridge_dir.join("launch-skills-plugin").exists() {
                    let _ = crate::native::bridge::materialize_launch_skills_plugin(&paths, &[])
                        .map_err(|e| format!("prune Claude launch skills: {e}"))?;
                }
            }
            Ok(())
        })()
        .err();
        let launch_cwd = ctx.cwd.as_deref().map(Path::new);
        let (mut command, adapter_resolution_error) =
            match claude_command_in_context(launch_cwd, &ctx.env) {
                Ok(cmd) => (cmd, None),
                Err(err) => (
                    HarnessCommand {
                        program: default_claude_acp_program(),
                        args: Vec::new(),
                        cwd: ctx.cwd.clone(),
                        ..Default::default()
                    },
                    Some(err.to_string()),
                ),
            };
        command.env = ctx.env.clone();
        if let Ok(executable) =
            resolve_claude_code_executable_in_context(launch_cwd, &command.env)
        {
            // On Windows, Node 24's child_process.spawn without shell:true rejects `.cmd` shims
            // with EINVAL. Unwrap npm `claude.cmd` to its target JS entry when present so
            // `@anthropic-ai/claude-agent-sdk` receives a spawnable `.js`/`.exe` path.
            let sdk_executable = if cfg!(windows)
                && nexus_harness_core::is_windows_batch_shim(&executable)
            {
                nexus_harness_core::unwrap_npm_cmd_shim_target(&executable).unwrap_or(executable)
            } else {
                executable
            };
            set_env_var(
                &mut command.env,
                CLAUDE_CODE_EXECUTABLE_ENV,
                sdk_executable.to_string_lossy().into_owned(),
            );
        }
        let mut adapter = Self::with_command_and_context(command, ctx);
        adapter.preparation_error = preparation_error;
        adapter.adapter_resolution_error = adapter_resolution_error;
        adapter.resolve_installed_claude = true;
        adapter
    }

    /// Construct a Claude adapter over an explicit [`HarnessCommand`] (the hermetic tests point
    /// this at the fake ACP harness). The protocol path is identical to [`ClaudeAdapter::new`].
    pub fn with_command(command: HarnessCommand) -> Self {
        let ctx = LaunchCtx {
            cwd: command.cwd.clone(),
            ..Default::default()
        };
        Self::with_command_and_context(command, ctx)
    }

    /// Construct over an explicit command with an already-captured launch context.
    /// The command is used verbatim; launch bootstrap/config preparation stays in `new`.
    /// Reporting is seeded before initialize through the same assembly as normal launches.
    pub fn with_command_and_context(command: HarnessCommand, ctx: LaunchCtx) -> Self {
        Self {
            command,
            engine: AcpEngine::for_harness(
                HarnessId::new("claude").expect("builtin harness id is valid"),
            )
            .with_reporting(ctx.model_reporting.clone())
            .with_hook_context(ctx.hook_context.clone())
            .with_native_authentication_policy(ctx.native_authentication)
            .with_env_remove(ctx.env_remove.clone())
            .with_memory_limits(ctx.memory_limits.clone()),
            ctx,
            preparation_error: None,
            adapter_resolution_error: None,
            resolve_installed_claude: false,
        }
    }

    async fn prepared_spawn_command(&self) -> Result<HarnessCommand, NexusError> {
        if let Some(error) = &self.adapter_resolution_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        let mut command = self.command.clone();
        let launch_cwd = command.cwd.as_deref().map(Path::new);
        if self.resolve_installed_claude {
            let executable = resolve_claude_code_executable_in_context(launch_cwd, &command.env)?;
            if nexus_common::acp_bundle::selected("claude", &command.args)
                .map_err(NexusError::Adapter)?
            {
                let probe = self.engine.cli_probe(&executable.to_string_lossy(), &command);
                nexus_common::acp_bundle::check_native("claude", probe)
                    .await
                    .map_err(NexusError::Adapter)?;
            } else if let Some(declared_min) =
                command_declared_min_claude_version(&command, launch_cwd, &command.env)
            {
                if parse_min_semver_requirement(&declared_min).is_some() {
                    let version = verify_claude_code_executable_in_context(
                        &executable,
                        Some(&declared_min),
                        launch_cwd,
                        &command.env,
                        DEFAULT_CLAUDE_VERSION_CHECK_TIMEOUT,
                    )
                    .await?;
                    tracing::info!(
                        target: "nexus_harness_claude::acp",
                        executable = %executable.display(),
                        version = format_args!("{}.{}.{}", version.0, version.1, version.2),
                        adapter_requirement = %declared_min,
                        "verified host Claude Code executable against adapter requirement"
                    );
                }
            } else {
                tracing::debug!(
                    target: "nexus_harness_claude::acp",
                    executable = %executable.display(),
                    "using installed host Claude Code executable without adapter-declared minimum version"
                );
            }
            set_env_var(
                &mut command.env,
                CLAUDE_CODE_EXECUTABLE_ENV,
                executable.to_string_lossy().into_owned(),
            );
        }
        Ok(command)
    }

    /// The resolved spawn command this adapter will run (program + args + cwd).
    pub fn command(&self) -> &HarnessCommand {
        &self.command
    }

    /// Launch metadata attached to ACP `session/new` and `session/load` requests.
    pub fn session_meta(&self) -> Option<&serde_json::Map<String, serde_json::Value>> {
        self.ctx.session_meta.as_ref()
    }

    /// Captured launch context for this adapter.
    pub fn launch_ctx(&self) -> &LaunchCtx {
        &self.ctx
    }
}

fn ensure_claude_options(
    ctx: &mut LaunchCtx,
) -> Result<&mut serde_json::Map<String, serde_json::Value>, String> {
    let meta = ctx.session_meta.get_or_insert_with(Default::default);
    let claude = meta
        .entry("claudeCode")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or("Claude launch metadata must be an object")?;
    claude
        .entry("options")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or_else(|| "Claude launch options must be an object".to_owned())
}

fn add_launch_settings(ctx: &mut LaunchCtx) -> Result<(), String> {
    let Some(additions) = crate::skill::launch_settings() else {
        return Ok(());
    };
    let raw = ctx
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == "CLAUDE_MODEL_CONFIG")
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("CLAUDE_MODEL_CONFIG").ok());
    let model_config: serde_json::Value = match raw.filter(|value| !value.is_empty()) {
        Some(value) => {
            serde_json::from_str(&value).map_err(|_| "invalid CLAUDE_MODEL_CONFIG JSON")?
        }
        None => serde_json::json!({}),
    };
    let models = model_config
        .as_object()
        .ok_or("CLAUDE_MODEL_CONFIG must be an object")?;
    let options = ensure_claude_options(ctx)?;
    // The bridge ignores its model-config fallback when settings are supplied.
    // Preserve that fallback unless the caller already owns an explicit settings overlay.
    if !options.contains_key("settings") {
        let fallback: serde_json::Map<String, serde_json::Value> = models
            .iter()
            .filter(|(key, _)| matches!(key.as_str(), "modelOverrides" | "availableModels"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        options.insert("settings".into(), fallback.into());
    }
    let settings = options
        .get_mut("settings")
        .unwrap()
        .as_object_mut()
        .ok_or("Claude launch settings must be an object")?;
    let hooks = settings
        .entry("hooks")
        .or_insert_with(|| serde_json::json!({}))
        .as_object_mut()
        .ok_or("Claude launch hooks must be an object")?;
    let starts = hooks
        .entry("SessionStart")
        .or_insert_with(|| serde_json::json!([]))
        .as_array_mut()
        .ok_or("Claude launch SessionStart hooks must be an array")?;
    starts.extend(
        additions["hooks"]["SessionStart"]
            .as_array()
            .unwrap()
            .iter()
            .cloned(),
    );
    Ok(())
}

fn default_claude_acp_program() -> String {
    match NativeProcessPlatform::current() {
        NativeProcessPlatform::Unix => CLAUDE_ACP_ADAPTER_BINARY.to_string(),
        NativeProcessPlatform::Windows => format!("{CLAUDE_ACP_ADAPTER_BINARY}.cmd"),
    }
}

/// Resolve the exact subprocess to put **Claude Code** into ACP mode in the intended launch
/// context (`cwd` + `env`).
///
/// Resolution order:
/// 1. Explicit non-empty `NEXUS_CLAUDE_ACP_CMD` (+ optional whitespace-split
///    `NEXUS_CLAUDE_ACP_ARGS`). Empty or whitespace-only values are ignored as unset.
/// 2. Explicit opt-in non-empty `NEXUS_CLAUDE_ACP_PACKAGE`, launched via `npx -y <package>`.
/// 3. User-installed `claude-agent-acp` resolved from launch-context `PATH`.
/// 4. Version-matched runtime bridge, or a clear error if not packaged.
pub fn claude_command_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<HarnessCommand, NexusError> {
    let cwd_string = cwd.map(|p| p.to_string_lossy().into_owned());
    if let Some((program, args)) =
        resolve_acp_cmd_override("NEXUS_CLAUDE_ACP_CMD", "NEXUS_CLAUDE_ACP_ARGS", &[], env)
    {
        return Ok(HarnessCommand {
            program,
            args,
            cwd: cwd_string,
            ..Default::default()
        });
    }
    if let Some((_, package)) = first_non_empty_env_in_context(env, &["NEXUS_CLAUDE_ACP_PACKAGE"]) {
        return Ok(HarnessCommand {
            program: native_npm_runner(NativeProcessPlatform::current()).into(),
            args: vec!["-y".into(), package],
            cwd: cwd_string,
            ..Default::default()
        });
    }
    HarnessCommand::external_bridge("claude", CLAUDE_ACP_ADAPTER_BINARY, cwd, env)
        .map_err(NexusError::Adapter)
}

/// Resolve the exact subprocess to put **Claude Code** into ACP mode using the current process
/// environment.
///
/// Prefers `NEXUS_CLAUDE_ACP_CMD`, then explicit opt-in `NEXUS_CLAUDE_ACP_PACKAGE`, then the
/// user-installed `claude-agent-acp` on `PATH`, then the packaged adapter. Only
/// this preview helper uses the bare program name if resolution fails.
pub fn claude_command(cwd: Option<String>) -> HarnessCommand {
    claude_command_in_context(cwd.as_deref().map(Path::new), &[]).unwrap_or_else(|_| {
        HarnessCommand {
            program: default_claude_acp_program(),
            args: Vec::new(),
            cwd,
            ..Default::default()
        }
    })
}

fn set_env_var(env: &mut Vec<(String, String)>, key: &str, value: String) {
    env.retain(|(existing, _)| existing != key);
    env.push((key.to_string(), value));
}

/// Parse the numeric `(major, minor, patch)` version core from `claude --version` output
/// (e.g. `"2.1.334 (Claude Code)"`, `"v2.1.290"`, or `"v2.2.0-beta.1"`).
///
/// Prerelease/build suffixes after `-` or `+` are stripped intentionally so minimum-version
/// gating compares the numeric core (e.g. `2.2.0-beta.1` satisfies `>= 2.1.290`).
pub fn parse_claude_code_version(output: &str) -> Option<(u64, u64, u64)> {
    for raw_token in output.split_whitespace() {
        let token = raw_token
            .trim_matches(|ch: char| matches!(ch, ',' | ';' | '(' | ')' | '[' | ']'))
            .trim_start_matches(['v', 'V']);
        let core = token
            .split_once(['-', '+'])
            .map(|(head, _)| head)
            .unwrap_or(token);
        let mut parts = core.split('.');
        let (Some(maj), Some(min), Some(pat), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if [maj, min, pat]
            .iter()
            .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        {
            if let (Ok(major), Ok(minor), Ok(patch)) =
                (maj.parse::<u64>(), min.parse::<u64>(), pat.parse::<u64>())
            {
                return Some((major, minor, patch));
            }
        }
    }
    None
}

fn parse_semver_lower_bound(raw: &str, strict_gt: bool) -> Option<(u64, u64, u64)> {
    let trimmed = raw
        .trim()
        .trim_end_matches(',')
        .trim_start_matches(['v', 'V']);
    if trimmed.is_empty() {
        return None;
    }
    let core = trimmed
        .split_once(['-', '+'])
        .map(|(head, _)| head)
        .unwrap_or(trimmed);
    let parts: Vec<&str> = core.split('.').collect();
    if parts.is_empty() || parts.len() > 3 {
        return None;
    }

    let parse_component = |s: &str| -> Option<Option<u64>> {
        if matches!(s, "*" | "x" | "X") {
            Some(None)
        } else if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
            s.parse::<u64>().ok().map(Some)
        } else {
            None
        }
    };

    let major = parse_component(parts[0])??;
    let minor = if parts.len() >= 2 {
        parse_component(parts[1])?
    } else {
        None
    };
    let patch = if parts.len() == 3 {
        parse_component(parts[2])?
    } else {
        None
    };

    if minor.is_none() && patch.is_some() {
        return None;
    }

    let min_ver = match (minor, patch) {
        (Some(min), Some(pat)) => {
            if strict_gt {
                (major, min, pat.saturating_add(1))
            } else {
                (major, min, pat)
            }
        }
        (Some(min), None) => {
            if strict_gt {
                (major, min.saturating_add(1), 0)
            } else {
                (major, min, 0)
            }
        }
        (None, None) => {
            if strict_gt {
                (major.saturating_add(1), 0, 0)
            } else {
                (major, 0, 0)
            }
        }
        (None, Some(_)) => return None,
    };
    Some(min_ver)
}

fn parse_and_branch_min(branch: &str) -> Option<(u64, u64, u64)> {
    let trimmed = branch.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some((left, right)) = trimmed.split_once(" - ") {
        if !right.trim().is_empty() {
            return parse_semver_lower_bound(left, false);
        }
    }

    let tokens: Vec<&str> = trimmed
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|t| !t.is_empty())
        .collect();
    let mut best_min: Option<(u64, u64, u64)> = None;
    let mut i = 0;
    while i < tokens.len() {
        let token = tokens[i];
        let (op, ver_str) = if matches!(token, ">=" | ">" | "<=" | "<" | "^" | "~" | "=") {
            i += 1;
            if i >= tokens.len() {
                break;
            }
            (token, tokens[i])
        } else if let Some(rest) = token.strip_prefix(">=") {
            (">=", rest)
        } else if let Some(rest) = token.strip_prefix("<=") {
            ("<=", rest)
        } else if let Some(rest) = token.strip_prefix('>') {
            (">", rest)
        } else if let Some(rest) = token.strip_prefix('<') {
            ("<", rest)
        } else if let Some(rest) = token.strip_prefix('^') {
            ("^", rest)
        } else if let Some(rest) = token.strip_prefix('~') {
            ("~", rest)
        } else if let Some(rest) = token.strip_prefix('=') {
            ("=", rest)
        } else {
            ("", token)
        };
        i += 1;

        match op {
            "<" | "<=" => {}
            ">" => {
                if let Some(v) = parse_semver_lower_bound(ver_str, true) {
                    best_min = Some(best_min.map_or(v, |cur| cur.max(v)));
                }
            }
            ">=" | "^" | "~" | "=" | "" => {
                if let Some(v) = parse_semver_lower_bound(ver_str, false) {
                    best_min = Some(best_min.map_or(v, |cur| cur.max(v)));
                }
            }
            _ => {}
        }
    }
    best_min
}

/// Parse the minimum `(major, minor, patch)` version required by an npm/semver requirement string
/// declared in an adapter's `package.json` (e.g. `">=2.1.290"`, `"^2.1.290"`, `"~2.1.290"`,
/// `">=2.1.290 <3.0.0"`, or `"^2.1.290 || ^3.0.0"`).
///
/// Returns `None` when the requirement imposes no numeric lower bound (such as `"*"`, `"latest"`,
/// or an upper-bound-only range like `"<3.0.0"`).
pub fn parse_min_semver_requirement(requirement: &str) -> Option<(u64, u64, u64)> {
    let mut overall_min: Option<(u64, u64, u64)> = None;
    let mut saw_branch = false;
    for branch in requirement.split("||") {
        let branch = branch.trim();
        if branch.is_empty() {
            continue;
        }
        saw_branch = true;
        let branch_min = parse_and_branch_min(branch)?;
        overall_min = Some(overall_min.map_or(branch_min, |cur| cur.min(branch_min)));
    }
    if saw_branch {
        overall_min
    } else {
        None
    }
}

fn extract_declared_min_claude_version(json: &serde_json::Value) -> Option<String> {
    let candidates = [
        json.get("engines")
            .and_then(|engines| engines.get("claude-code")),
        json.get("engines")
            .and_then(|engines| engines.get("claude")),
        json.get("claudeCode")
            .and_then(|claude_code| claude_code.get("minVersion")),
        json.get("peerDependencies")
            .and_then(|peers| peers.get("@anthropic-ai/claude-code")),
    ];
    let mut strictest: Option<((u64, u64, u64), String)> = None;
    for candidate in candidates.into_iter().flatten() {
        let Some(raw) = candidate.as_str() else {
            continue;
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some(floor) = parse_min_semver_requirement(trimmed) else {
            continue;
        };
        if strictest
            .as_ref()
            .is_none_or(|(best_floor, _)| floor > *best_floor)
        {
            strictest = Some((floor, trimmed.to_string()));
        }
    }
    strictest.map(|(_, raw)| raw)
}

enum PackageJsonCheck {
    Found(String),
    StopAtNamedPackageRoot,
    Continue,
}

fn check_package_json_for_claude_floor(package_json: &Path) -> PackageJsonCheck {
    let Ok(meta) = std::fs::metadata(package_json) else {
        return PackageJsonCheck::Continue;
    };
    if !meta.is_file() || meta.len() > MAX_PACKAGE_JSON_BYTES {
        return PackageJsonCheck::Continue;
    }
    let Ok(raw) = std::fs::read_to_string(package_json) else {
        return PackageJsonCheck::Continue;
    };
    let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return PackageJsonCheck::Continue;
    };
    if let Some(requirement) = extract_declared_min_claude_version(&json) {
        return PackageJsonCheck::Found(requirement);
    }
    // Stop at the enclosing package root (`package.json` with a `"name"`) so an adapter that
    // declares no minimum does not inherit an unrelated parent workspace `package.json`.
    // Subdirectory markers like `{"type":"module"}` have no `"name"` and continue upward.
    if json
        .get("name")
        .and_then(serde_json::Value::as_str)
        .is_some()
    {
        return PackageJsonCheck::StopAtNamedPackageRoot;
    }
    PackageJsonCheck::Continue
}

fn scan_package_json_ancestors(target: &Path) -> Option<String> {
    let canonical = std::fs::canonicalize(target).ok()?;
    let mut current: Option<&Path> = if canonical.is_dir() {
        Some(canonical.as_path())
    } else {
        canonical.parent()
    };
    for _ in 0..=MAX_PACKAGE_JSON_ANCESTOR_LEVELS {
        let Some(dir) = current else {
            break;
        };
        match check_package_json_for_claude_floor(&dir.join("package.json")) {
            PackageJsonCheck::Found(requirement) => return Some(requirement),
            PackageJsonCheck::StopAtNamedPackageRoot => return None,
            PackageJsonCheck::Continue => {}
        }
        current = dir.parent();
    }
    None
}

fn is_windows_cmd_shim(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("cmd") || ext.eq_ignore_ascii_case("bat"))
}

fn collect_cmd_tokens(content: &str) -> Vec<&str> {
    let mut tokens = Vec::new();
    let mut rest = content;
    while !rest.is_empty() {
        if let Some(after_open) = rest.strip_prefix('"') {
            if let Some(close) = after_open.find('"') {
                tokens.push(&after_open[..close]);
                rest = &after_open[close + 1..];
            } else {
                tokens.push(after_open);
                break;
            }
        } else {
            let next_quote = rest.find('"').unwrap_or(rest.len());
            let chunk = &rest[..next_quote];
            tokens.extend(chunk.split_whitespace());
            rest = &rest[next_quote..];
        }
    }
    tokens
}

fn strip_dp0_relative_suffix(token: &str) -> Option<&str> {
    let lower = token.to_ascii_lowercase();
    for marker in ["%~dp0%", "%~dp0", "%dp0%"] {
        if let Some(idx) = lower.find(marker) {
            let after = &token[idx + marker.len()..];
            return Some(after.trim_start_matches(['/', '\\']));
        }
    }
    None
}

fn is_node_runtime_shim_target(rel: &str) -> bool {
    let trimmed = rel.trim_end_matches(['/', '\\']);
    let Some(file_name) = trimmed.rsplit(['/', '\\']).next() else {
        return true;
    };
    file_name.is_empty()
        || file_name.eq_ignore_ascii_case("node")
        || file_name.eq_ignore_ascii_case("node.exe")
        || file_name.eq_ignore_ascii_case("nodejs")
        || file_name.eq_ignore_ascii_case("nodejs.exe")
}

fn extract_npm_cmd_shim_relative_targets(content: &str) -> Vec<String> {
    let mut targets = Vec::new();
    for token in collect_cmd_tokens(content) {
        let rel = if let Some(after_dp0) = strip_dp0_relative_suffix(token) {
            after_dp0
        } else {
            let lower = token.to_ascii_lowercase();
            if lower.starts_with("node_modules/") || lower.starts_with("node_modules\\") {
                token
            } else if lower.starts_with("./node_modules/")
                || lower.starts_with(".\\node_modules\\")
                || lower.starts_with("./node_modules\\")
                || lower.starts_with(".\\node_modules/")
            {
                &token[2..]
            } else {
                continue;
            }
        };
        let cleaned = rel.trim();
        if cleaned.is_empty() || cleaned.contains('%') || is_node_runtime_shim_target(cleaned) {
            continue;
        }
        if !targets.iter().any(|existing| existing == cleaned) {
            targets.push(cleaned.to_string());
        }
    }
    targets
}

fn resolve_relative_shim_target(shim_dir: &Path, rel: &str) -> Option<PathBuf> {
    let mut path = shim_dir.to_path_buf();
    let mut pushed = false;
    for segment in rel.split(['/', '\\']) {
        match segment {
            "" | "." => {}
            ".." => {
                path.push("..");
                pushed = true;
            }
            other => {
                path.push(other);
                pushed = true;
            }
        }
    }
    if pushed && path.exists() {
        Some(path)
    } else {
        None
    }
}

fn resolve_windows_cmd_shim_target(shim_path: &Path) -> Option<PathBuf> {
    let meta = std::fs::metadata(shim_path).ok()?;
    if !meta.is_file() || meta.len() > MAX_CMD_SHIM_BYTES {
        return None;
    }
    let shim_dir = shim_path.parent()?;
    let content = std::fs::read_to_string(shim_path).ok()?;
    for rel in extract_npm_cmd_shim_relative_targets(&content) {
        if let Some(target) = resolve_relative_shim_target(shim_dir, &rel) {
            return Some(target);
        }
    }
    None
}

/// Inspect the resolved ACP adapter binary's package metadata for an explicit minimum Claude Code
/// CLI version requirement.
///
/// Canonicalizes `adapter_program` (following npm `.bin` symlinks into the package directory),
/// unwraps Windows npm `.cmd` / `.bat` shims into their relative `node_modules` target when
/// present, and checks the target directory plus up to 3 parent directories for `package.json`.
/// Reads only explicit Claude Code CLI requirements (`engines["claude-code"]`, `engines.claude`,
/// `claudeCode.minVersion`, or `peerDependencies["@anthropic-ai/claude-code"]`), combining multiple
/// concrete declarations by taking the strictest numeric floor, and never reading unrelated
/// dependencies such as `@anthropic-ai/claude-agent-sdk` (which uses its own semver series) or
/// `engines.node`. Returns `None` when the adapter declares no concrete minimum requirement.
pub fn adapter_declared_min_claude_version(adapter_program: &Path) -> Option<String> {
    let canonical = std::fs::canonicalize(adapter_program).ok()?;
    if canonical.is_file() && is_windows_cmd_shim(&canonical) {
        if let Some(target) = resolve_windows_cmd_shim_target(&canonical) {
            return scan_package_json_ancestors(&target);
        }
    }
    scan_package_json_ancestors(&canonical)
}

fn is_npx_program(program: &str) -> bool {
    let Some(name) = Path::new(program.trim())
        .file_name()
        .and_then(|s| s.to_str())
    else {
        return false;
    };
    name.eq_ignore_ascii_case("npx")
        || name.eq_ignore_ascii_case("npx.cmd")
        || name.eq_ignore_ascii_case("npx.exe")
}

fn extract_npx_package_arg(args: &[String]) -> Option<&str> {
    let mut expect_package_flag_value = false;
    for arg in args {
        let trimmed = arg.trim();
        if trimmed.is_empty() {
            continue;
        }
        if expect_package_flag_value {
            return Some(trimmed);
        }
        if let Some(pkg) = trimmed
            .strip_prefix("--package=")
            .or_else(|| trimmed.strip_prefix("-p="))
        {
            let pkg = pkg.trim();
            if !pkg.is_empty() {
                return Some(pkg);
            }
        }
        if matches!(trimmed, "-p" | "--package") {
            expect_package_flag_value = true;
            continue;
        }
        if trimmed.starts_with('-') {
            continue;
        }
        return Some(trimmed);
    }
    None
}

fn is_explicit_local_package_path(spec: &str) -> bool {
    let path = Path::new(spec);
    if path.is_absolute() {
        return true;
    }
    spec == "."
        || spec == ".."
        || spec.starts_with("./")
        || spec.starts_with("../")
        || spec.starts_with(".\\")
        || spec.starts_with("..\\")
        || spec.starts_with('/')
        || spec.starts_with('\\')
}

fn split_npm_package_specifier(spec: &str) -> Option<(&str, Option<&str>)> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return None;
    }
    let (name, version) = if let Some(after_at) = trimmed.strip_prefix('@') {
        let slash_rel = after_at.find('/')?;
        let slash_idx = 1 + slash_rel;
        if slash_rel == 0 || slash_idx + 1 >= trimmed.len() {
            return None;
        }
        if let Some(ver_rel) = trimmed[slash_idx + 1..].find('@') {
            let at_idx = slash_idx + 1 + ver_rel;
            let name = &trimmed[..at_idx];
            let ver = trimmed[at_idx + 1..].trim();
            (name, (!ver.is_empty()).then_some(ver))
        } else {
            (trimmed, None)
        }
    } else if let Some((name, ver)) = trimmed.split_once('@') {
        let ver = ver.trim();
        (name, (!ver.is_empty()).then_some(ver))
    } else {
        (trimmed, None)
    };

    if name.is_empty() {
        return None;
    }
    let valid_segments = name
        .split('/')
        .all(|seg| !seg.is_empty() && seg != "." && seg != ".." && !seg.contains('\\'));
    if !valid_segments {
        return None;
    }
    Some((name, version))
}

enum PackageLookup {
    Matched(Option<String>),
    NotMatched,
}

fn is_exact_pinned_npm_version(raw: &str) -> bool {
    let trimmed = raw.trim().trim_start_matches(['v', 'V']);
    if trimmed.is_empty() {
        return false;
    }
    let (without_build, build) = match trimmed.split_once('+') {
        Some((head, tail)) => (head, Some(tail)),
        None => (trimmed, None),
    };
    if let Some(b) = build {
        if b.is_empty()
            || !b
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
        {
            return false;
        }
    }
    let (core, prerelease) = match without_build.split_once('-') {
        Some((head, tail)) => (head, Some(tail)),
        None => (without_build, None),
    };
    if let Some(pre) = prerelease {
        if pre.is_empty()
            || !pre
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
        {
            return false;
        }
    }
    let mut parts = core.split('.');
    let Some(major) = parts.next() else {
        return false;
    };
    let Some(minor) = parts.next() else {
        return false;
    };
    let Some(patch) = parts.next() else {
        return false;
    };
    parts.next().is_none()
        && [major, minor, patch]
            .iter()
            .all(|seg| !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit()))
}

/// Derive npm `libnpmexec`'s deterministic 16-hex-char `_npx/<hash>` directory name for a single
/// registry package spec (`sha512(pkg_spec).hex[..16]`).
fn npx_cache_hash(pkg_spec: &str) -> String {
    use sha2::{Digest, Sha512};
    let digest = Sha512::digest(pkg_spec.as_bytes());
    let mut out = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Verify that an `_npx/<hash>` root `package.json` authorizes `pkg_name` as a direct dependency
/// (rejecting transitive dependencies of unrelated cached tools and mismatched `_npx.packages`).
fn npx_hash_dir_authorizes_direct_package(hash_dir: &Path, pkg_name: &str, pkg_spec: &str) -> bool {
    let root_pkg_json = hash_dir.join("package.json");
    let Ok(meta) = std::fs::metadata(&root_pkg_json) else {
        return false;
    };
    if !meta.is_file() || meta.len() > MAX_PACKAGE_JSON_BYTES {
        return false;
    }
    let Ok(raw) = std::fs::read_to_string(&root_pkg_json) else {
        return false;
    };
    let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return false;
    };
    let has_direct_dep = json
        .get("dependencies")
        .and_then(serde_json::Value::as_object)
        .is_some_and(|deps| deps.contains_key(pkg_name));
    if !has_direct_dep {
        return false;
    }
    if let Some(packages) = json
        .get("_npx")
        .and_then(|v| v.get("packages"))
        .and_then(serde_json::Value::as_array)
    {
        return packages
            .iter()
            .filter_map(serde_json::Value::as_str)
            .any(|spec| spec.trim() == pkg_spec);
    }
    true
}

fn inspect_node_modules_package_json(
    node_modules_dir: &Path,
    pkg_name: &str,
    requested_version: Option<&str>,
) -> PackageLookup {
    let mut pkg_json = node_modules_dir.to_path_buf();
    for segment in pkg_name.split('/') {
        pkg_json.push(segment);
    }
    pkg_json.push("package.json");
    let Ok(meta) = std::fs::metadata(&pkg_json) else {
        return PackageLookup::NotMatched;
    };
    if !meta.is_file() || meta.len() > MAX_PACKAGE_JSON_BYTES {
        return PackageLookup::NotMatched;
    }
    let Ok(raw) = std::fs::read_to_string(&pkg_json) else {
        return PackageLookup::NotMatched;
    };
    let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return PackageLookup::NotMatched;
    };
    let Some(installed_name) = json.get("name").and_then(serde_json::Value::as_str) else {
        return PackageLookup::NotMatched;
    };
    if installed_name.trim() != pkg_name {
        return PackageLookup::NotMatched;
    }
    if let Some(req_ver) = requested_version {
        if !is_exact_pinned_npm_version(req_ver) {
            return PackageLookup::NotMatched;
        }
        let req_trimmed = req_ver.trim().trim_start_matches(['v', 'V']);
        let installed_ver = json
            .get("version")
            .and_then(serde_json::Value::as_str)
            .map(str::trim);
        if installed_ver != Some(req_trimmed) {
            return PackageLookup::NotMatched;
        }
    }
    PackageLookup::Matched(extract_declared_min_claude_version(&json))
}

fn npm_npx_cache_dirs(env: &[(String, String)]) -> Vec<PathBuf> {
    if let Some((_, cache_dir)) =
        first_non_empty_env_in_context(env, &["npm_config_cache", "NPM_CONFIG_CACHE"])
    {
        return vec![PathBuf::from(cache_dir).join("_npx")];
    }
    let mut dirs = Vec::new();
    if let Some((_, home)) = first_non_empty_env_in_context(env, &["HOME"]) {
        dirs.push(PathBuf::from(home).join(".npm").join("_npx"));
    }
    for (var, sub) in [
        ("LOCALAPPDATA", "npm-cache"),
        ("APPDATA", "npm-cache"),
        ("USERPROFILE", ".npm"),
    ] {
        if let Some((_, base)) = first_non_empty_env_in_context(env, &[var]) {
            let candidate = PathBuf::from(base).join(sub).join("_npx");
            if !dirs.contains(&candidate) {
                dirs.push(candidate);
            }
        }
    }
    dirs
}

fn npx_package_declared_min_claude_version(
    pkg_spec: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Option<String> {
    let trimmed = pkg_spec.trim();
    if trimmed.is_empty() {
        return None;
    }
    let local_spec = trimmed
        .strip_prefix("file://")
        .or_else(|| trimmed.strip_prefix("file:"));
    let path_str = local_spec.unwrap_or(trimmed);
    let candidate_local = {
        let path = Path::new(path_str);
        if path.is_absolute() {
            path.to_path_buf()
        } else if let Some(dir) = cwd {
            dir.join(path)
        } else {
            path.to_path_buf()
        }
    };
    if local_spec.is_some()
        || is_explicit_local_package_path(path_str)
        || (!path_str.starts_with('@') && (path_str.contains('/') || path_str.contains('\\')))
    {
        if candidate_local.is_dir() {
            return match check_package_json_for_claude_floor(
                &candidate_local.join("package.json"),
            ) {
                PackageJsonCheck::Found(requirement) => Some(requirement),
                PackageJsonCheck::StopAtNamedPackageRoot | PackageJsonCheck::Continue => None,
            };
        }
        if candidate_local.is_file() {
            return adapter_declared_min_claude_version(&candidate_local);
        }
        return None;
    }

    let (pkg_name, requested_version) = split_npm_package_specifier(trimmed)?;
    let search_root = cwd
        .map(Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok());
    if let Some(start_dir) = search_root.as_deref() {
        for dir in start_dir.ancestors() {
            let node_modules = dir.join("node_modules");
            if node_modules.is_dir() {
                if let PackageLookup::Matched(requirement) =
                    inspect_node_modules_package_json(&node_modules, pkg_name, requested_version)
                {
                    return requirement;
                }
            }
        }
    }

    // For npm `_npx` cache lookup, cache mtime or arbitrary hash directories do not establish
    // launch identity: an unversioned or range/tag spec can resolve a different package version at
    // runtime. Only inspect the exact deterministic `libnpmexec` SHA-512 cache slot for a strictly
    // pinned semver spec, and verify its root `package.json` authorizes `pkg_name` directly
    // (never as a transitive dependency of another cached tool).
    let Some(exact_ver) = requested_version.filter(|v| is_exact_pinned_npm_version(v)) else {
        return None;
    };
    let expected_hash = npx_cache_hash(trimmed);
    for npx_cache_dir in npm_npx_cache_dirs(env) {
        let hash_dir = npx_cache_dir.join(&expected_hash);
        if !hash_dir.is_dir() {
            continue;
        }
        if !npx_hash_dir_authorizes_direct_package(&hash_dir, pkg_name, trimmed) {
            continue;
        }
        let node_modules = hash_dir.join("node_modules");
        if node_modules.is_dir() {
            if let PackageLookup::Matched(requirement) =
                inspect_node_modules_package_json(&node_modules, pkg_name, Some(exact_ver))
            {
                return requirement;
            }
        }
    }
    None
}

fn resolve_adapter_path_for_metadata(
    raw: &str,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = Path::new(trimmed);
    if path.is_absolute() {
        return path.exists().then(|| path.to_path_buf());
    }
    if trimmed.contains('/') || trimmed.contains('\\') {
        let joined = match cwd {
            Some(dir) => dir.join(path),
            None => path.to_path_buf(),
        };
        return joined.exists().then_some(joined);
    }
    resolve_executable_in_context("Claude ACP adapter", &[trimmed], &[], cwd, env).ok()
}

/// Inspect the resolved ACP adapter [`HarnessCommand`] for an explicit minimum Claude Code CLI
/// version requirement without spawning the adapter or touching the network.
pub fn command_declared_min_claude_version(
    command: &HarnessCommand,
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Option<String> {
    if is_npx_program(&command.program) {
        if let Some(package_spec) = extract_npx_package_arg(&command.args) {
            return npx_package_declared_min_claude_version(package_spec, cwd, env);
        }
        return None;
    }
    if let Some(program_path) = resolve_adapter_path_for_metadata(&command.program, cwd, env) {
        if let Some(requirement) = adapter_declared_min_claude_version(&program_path) {
            return Some(requirement);
        }
    }
    for arg in &command.args {
        let trimmed = arg.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            continue;
        }
        let path = Path::new(trimmed);
        let candidate = if path.is_absolute() {
            path.to_path_buf()
        } else if let Some(dir) = cwd {
            dir.join(path)
        } else {
            path.to_path_buf()
        };
        if candidate.is_file() {
            if let Some(requirement) = adapter_declared_min_claude_version(&candidate) {
                return Some(requirement);
            }
        }
    }
    None
}

/// Resolve one stable, absolute host Claude Code executable in the intended launch context
/// (`cwd` + `env`).
///
/// Precedence:
/// 1. Explicit non-empty `NEXUS_CLAUDE_BIN` or `CLAUDE_CODE_EXECUTABLE` in `env` (or the current
///    process environment). Relative, bare, missing, or non-executable overrides fail closed so
///    the probe and bridge can never resolve different binaries across daemon cwd vs agent cwd.
/// 2. Native `claude` (`claude.exe` on Windows) searched strictly left-to-right on `env`'s `PATH`
///    (or process `PATH` when absent), resolving any relative `PATH` entries strictly against
///    `cwd` (never daemon cwd when an agent `cwd` is supplied) and returning a canonical absolute
///    path.
pub fn resolve_claude_code_executable_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<PathBuf, NexusError> {
    resolve_harness_executable_in_context("claude", cwd, env).map_err(|err| {
        if err.contains("must be an absolute executable path")
            || err.contains("points to non-existent or non-executable file")
        {
            NexusError::Adapter(err)
        } else {
            NexusError::Adapter(format!(
                "headless Claude requires an installed `claude` binary on PATH or an absolute {NEXUS_CLAUDE_BIN_ENV} / {CLAUDE_CODE_EXECUTABLE_ENV}; {err}",
            ))
        }
    })
}

/// Convenience helper resolving the host Claude Code executable using `env` and current directory.
pub fn resolve_claude_code_executable(env: &[(String, String)]) -> Option<PathBuf> {
    resolve_claude_code_executable_in_context(None, env).ok()
}

#[cfg(unix)]
fn kill_process_group_sigkill(pgid: u32) {
    if let Ok(pgid_i32) = libc::pid_t::try_from(pgid) {
        if pgid_i32 > 1 {
            // SAFETY: child was spawned in its own process group (`process_group(0)`), and `pgid`
            // is only signaled while the root child handle remains unreaped (pinning the group
            // generation against PID reuse).
            unsafe {
                let _ = libc::kill(-pgid_i32, libc::SIGKILL);
            }
        }
    }
}

#[cfg(unix)]
fn reap_detached_probe_pid(pid: Option<u32>) {
    let Some(pid) = pid.and_then(|p| libc::pid_t::try_from(p).ok()) else {
        return;
    };
    let _ = std::thread::Builder::new()
        .name("claude-version-probe-reaper".into())
        .spawn(move || {
            let mut status: libc::c_int = 0;
            loop {
                // SAFETY: Reaps the owned probe child so cancellation never leaves a zombie.
                let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
                if rc >= 0 {
                    break;
                }
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::EINTR) {
                    break;
                }
            }
        });
}

/// Cancellation-safe RAII owner for the version-probe child process group.
///
/// Armed immediately after `spawn()` and before the first `.await`: dropping the future before
/// completion (or hitting the bounded deadline) signals `SIGKILL` to the entire owned process
/// group while the direct root is still unreaped, then transfers reap ownership to a retained
/// reaper so neither the root nor any wrapper descendant survives.
struct VersionProbeChildGuard {
    child: Option<tokio::process::Child>,
    #[cfg(unix)]
    pgid: Option<u32>,
}

impl VersionProbeChildGuard {
    fn new(child: tokio::process::Child) -> Self {
        #[cfg(unix)]
        let pgid = child.id();
        Self {
            child: Some(child),
            #[cfg(unix)]
            pgid,
        }
    }

    fn kill_group_now(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid {
            kill_process_group_sigkill(pgid);
        }
        if let Some(child) = self.child.as_mut() {
            let _ = child.start_kill();
        }
    }

    fn disarm_after_exit(&mut self) {
        self.child = None;
        #[cfg(unix)]
        {
            self.pgid = None;
        }
    }

    fn handoff_to_retained_reaper(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        #[cfg(unix)]
        let pgid = self.pgid.take();
        #[cfg(unix)]
        if let Some(pgid) = pgid {
            kill_process_group_sigkill(pgid);
        }
        let _ = child.start_kill();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                #[cfg(unix)]
                if let Some(pgid) = pgid {
                    kill_process_group_sigkill(pgid);
                }
                let _ = child.start_kill();
                let _ = child.wait().await;
            });
        } else {
            #[cfg(unix)]
            {
                let pid = child.id();
                drop(child);
                reap_detached_probe_pid(pid);
            }
            #[cfg(not(unix))]
            {
                drop(child);
            }
        }
    }
}

impl Drop for VersionProbeChildGuard {
    fn drop(&mut self) {
        if self.child.is_some() {
            self.handoff_to_retained_reaper();
        }
    }
}

/// Run `<executable> --version` in the intended launch context (`cwd` + `env`) with a bounded
/// caller deadline and cancellation-safe process-group cleanup. When `min_version` is supplied
/// (typically from [`adapter_declared_min_claude_version`]), verifies the parsed version core
/// meets that requirement and fails closed with a clear diagnostic otherwise.
pub async fn verify_claude_code_executable_in_context(
    executable: &Path,
    min_version: Option<&str>,
    cwd: Option<&Path>,
    env: &[(String, String)],
    timeout: Duration,
) -> Result<(u64, u64, u64), NexusError> {
    if !executable.is_absolute() {
        return Err(NexusError::Adapter(format!(
            "refusing to verify non-absolute Claude Code executable path {}",
            executable.display()
        )));
    }
    let deadline = tokio::time::Instant::now() + timeout;
    let reap_slice = (timeout / 5).min(Duration::from_millis(50));
    let work_deadline = deadline - reap_slice;

    let version_args = vec!["--version".to_string()];
    let launch_spec = nexus_harness_core::resolve_windows_cmd_launch_spec(
        &executable.to_string_lossy(),
        &version_args,
        cwd,
        env,
        cfg!(windows),
    )
    .map_err(NexusError::Adapter)?;
    let mut cmd = tokio::process::Command::from(nexus_harness_core::build_std_command(&launch_spec));
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(false);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd.spawn().map_err(|error| {
        NexusError::Adapter(format!(
            "failed to run `{} --version` for headless Claude version check: {error}",
            executable.display()
        ))
    })?;
    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();
    // Arm group-cleanup + retained-reap ownership BEFORE the first `.await`.
    let mut guard = VersionProbeChildGuard::new(child);

    let read_capped = |pipe: Option<tokio::process::ChildStdout>| async move {
        let mut buf = Vec::new();
        if let Some(stream) = pipe {
            let _ = stream.take(MAX_VERSION_OUTPUT_BYTES).read_to_end(&mut buf).await;
        }
        buf
    };
    let read_capped_err = |pipe: Option<tokio::process::ChildStderr>| async move {
        let mut buf = Vec::new();
        if let Some(stream) = pipe {
            let _ = stream.take(MAX_VERSION_OUTPUT_BYTES).read_to_end(&mut buf).await;
        }
        buf
    };

    // Drain stdout and stderr BEFORE calling `child.wait()` so the direct root child remains
    // unreaped (pinning its process-group generation against PID reuse) throughout the entire
    // pipe-drain and timeout/cancellation boundary.
    let (out_bytes, err_bytes) = match tokio::time::timeout_at(work_deadline, async {
        tokio::join!(read_capped(stdout_pipe), read_capped_err(stderr_pipe))
    })
    .await
    {
        Ok(pair) => pair,
        Err(_) => {
            guard.kill_group_now();
            if matches!(
                tokio::time::timeout_at(
                    deadline,
                    guard.child.as_mut().expect("child armed").wait(),
                )
                .await,
                Ok(Ok(_))
            ) {
                guard.disarm_after_exit();
            } else {
                guard.handoff_to_retained_reaper();
            }
            return Err(NexusError::Adapter(format!(
                "timed out after {}ms checking version of Claude Code executable at {}",
                timeout.as_millis(),
                executable.display()
            )));
        }
    };

    let status = match tokio::time::timeout_at(
        work_deadline,
        guard.child.as_mut().expect("child armed").wait(),
    )
    .await
    {
        Ok(Ok(status)) => {
            guard.disarm_after_exit();
            status
        }
        Ok(Err(error)) => {
            guard.kill_group_now();
            guard.handoff_to_retained_reaper();
            return Err(NexusError::Adapter(format!(
                "failed waiting for `{} --version`: {error}",
                executable.display()
            )));
        }
        Err(_) => {
            guard.kill_group_now();
            if matches!(
                tokio::time::timeout_at(
                    deadline,
                    guard.child.as_mut().expect("child armed").wait(),
                )
                .await,
                Ok(Ok(_))
            ) {
                guard.disarm_after_exit();
            } else {
                guard.handoff_to_retained_reaper();
            }
            return Err(NexusError::Adapter(format!(
                "timed out after {}ms checking version of Claude Code executable at {}",
                timeout.as_millis(),
                executable.display()
            )));
        }
    };

    let stdout = String::from_utf8_lossy(&out_bytes);
    let stderr = String::from_utf8_lossy(&err_bytes);
    let stderr_preview: String = stderr.trim().chars().take(200).collect();
    let stdout_preview: String = stdout.trim().chars().take(200).collect();
    if !status.success() {
        return Err(NexusError::Adapter(format!(
            "`{} --version` exited with {status}; refusing headless Claude launch ({stderr_preview})",
            executable.display(),
        )));
    }

    let combined = format!("{stdout}\n{stderr}");
    let version = parse_claude_code_version(&combined).ok_or_else(|| {
        NexusError::Adapter(format!(
            "could not parse Claude Code version from `{} --version` output {stdout_preview:?}; refusing headless Claude launch",
            executable.display(),
        ))
    })?;

    if let Some(required_raw) = min_version {
        if let Some(required) = parse_min_semver_requirement(required_raw) {
            if version < required {
                return Err(NexusError::Adapter(format!(
                    "Claude Code {}.{}.{} is installed ({}), the adapter needs {}; upgrade Claude Code or set {NEXUS_CLAUDE_BIN_ENV} / {CLAUDE_CODE_EXECUTABLE_ENV}",
                    version.0,
                    version.1,
                    version.2,
                    executable.display(),
                    required_raw.trim(),
                )));
            }
        }
    }

    Ok(version)
}

/// Convenience helper running `<executable> --version` in the current process environment.
pub async fn verify_claude_code_executable(
    executable: &Path,
    min_version: Option<&str>,
    timeout: Duration,
) -> Result<(u64, u64, u64), NexusError> {
    verify_claude_code_executable_in_context(executable, min_version, None, &[], timeout).await
}

/// Resolve the host Claude Code executable in the intended launch context (`cwd` + `env`) and
/// verify its numeric version core (against `min_version` when provided).
pub async fn resolve_and_verify_claude_code_executable(
    cwd: Option<&Path>,
    env: &[(String, String)],
    min_version: Option<&str>,
    timeout: Duration,
) -> Result<(PathBuf, (u64, u64, u64)), NexusError> {
    let executable = resolve_claude_code_executable_in_context(cwd, env)?;
    let version =
        verify_claude_code_executable_in_context(&executable, min_version, cwd, env, timeout)
            .await?;
    Ok((executable, version))
}

#[async_trait]
impl Adapter for ClaudeAdapter {
    async fn attach_acp_observed(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
        observation: nexus_agent::adapter::AcpPrimaryObservation,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp_observed(target, observation).await
    }
    async fn native_bootstrap_state(&self) -> nexus_agent::adapter::engine::NativeBootstrapState {
        self.engine.native_bootstrap_state().await
    }

    async fn attach_acp_bootstrap(
        &self,
        target: &nexus_contracts::AcpSessionTarget,
        proof: &nexus_agent::adapter::engine::AcpAwaitingAuthentication,
    ) -> nexus_contracts::AcpPortResult<nexus_contracts::AcpAttachment> {
        self.engine.attach_acp_bootstrap(target, proof).await
    }
    async fn take_initial_launch_completion(
        &self,
        proof: &nexus_agent::adapter::engine::AcpAwaitingAuthentication,
    ) -> nexus_contracts::AcpPortResult<
        Option<nexus_agent::adapter::engine::AcpInitialLaunchCompletion>,
    > {
        self.engine.take_initial_launch_completion(proof).await
    }
    async fn adopt_initial_launch_completion(
        &self,
        receipt: std::sync::Arc<nexus_agent::adapter::engine::AcpInitialLaunchCompletion>,
    ) -> nexus_contracts::AcpPortResult<nexus_agent::adapter::engine::AcpInitialLaunchAdoption>
    {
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
        let command = self.prepared_spawn_command().await?;
        self.engine.spawn_and_initialize(&command).await?;
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        let command = self.prepared_spawn_command().await?;
        self.engine.spawn_and_initialize(&command).await?;
        self.engine
            .load_session(resume_key, self.ctx.cwd.as_deref(), &self.ctx)
            .await
    }

    async fn inject(&self, prompt: String) -> Result<(), AdapterInjectError> {
        self.engine.inject(prompt).await
    }

    fn steer_capability(&self) -> SteerCapability {
        if self.engine.supports_native_steer() {
            SteerCapability::NativeSteer
        } else {
            SteerCapability::InterruptAndSend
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

    async fn steer_active_turn(
        &self,
        prompt: String,
    ) -> Result<nexus_agent::NativeSteerOutcome, nexus_agent::NativeSteerError> {
        self.engine.steer_active_turn(prompt).await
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
