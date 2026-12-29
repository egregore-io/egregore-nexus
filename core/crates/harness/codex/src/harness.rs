//! The Codex harness adapter (backend spec §5): injection over **ACP** — the one uniform
//! transport every harness uses. Nexus is the orchestrator and drives the agent over ACP itself;
//! there is deliberately NO Codex "app-server" delegation route.
//!
//! Codex speaks ACP through the maintained App Server-based adapter
//! (`@agentclientprotocol/codex-acp`), spawned as a Node subprocess over stdio. We `initialize`,
//! open a session with `session/new` (or re-attach with `session/load`), inject each turn as one
//! `session/prompt`, and relay the `session/update` `AgentMessageChunk`s back as [`UpdateChunk`]s.
//! All real-protocol work lives in [`AcpEngine`].
//!
//! The nexus-bus MCP server is wired into the headless ACP path through the ACP `session/new`
//! request itself (see [`super::super::engine::build_new_session_request`]) — i.e. over the
//! protocol, NOT via a codex CLI flag. Codex REJECTS claude's `--mcp-config`; the headed (TUI)
//! launch wires MCP through a codex `-c mcp_servers.nexus-bus={…}` TOML override instead (see
//! `nexus-pty::command::harness_command`). The headless bridge spawn here therefore carries NO
//! `--mcp-config` and needs no `-c` MCP override — the bus tools arrive over ACP.
//!
//! The **real-binary spawn** ([`CodexAdapter::new`] / the [`crate::AdapterRegistry`] built-in)
//! is gated behind the `live` cargo feature, like the router's Codex E2E: without `live`,
//! `open_session` returns [`NexusError::Adapter`] rather than launching a process. The engine
//! and the always-enabled [`CodexAdapter::with_command`] constructor let the hermetic tests
//! drive the full `open → inject → stream` path against the fake ACP harness without `live`.

use std::path::Path;

use async_trait::async_trait;

use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SteerCapability};

use nexus_agent::adapter::engine::{AcpEngine, HarnessCommand, LaunchCtx};
use nexus_agent::{Adapter, AdapterInjectError, StreamEvent};
use nexus_harness_core::{
    first_non_empty_env_in_context, native_harness_program,
    native_npm_runner, resolve_acp_cmd_override,
    NativeProcessPlatform,
};

use super::skill;

/// Default user-installed Codex ACP bridge binary name resolved from `PATH`.
pub const CODEX_ACP_ADAPTER_BINARY: &str = "codex-acp";

/// Primary Nexus environment override for selecting a specific host `codex` binary.
pub const NEXUS_CODEX_BIN_ENV: &str = "NEXUS_CODEX_BIN";

/// Environment variable honored by `codex-acp` to select the host-installed `codex` CLI.
pub const CODEX_PATH_ENV: &str = "CODEX_PATH";

/// Codex ACP adapter. Owns the resolved spawn command and the live ACP engine.
pub struct CodexAdapter {
    command: HarnessCommand,
    engine: AcpEngine,
    ctx: LaunchCtx,
    preparation_error: Option<String>,
    require_model_catalog: bool,
    codex_state_sync: Option<(std::path::PathBuf, std::path::PathBuf)>,
}

impl CodexAdapter {
    /// Configured model evidence from the adapter's ACP metadata surface. This does not
    /// advertise per-turn/response model selection, cumulative token usage or account windows.
    /// Context is the bridge's structured last-reported usage_update, not headed TUI telemetry.
    /// Usage is the 1.1.2 bridge's lastTokenUsage prompt result, not the whole prompt's total.
    pub fn model_reporting_profile() -> nexus_agent::adapter::AdapterModelReportingProfile {
        use nexus_agent::adapter::{AcpModelMetadataDialect, AdapterModelReportingProfile};
        use nexus_contracts::{
            ModelEvidenceCapability, ModelObservationSource, ModelReportBackend,
        };
        let source = ModelObservationSource::new("codex.acp.config_options").unwrap();
        AdapterModelReportingProfile::new(
            ModelReportBackend::new("codex.acp").unwrap(),
            ModelEvidenceCapability::Supported,
            ModelEvidenceCapability::Unverified,
            ModelEvidenceCapability::Unverified,
            AcpModelMetadataDialect::ConfigOptions { source },
        )
        .expect("builtin ACP reporting profile is valid")
        .with_telemetry(
            nexus_agent::adapter::AdapterTelemetryReportingProfile::new(
                nexus_agent::adapter::AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(ModelObservationSource::new("codex.acp.prompt.usage").unwrap()),
                )
                .unwrap(),
                nexus_agent::adapter::AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(ModelObservationSource::new("codex.acp.usage_update").unwrap()),
                )
                .unwrap(),
                nexus_agent::adapter::AdapterTelemetryCapability::new(
                    // Pinned 1.1.2 keeps account/rateLimits internally. Its _meta.quota
                    // contains response tokens, not structured account windows.
                    ModelEvidenceCapability::Unsupported,
                    None,
                )
                .unwrap(),
            )
            .with_prompt_usage(nexus_agent::adapter::AcpPromptUsageScope::LastResponse)
            .expect("builtin Codex ACP latest-response usage has a captured source"),
        )
        .with_configured_model_restore()
    }

    /// Construct a Codex adapter that will spawn the **real** Codex ACP bridge for the given
    /// working directory. The exact invocation is [`codex_command_in_context`] (overridable via
    /// env).
    pub fn new(mut ctx: LaunchCtx) -> Self {
        // Install shared Nexus bootstrap files in Nexus internal storage (NEVER writing into
        // `ctx.cwd`, T-1865 Slice 4).
        skill::install(ctx.cwd.as_deref().unwrap_or(""));
        if ctx.mcp_hub.is_some() {
            ctx.suppress_acp_mcp = true;
        }
        let launch_cwd = ctx.cwd.as_deref().map(Path::new);
        let (mut command, adapter_resolution_error) =
            match codex_command_in_context(launch_cwd, &ctx.env) {
                Ok(cmd) => (cmd, None),
                Err(err) => (
                    HarnessCommand {
                        program: default_codex_acp_program(),
                        args: Vec::new(),
                        cwd: ctx.cwd.clone(),
                        ..Default::default()
                    },
                    Some(err),
                ),
            };
        command.env = ctx.env.clone();
        let mut codex_state_sync: Option<(std::path::PathBuf, std::path::PathBuf)> = None;
        let preparation_error = (|| {
            let suppressed: &[String] = ctx
                .mcp_hub
                .as_ref()
                .map(|h| h.suppressed_servers.as_slice())
                .unwrap_or(&[]);
            if let Some(cfg) = ctx.launch_config.as_ref() {
                if ctx.mcp_hub.is_some() {
                    cfg.validate(&[])?;
                } else {
                    cfg.validate(suppressed)?;
                }
                if let Some(caller_settings) = cfg.settings.as_ref() {
                    let sanitized = crate::headed::sanitize_caller_codex_settings(caller_settings);
                    update_codex_config_env(&mut command, |object| {
                        let existing = std::mem::take(object);
                        let mut merged = sanitized.clone();
                        nexus_contracts::deep_merge_json_overlay(&mut merged, existing);
                        *object = merged;
                        Ok(())
                    })?;
                }
                // Grants Slice 2b (virtual Hub router): when `ctx.mcp_hub` is `Some`, direct
                // `cfg.mcp_servers` are adopted into the Hub (credentials vaulted there) and never
                // written into `CODEX_CONFIG.mcp_servers`.
                if ctx.mcp_hub.is_none() && ctx.suppress_acp_mcp && !cfg.mcp_servers.is_empty() {
                    update_codex_config_env(&mut command, |object| {
                        let mcp_servers = object
                            .entry("mcp_servers")
                            .or_insert_with(|| serde_json::json!({}))
                            .as_object_mut()
                            .ok_or("CODEX_CONFIG mcp_servers must be an object")?;
                        for (name, spec) in &cfg.mcp_servers {
                            let entry = match spec {
                                nexus_contracts::LaunchMcpServerSpec::Stdio {
                                    command,
                                    args,
                                    env,
                                } => {
                                    let mut obj = serde_json::Map::new();
                                    obj.insert(
                                        "command".to_string(),
                                        serde_json::Value::String(command.clone()),
                                    );
                                    if !args.is_empty() {
                                        obj.insert(
                                            "args".to_string(),
                                            serde_json::Value::Array(
                                                args.iter()
                                                    .cloned()
                                                    .map(serde_json::Value::String)
                                                    .collect(),
                                            ),
                                        );
                                    }
                                    if !env.is_empty() {
                                        obj.insert(
                                            "env".to_string(),
                                            serde_json::Value::Object(
                                                env.iter()
                                                    .map(|(k, v)| {
                                                        (
                                                            k.clone(),
                                                            serde_json::Value::String(v.clone()),
                                                        )
                                                    })
                                                    .collect(),
                                            ),
                                        );
                                    }
                                    serde_json::Value::Object(obj)
                                }
                                nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
                                    let mut obj = serde_json::Map::new();
                                    obj.insert(
                                        "url".to_string(),
                                        serde_json::Value::String(url.clone()),
                                    );
                                    if !headers.is_empty() {
                                        obj.insert(
                                            "http_headers".to_string(),
                                            serde_json::Value::Object(
                                                headers
                                                    .iter()
                                                    .map(|(k, v)| {
                                                        (
                                                            k.clone(),
                                                            serde_json::Value::String(v.clone()),
                                                        )
                                                    })
                                                    .collect(),
                                            ),
                                        );
                                    }
                                    serde_json::Value::Object(obj)
                                }
                            };
                            mcp_servers.insert(name.clone(), entry);
                        }
                        Ok(())
                    })?;
                }
                if let Some(instr) = cfg.instructions.as_ref() {
                    update_codex_config_env(&mut command, |object| {
                        let existing = object
                            .get("developer_instructions")
                            .and_then(|v| v.as_str())
                            .map(str::to_owned);
                        if let Some(merged) = nexus_common::merge_standing_instructions_text(
                            existing.as_deref(),
                            Some(instr),
                        ) {
                            object.insert(
                                "developer_instructions".to_string(),
                                serde_json::Value::String(merged),
                            );
                        }
                        Ok(())
                    })?;
                }
            }
            let session_id_segment = ctx
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_SESSION_ID")
                .map(|(_, v)| v.trim().to_string())
                .filter(|v| !v.is_empty());
            let env_nexus_home = ctx
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "NEXUS_HOME")
                .map(|(_, v)| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(std::path::PathBuf::from)
                .unwrap_or_else(nexus_common::resolve_nexus_home);
            let mut extra_skill_dirs: Vec<std::path::PathBuf> = Vec::new();
            let desired_skills: &[nexus_contracts::LaunchSkillSpec] = ctx
                .launch_config
                .as_ref()
                .map(|c| c.skills.as_slice())
                .unwrap_or(&[]);
            let session_skills_root = session_id_segment.as_deref().map(|sid| {
                env_nexus_home
                    .join("runtime")
                    .join("codex-sessions")
                    .join(sid)
                    .join("skills")
            });
            if !desired_skills.is_empty() {
                let skills_root = session_skills_root
                    .clone()
                    .unwrap_or_else(skill::shared_skills_dir);
                nexus_common::materialize_managed_launch_skills(&skills_root, desired_skills)
                    .map_err(|e| format!("materialize Codex launch skills: {e}"))?;
                extra_skill_dirs.push(skills_root);
            } else if let Some(skills_root) = session_skills_root.as_ref() {
                if skills_root.exists() {
                    nexus_common::materialize_managed_launch_skills(skills_root, &[])
                        .map_err(|e| format!("prune Codex launch skills: {e}"))?;
                }
            }
            // Resolve ONE `CODEX_HOME` per session (T-1864 / T-1865):
            // - When `CODEX_HOME` is already a Nexus-managed isolated home (e.g. `codex-home-proxied`
            //   or a per-account isolated home), materialize `skills/` in-place with zero second layer.
            // - When unset or host `~/.codex`, never write into host `~/.codex`; create one session
            //   home under `<nexus_home>/codex-sessions/<sid>/codex-home` and snapshot `state_*.sqlite`
            //   read-only via WAL-safe `VACUUM INTO` before spawning `codex-acp`.
            let nexus_home = nexus_common::resolve_nexus_home();
            let candidate_codex_home = command
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == "CODEX_HOME")
                .map(|(_, v)| std::path::PathBuf::from(v))
                .or_else(|| std::env::var_os("CODEX_HOME").map(std::path::PathBuf::from));
            let host_codex_home = std::env::var_os("NEXUS_ACCOUNTS_HOST_HOME")
                .filter(|v| !v.is_empty())
                .map(|h| std::path::PathBuf::from(h).join(".codex"))
                .or_else(|| {
                    std::env::var_os("HOME")
                        .filter(|v| !v.is_empty())
                        .map(|h| std::path::PathBuf::from(h).join(".codex"))
                })
                .or_else(|| {
                    std::env::var_os("USERPROFILE")
                        .filter(|v| !v.is_empty())
                        .map(|h| std::path::PathBuf::from(h).join(".codex"))
                });
            let extra_refs: Vec<&Path> = extra_skill_dirs.iter().map(Path::new).collect();
            if let Ok(resolved) = skill::resolve_and_prepare_single_codex_home(
                &nexus_home,
                session_id_segment.as_deref(),
                candidate_codex_home.as_deref(),
                host_codex_home.as_deref(),
                &extra_refs,
            ) {
                if let Some(source_home) = resolved.state_source_home {
                    if source_home != resolved.codex_home {
                        codex_state_sync = Some((source_home, resolved.codex_home.clone()));
                    }
                }
                command.env.retain(|(k, _)| k != "CODEX_HOME");
                command.env.push((
                    "CODEX_HOME".to_string(),
                    resolved.codex_home.to_string_lossy().into_owned(),
                ));
            }
            add_launch_hooks(&mut command, ctx.cwd.as_deref().unwrap_or(""))?;
            if let Some(hub) = ctx.mcp_hub.as_ref() {
                add_mcp_hub_codex_config(&mut command, hub)?;
            }
            select_installed_codex(&mut command)?;
            if let Some(err) = adapter_resolution_error {
                return Err(err);
            }
            Ok(())
        })()
        .err();
        let mut adapter = Self::with_command_and_context(command, ctx);
        adapter.preparation_error = preparation_error;
        adapter.require_model_catalog = true;
        adapter.codex_state_sync = codex_state_sync;
        adapter
    }

    async fn sync_codex_state_if_needed(
        &self,
        target_thread_id: Option<&str>,
    ) -> Result<(), NexusError> {
        let Some((source_home, target_home)) = self.codex_state_sync.as_ref() else {
            return Ok(());
        };
        if !source_home.is_dir() || source_home == target_home {
            return Ok(());
        }
        crate::rollout_trim::sync_codex_state_sqlite_into_isolated_home(
            source_home,
            target_home,
            target_thread_id,
        )
        .await
        .map_err(|err| {
            NexusError::Adapter(format!(
                "sync CODEX_HOME state sqlite ({} -> {}): {err}",
                source_home.display(),
                target_home.display()
            ))
        })?;
        Ok(())
    }

    async fn check_bundled_cli(&self) -> Result<(), NexusError> {
        if nexus_common::acp_bundle::selected("codex", &self.command.args)
            .map_err(NexusError::Adapter)?
        {
            let (_, cli) = self
                .command
                .env
                .iter()
                .rev()
                .find(|(k, _)| k == CODEX_PATH_ENV)
                .ok_or_else(|| NexusError::Adapter("missing installed Codex executable".into()))?;
            let probe = self.engine.cli_probe(cli, &self.command);
            nexus_common::acp_bundle::check_native("codex", probe)
                .await
                .map_err(NexusError::Adapter)?;
        }
        Ok(())
    }

    /// Construct a Codex adapter over an explicit [`HarnessCommand`] (the hermetic tests point
    /// this at the fake ACP harness). Explicit peers manage their own client and catalog.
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
                HarnessId::new("codex").expect("builtin harness id is valid"),
            )
            .with_reporting(ctx.model_reporting.clone())
            .with_hook_context(ctx.hook_context.clone())
            .with_native_authentication_policy(ctx.native_authentication)
            .with_env_remove(ctx.env_remove.clone())
            .with_memory_limits(ctx.memory_limits.clone()),
            ctx,
            preparation_error: None,
            require_model_catalog: false,
            codex_state_sync: None,
        }
    }

    async fn validate_model_catalog(&self) -> Result<(), NexusError> {
        // Explicit-command embeddings own their protocol peer. The installed Codex
        // launch always requires the bridge's model/list-backed session metadata.
        if !self.require_model_catalog {
            return Ok(());
        }
        let state = self.engine.acp_state().await.map_err(NexusError::from)?;
        let models = &state["session"]["models"];
        // The bridge encodes model and reasoning effort as "model[effort]".
        // configOptions also includes unknown configured models as picker entries.
        let selected = models["currentModelId"].as_str().map(base_model_id);
        let error = match selected {
            Some(id) if !id.is_empty() => {
                if models["availableModels"].as_array().is_some_and(|entries| {
                    entries
                        .iter()
                        .any(|entry| entry["modelId"].as_str().map(base_model_id) == Some(id))
                }) {
                    return Ok(());
                }
                format!("selected Codex model {id:?} is absent from the installed client's catalog")
            }
            _ => "Codex ACP did not report a selected model in its catalog".into(),
        };
        self.engine.kill().await;
        Err(NexusError::Invalid(error))
    }

    async fn confirm_resumed_model(
        &self,
        hint: &nexus_agent::adapter::ResumeConfiguredModel,
    ) -> Result<(), NexusError> {
        let state = self.engine.acp_state().await.map_err(NexusError::from)?;
        let session = &state["session"];
        let model = hint.model_id();
        let configs = session["configOptions"].as_array();
        let selectors: Vec<_> = configs
            .into_iter()
            .flatten()
            .filter(|option| option["category"] == "model")
            .collect();
        let configured = selectors.len() == 1
            && selectors[0]["id"] == "model"
            && selectors[0]["type"] == "select"
            && selectors[0]["currentValue"].as_str() == Some(model)
            && selectors[0]["options"].as_array().is_some_and(|options| {
                options
                    .iter()
                    .any(|option| option["value"].as_str() == Some(model))
            });
        let offered = session["models"]["availableModels"]
            .as_array()
            .is_some_and(|models| {
                models
                    .iter()
                    .any(|item| item["modelId"].as_str().map(base_model_id) == Some(model))
            });
        if session["sessionId"].as_str() != Some(hint.native_session_id())
            || !configured
            || !offered
            || session["models"]["currentModelId"]
                .as_str()
                .map(base_model_id)
                != Some(model)
        {
            return Err(NexusError::Invalid(
                "native Codex resume did not confirm the retained configured model".into(),
            ));
        }
        Ok(())
    }

    /// The resolved spawn command this adapter will run (program + args + cwd).
    pub fn command(&self) -> &HarnessCommand {
        &self.command
    }

    /// Captured launch context for this adapter (`suppress_acp_mcp`, `mcp_hub`, etc.).
    pub fn launch_ctx(&self) -> &LaunchCtx {
        &self.ctx
    }
}

/// Overlay only the retained model in this bridge process. This never writes a
/// vendor config file and preserves hooks/approval/effort/other process settings.
fn resume_command(
    command: &HarnessCommand,
    hint: &nexus_agent::adapter::ResumeConfiguredModel,
) -> Result<HarnessCommand, NexusError> {
    let mut command = command.clone();
    let original = command
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == "CODEX_CONFIG")
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("CODEX_CONFIG").ok());
    let mut config = match original {
        Some(raw) => serde_json::from_str::<serde_json::Value>(&raw).map_err(|_| {
            NexusError::Invalid("invalid CODEX_CONFIG for native model restore".into())
        })?,
        None => serde_json::json!({}),
    };
    let object = config.as_object_mut().ok_or_else(|| {
        NexusError::Invalid("CODEX_CONFIG must be an object for native model restore".into())
    })?;
    object.insert("model".into(), serde_json::json!(hint.model_id()));
    command.env.retain(|(key, _)| key != "CODEX_CONFIG");
    command
        .env
        .push(("CODEX_CONFIG".into(), config.to_string()));
    Ok(command)
}

fn base_model_id(id: &str) -> &str {
    id.split_once('[').map_or(id, |(model, _)| model)
}

/// Resolve the user's installed `codex` executable in the intended launch context (`cwd` + `env`)
/// before spawning the ACP bridge, and inject `CODEX_PATH` so the bridge always launches the
/// user's CLI rather than a bundled or mismatched binary.
fn select_installed_codex(command: &mut HarnessCommand) -> Result<(), String> {
    let launch_cwd = command.cwd.as_deref().map(Path::new);
    let native_codex =
        native_harness_program("codex", NativeProcessPlatform::current()).unwrap_or("codex");
    let path = crate::executable::resolve_codex_executable_in_context(
        native_codex,
        launch_cwd,
        &command.env,
    )?;
    command.env.retain(|(key, _)| key != CODEX_PATH_ENV);
    command.env.push((CODEX_PATH_ENV.into(), path));
    Ok(())
}

fn update_codex_config_env(
    command: &mut HarnessCommand,
    update: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>) -> Result<(), String>,
) -> Result<(), String> {
    let original = command
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == "CODEX_CONFIG")
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("CODEX_CONFIG").ok());
    let mut config = match original {
        Some(value) => serde_json::from_str::<serde_json::Value>(&value)
            .map_err(|_| "invalid CODEX_CONFIG JSON".to_string())?,
        None => serde_json::json!({}),
    };
    let object = config
        .as_object_mut()
        .ok_or("CODEX_CONFIG must be an object")?;
    update(object)?;
    command.env.retain(|(key, _)| key != "CODEX_CONFIG");
    command
        .env
        .push(("CODEX_CONFIG".into(), config.to_string()));
    Ok(())
}

fn resolve_codex_home_for_launch_env(env: &[(String, String)]) -> Option<std::path::PathBuf> {
    if let Some((_, value)) = env
        .iter()
        .rev()
        .find(|(k, v)| k == "CODEX_HOME" && !v.is_empty())
    {
        return Some(std::path::PathBuf::from(value));
    }
    if let Some(value) = std::env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
        return Some(std::path::PathBuf::from(value));
    }
    if let Some((_, home)) = env
        .iter()
        .rev()
        .find(|(k, v)| k == "HOME" && !v.is_empty())
    {
        return Some(std::path::PathBuf::from(home).join(".codex"));
    }
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(|home| std::path::PathBuf::from(home).join(".codex"))
}

fn add_mcp_hub_codex_config(
    command: &mut HarnessCommand,
    hub: &nexus_common::McpHubLaunchConfig,
) -> Result<(), String> {
    hub.validate()?;
    let suppressed = hub.suppressed_servers_for_launch();
    let codex_home = resolve_codex_home_for_launch_env(&command.env);
    let cwd = command.cwd.as_deref().map(Path::new);
    let file_configured =
        crate::app_server::supervisor::inspect_codex_mcp_servers(codex_home.as_deref(), cwd);
    update_codex_config_env(command, |object| {
        let mcp_servers = object
            .entry("mcp_servers")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or("CODEX_CONFIG mcp_servers must be an object")?;

        // Merge incoming CODEX_CONFIG.mcp_servers with file-backed entries when checking for
        // occupied fallback names so we never overwrite or collide with a real pre-existing entry.
        let mut effective = file_configured.clone();
        for (name, entry) in mcp_servers.iter() {
            effective.names.insert(name.clone());
            if entry
                .as_object()
                .and_then(|obj| obj.get("command"))
                .is_some()
            {
                effective.stdio_names.insert(name.clone());
            }
        }
        // Only a file-backed stdio `nexus-bus` cannot be overwritten cleanly via JSON; a JSON-only
        // stdio `nexus-bus` can be replaced directly in `mcp_servers` without colliding with TOML.
        if !file_configured
            .stdio_names
            .contains(nexus_common::MCP_HUB_ENTRY_NAME)
        {
            effective
                .stdio_names
                .remove(nexus_common::MCP_HUB_ENTRY_NAME);
        }

        // Never embed the bearer token inside CODEX_CONFIG JSON because codex-acp logs
        // CODEX_CONFIG on startup; pass the token strictly via NEXUS_MCP_TOKEN env.
        let hub_entry_name =
            crate::app_server::supervisor::select_codex_hub_entry_name(&effective, &suppressed);
        if hub_entry_name != nexus_common::MCP_HUB_ENTRY_NAME {
            match mcp_servers.get_mut(nexus_common::MCP_HUB_ENTRY_NAME) {
                Some(serde_json::Value::Object(existing)) => {
                    existing.insert("enabled".to_string(), serde_json::Value::Bool(false));
                }
                _ => {
                    mcp_servers.insert(
                        nexus_common::MCP_HUB_ENTRY_NAME.to_string(),
                        serde_json::json!({ "enabled": false }),
                    );
                }
            }
        }
        mcp_servers.insert(
            hub_entry_name.clone(),
            serde_json::json!({
                "url": hub.hub_url,
                "bearer_token_env_var": nexus_common::NEXUS_MCP_TOKEN_ENV,
                "tools": crate::app_server::supervisor::nexus_hub_tools_approval_json_for(
                    &hub.auto_approve_tools_for_launch(),
                ),
            }),
        );
        for name in &suppressed {
            if name == &hub_entry_name {
                continue;
            }
            let file_backed = file_configured.names.contains(name);
            match mcp_servers.get_mut(name) {
                Some(serde_json::Value::Object(existing)) => {
                    let has_transport =
                        existing.contains_key("command") || existing.contains_key("url");
                    if has_transport || file_backed {
                        existing.insert("enabled".to_string(), serde_json::Value::Bool(false));
                    } else {
                        // Drop a transportless JSON stub that has no file backing so codex-cli
                        // never rejects it with `invalid transport`.
                        mcp_servers.remove(name);
                    }
                }
                Some(_) => {
                    if file_backed {
                        mcp_servers.insert(name.clone(), serde_json::json!({ "enabled": false }));
                    } else {
                        mcp_servers.remove(name);
                    }
                }
                None => {
                    if file_backed {
                        mcp_servers.insert(name.clone(), serde_json::json!({ "enabled": false }));
                    }
                }
            }
        }
        if suppressed
            .iter()
            .any(|name| name == "playwright" || name == "playwright-mcp")
        {
            let plugins = object
                .entry("plugins")
                .or_insert_with(|| serde_json::json!({}))
                .as_object_mut()
                .ok_or("CODEX_CONFIG plugins must be an object")?;
            plugins.insert(
                "playwright@claude-plugins-official".to_string(),
                serde_json::json!({ "enabled": false }),
            );
        }
        Ok(())
    })?;
    command
        .env
        .retain(|(key, _)| key != nexus_common::NEXUS_MCP_TOKEN_ENV);
    command
        .env
        .push((nexus_common::NEXUS_MCP_TOKEN_ENV.to_string(), hub.token.clone()));
    Ok(())
}

fn add_launch_hooks(command: &mut HarnessCommand, cwd: &str) -> Result<(), String> {
    let Some(additions) = skill::launch_hooks_for_cwd(cwd) else {
        return Ok(());
    };
    update_codex_config_env(command, |object| {
        let hooks = object
            .entry("hooks")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or("CODEX_CONFIG hooks must be an object")?;
        let starts = hooks
            .entry("SessionStart")
            .or_insert_with(|| serde_json::json!([]))
            .as_array_mut()
            .ok_or("CODEX_CONFIG SessionStart hooks must be an array")?;
        starts.extend(
            additions["SessionStart"]
                .as_array()
                .unwrap()
                .iter()
                .cloned(),
        );
        Ok(())
    })
}

fn default_codex_acp_program() -> String {
    match NativeProcessPlatform::current() {
        NativeProcessPlatform::Unix => CODEX_ACP_ADAPTER_BINARY.to_string(),
        NativeProcessPlatform::Windows => format!("{CODEX_ACP_ADAPTER_BINARY}.cmd"),
    }
}

/// Resolve the exact subprocess to put **Codex** into ACP mode in the intended launch context
/// (`cwd` + `env`).
///
/// Resolution order:
/// 1. Explicit non-empty `NEXUS_CODEX_ACP_CMD` (+ optional whitespace-split
///    `NEXUS_CODEX_ACP_ARGS`). Empty or whitespace-only values are ignored as unset.
/// 2. Explicit opt-in non-empty `NEXUS_CODEX_ACP_PACKAGE`, launched via `npx -y <package>`.
/// 3. User-installed `codex-acp` resolved from launch-context `PATH`.
/// 4. Version-matched runtime bridge, or a clear error if not packaged.
pub fn codex_command_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<HarnessCommand, String> {
    let cwd_string = cwd.map(|p| p.to_string_lossy().into_owned());
    if let Some((program, args)) =
        resolve_acp_cmd_override("NEXUS_CODEX_ACP_CMD", "NEXUS_CODEX_ACP_ARGS", &[], env)
    {
        return Ok(HarnessCommand {
            program,
            args,
            cwd: cwd_string,
            ..Default::default()
        });
    }
    if let Some((_, package)) = first_non_empty_env_in_context(env, &["NEXUS_CODEX_ACP_PACKAGE"]) {
        return Ok(HarnessCommand {
            program: native_npm_runner(NativeProcessPlatform::current()).into(),
            args: vec!["-y".into(), package],
            cwd: cwd_string,
            ..Default::default()
        });
    }
    HarnessCommand::external_bridge("codex", CODEX_ACP_ADAPTER_BINARY, cwd, env)
}

/// Resolve the exact subprocess to put **Codex** into ACP mode using the current process
/// environment.
///
/// Prefers `NEXUS_CODEX_ACP_CMD`, then explicit opt-in `NEXUS_CODEX_ACP_PACKAGE`, then the
/// user-installed `codex-acp` on `PATH`, then the packaged adapter. Only this
/// preview helper uses the bare program name if resolution fails.
pub fn codex_command(cwd: Option<String>) -> HarnessCommand {
    codex_command_in_context(cwd.as_deref().map(Path::new), &[]).unwrap_or_else(|_| {
        HarnessCommand {
            program: default_codex_acp_program(),
            args: Vec::new(),
            cwd,
            ..Default::default()
        }
    })
}

#[async_trait]
impl Adapter for CodexAdapter {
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
        if self.ctx.resume_configured_model.is_some() {
            return Err(NexusError::Invalid(
                "configured-model hint is resume-only".into(),
            ));
        }
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        self.check_bundled_cli().await?;
        self.sync_codex_state_if_needed(None).await?;
        self.engine.spawn_and_initialize(&self.command).await?;
        self.new_session_only().await
    }

    async fn resume(&self, resume_key: &str) -> Result<(), NexusError> {
        if self.preparation_error.is_none() {
            self.check_bundled_cli().await?;
            self.sync_codex_state_if_needed(Some(resume_key)).await?;
        }
        if let Some(hint) = &self.ctx.resume_configured_model {
            let result = async {
                if hint.native_session_id() != resume_key || self.preparation_error.is_some() {
                    return Err(NexusError::Invalid(
                        "invalid configured-model resume binding or launch configuration".into(),
                    ));
                }
                let command = resume_command(&self.command, hint)?;
                self.engine.spawn_and_initialize(&command).await?;
                self.engine
                    .load_session(resume_key, self.ctx.cwd.as_deref(), &self.ctx)
                    .await?;
                self.validate_model_catalog().await?;
                self.confirm_resumed_model(hint).await
            }
            .await;
            if result.is_err() {
                self.engine.kill().await;
                // An uncertain/failed restore must never become session/new.
                return Err(NexusError::Invalid(
                    "native Codex configured-model resume failed".into(),
                ));
            }
            return Ok(());
        }
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        self.engine.spawn_and_initialize(&self.command).await?;
        self.engine
            .load_session(resume_key, self.ctx.cwd.as_deref(), &self.ctx)
            .await?;
        self.validate_model_catalog().await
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

    async fn steer_active_turn(
        &self,
        prompt: String,
    ) -> Result<nexus_agent::NativeSteerOutcome, nexus_agent::NativeSteerError> {
        self.engine.steer_active_turn(prompt).await
    }

    fn relay_mid_turn_user_input(&self, event: StreamEvent) -> bool {
        self.engine.relay_mid_turn_user_input(event)
    }

    async fn interrupt_active_turn(&self) -> Result<(), NexusError> {
        self.engine.cancel_active_turn().await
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

    async fn compact(&self) -> Result<(), AdapterInjectError> {
        // The pinned codex-acp bridge recognizes this ACP session/prompt as a built-in command
        // and invokes Codex `thread/compact/start`; it never reaches the model as chat text.
        self.engine.compact_with_slash_command(None).await
    }

    async fn compact_with_owned_live_relay(
        &self,
        on_turn_owned: Box<dyn FnOnce(tokio::sync::mpsc::UnboundedReceiver<StreamEvent>) + Send>,
    ) -> Result<(), AdapterInjectError> {
        self.engine
            .compact_with_slash_command(Some(on_turn_owned))
            .await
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
        if self.ctx.resume_configured_model.is_some() {
            return Err(NexusError::Invalid(
                "configured-model restore cannot create a new session".into(),
            ));
        }
        if let Some(error) = &self.preparation_error {
            return Err(NexusError::Adapter(error.clone()));
        }
        // session/new on the already-connected engine (no re-spawn) — the resume-fail fallback.
        self.engine
            .new_session(self.ctx.cwd.as_deref(), &self.ctx)
            .await?;
        self.validate_model_catalog().await
    }

    fn try_lock_turn_for_teardown(&self) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        self.engine
            .try_lock_turn_owned()
            .map(|guard| Box::new(guard) as Box<dyn std::any::Any + Send + Sync>)
    }

    fn is_turn_busy(&self) -> bool {
        self.engine.is_turn_busy()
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
