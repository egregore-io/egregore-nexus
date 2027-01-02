//! The OpenCode harness adapter (backend spec §5): injection over **ACP** — the one uniform
//! transport every harness uses. OpenCode speaks ACP natively via its `opencode acp` subcommand
//! (stdio JSON-RPC), so — unlike claude/codex which shell out to an npm ACP bridge — the spawn
//! command is just the `opencode` binary itself. All real-protocol work lives in [`AcpEngine`].
//!
//! **Why opencode previously never came online, and the fix.** The shared ACP `session/new` path
//! injects a *stdio* `nexus-bus` MCP server into the request (see
//! [`super::super::engine::build_new_session_request`]). opencode REJECTS that: its `initialize`
//! advertises only `mcpCapabilities { http, sse }` (no stdio), and a stdio entry makes `session/new`
//! fail with `-32602 Invalid params` — so the session never opens and the agent never reports
//! online. The fix is two-sided:
//!   1. The adapter sets [`LaunchCtx::suppress_acp_mcp`] so the engine does NOT put the stdio MCP
//!      server into opencode's `session/new`.
//!   2. The bus is instead wired the **opencode way** — an OpenCode config whose `mcp.nexus-bus`
//!      server is the same `nexus mcp --as <name> --project <project> [--client-key <key>]
//!      [--agent <agent>]` stdio command. Headless ACP launches pass that config through
//!      `OPENCODE_CONFIG_CONTENT` so multiple daemon-owned agents can share a cwd without racing on
//!      one `opencode.json`. [`write_opencode_mcp_config`] is a compatibility accessor that
//!      returns launch content without writing a file. opencode loads the `mcp` section over its own MCP channel,
//!      NOT over ACP. The same config also sets a launch-local primary agent prompt that names the
//!      Nexus bus identity; otherwise a fresh OpenCode ACP session may answer as generic "opencode"
//!      instead of the daemon-owned agent name. Unattached headless ACP launches do not override
//!      `OPENCODE_DB`, so the user's own OpenCode sign-in (stored in `opencode.db` on OpenCode 2.x)
//!      remains available while each Nexus agent stays isolated by its own ACP `sessionId` and
//!      per-process `OPENCODE_CONFIG_CONTENT`. Attached isolated accounts inject `XDG_DATA_HOME`
//!      and strip any ambient `OPENCODE_DB` so they strictly open the isolated account database.
//! The HEADED (TUI) launch builder (`nexus-pty::command::harness_command`) likewise gives opencode a
//! BARE `opencode` (no claude `--mcp-config`, which opencode would usage-error on); its MCP comes
//! from the serve/attach child's launch-local configuration.
//!
//! The **real-binary spawn** ([`OpenCodeAdapter::new`] / the [`crate::AdapterRegistry`] built-in)
//! is gated behind the `live` cargo feature: without `live`, `open_session` returns
//! [`NexusError::Adapter`] rather than launching a process. The always-enabled
//! [`OpenCodeAdapter::with_command`] constructor lets the hermetic tests drive the full
//! `open → inject → stream` path against the fake ACP harness without `live`.

use std::path::{Path, PathBuf};

use async_trait::async_trait;

use nexus_common::NexusError;
use nexus_contracts::{HarnessId, SteerCapability};
use nexus_harness_core::{
    first_non_empty_env_in_context, native_harness_program, resolve_acp_cmd_override,
    resolve_opencode_executable_in_context, NativeProcessPlatform, OPENCODE_BIN_ENV_VARS,
};
use serde_json::Value;

use super::super::engine::{AcpEngine, HarnessCommand, LaunchCtx, NativeAcpLaunch};
use super::super::provider_limit::classify_structured_provider_payload;
use super::super::{Adapter, AdapterInjectError, StreamEvent};

/// OpenCode ACP adapter. Owns the resolved spawn command and the live ACP engine.
pub struct OpenCodeAdapter {
    launch: NativeAcpLaunch,
    engine: AcpEngine,
    ctx: LaunchCtx,
    preparation_error: Option<String>,
}

impl OpenCodeAdapter {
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
            ModelReportBackend::new("opencode.acp").unwrap(),
            ModelEvidenceCapability::Supported,
            ModelEvidenceCapability::Unverified,
            ModelEvidenceCapability::Unverified,
            AcpModelMetadataDialect::ConfigOptions { source },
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
                            nexus_harness_telemetry::OPENCODE_PROMPT_USAGE_SOURCE,
                        )
                        .unwrap(),
                    ),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(
                    ModelEvidenceCapability::Supported,
                    Some(
                        ModelObservationSource::new(
                            nexus_harness_telemetry::OPENCODE_CONTEXT_SOURCE,
                        )
                        .unwrap(),
                    ),
                )
                .unwrap(),
                AdapterTelemetryCapability::new(ModelEvidenceCapability::Unsupported, None)
                    .unwrap(),
            )
            .with_prompt_usage(AcpPromptUsageScope::LastResponse)
            .expect("builtin ACP usage semantics have a captured source")
            .with_context_usage(crate::adapter::AcpContextUsageBasis::OpenCodeAssistantInput)
            .expect("builtin ACP context semantics have a captured source")
        })
    }

    /// Construct an OpenCode adapter that will spawn the **real** `opencode acp` process for the
    /// given working directory.
    pub fn new(mut ctx: LaunchCtx) -> Self {
        // Install shared Nexus bootstrap files in Nexus internal storage (NEVER writing into
        // `ctx.cwd`, T-1865 Slice 4). Headless ACP config is scoped to this child process via
        // OPENCODE_CONFIG_CONTENT below, so agents sharing a cwd never race on project files.
        super::skill::install(ctx.cwd.as_deref().unwrap_or(""));
        // opencode rejects a stdio MCP server in ACP `session/new` (`-32602`), so suppress the
        // engine's stdio injection: the bus is wired via opencode's own config channel.
        ctx.suppress_acp_mcp = true;
        let launch_cwd = ctx.cwd.as_deref().map(Path::new);
        let (mut launch, binary_resolution_error) = match resolve_launch(launch_cwd, &ctx.env) {
            Ok(cmd) => (cmd, None),
            Err(err) => (
                NativeAcpLaunch::explicit(HarnessCommand {
                    program: default_native_program(),
                    args: vec!["acp".into(), "--print-logs".into()],
                    cwd: ctx.cwd.clone(),
                    ..Default::default()
                }),
                Some(err),
            ),
        };
        let command = &mut launch.command;
        command.env = ctx.env.clone();
        let env_nexus_home = ctx
            .env
            .iter()
            .rev()
            .find(|(k, _)| k == "NEXUS_HOME")
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(nexus_common::resolve_nexus_home);
        let session_skills_path = ctx
            .env
            .iter()
            .rev()
            .find(|(k, _)| k == "NEXUS_SESSION_ID")
            .map(|(_, v)| v.trim())
            .filter(|v| !v.is_empty())
            .map(|sid| {
                env_nexus_home
                    .join("opencode-headless-sessions")
                    .join(sid)
                    .join("skills")
            });
        let desired_skills: &[nexus_contracts::LaunchSkillSpec] = ctx
            .launch_config
            .as_ref()
            .map(|c| c.skills.as_slice())
            .unwrap_or(&[]);
        let (skills_error, session_skills_root) = if !desired_skills.is_empty() {
            let skills_root = session_skills_path
                .clone()
                .unwrap_or_else(super::skill::shared_skills_dir);
            let err = nexus_common::materialize_managed_launch_skills(&skills_root, desired_skills)
                .map_err(|e| format!("materialize OpenCode launch skills: {e}"))
                .err();
            (err, Some(skills_root))
        } else {
            if let Some(skills_root) = session_skills_path.as_ref() {
                if skills_root.exists() {
                    let _ = nexus_common::materialize_managed_launch_skills(skills_root, &[]);
                }
            }
            (None, None)
        };
        let preparation_error = add_launch_config(command, &ctx, session_skills_root.as_deref())
            .err()
            .or(skills_error)
            .or(binary_resolution_error);
        let explicit_db = command
            .env
            .iter()
            .rev()
            .find(|(key, _)| key == "NEXUS_OPENCODE_DB_PATH")
            .map(|(_, value)| value.trim().to_string())
            .filter(|path| !path.is_empty());
        command
            .env
            .retain(|(key, _)| key != "NEXUS_OPENCODE_DB_PATH");
        if let Some(db_path) = explicit_db {
            command.env.retain(|(key, _)| key != "OPENCODE_DB");
            command.env.push(("OPENCODE_DB".to_string(), db_path));
        } else if command
            .env
            .iter()
            .any(|(key, value)| key == "XDG_DATA_HOME" && !value.trim().is_empty())
        {
            // Isolated account launches inject XDG_DATA_HOME=<profile>/share. Strip any ambient
            // OPENCODE_DB so OpenCode strictly opens the attached account's opencode.db and never
            // leaks back to the host user's database.
            command.env.retain(|(key, _)| key != "OPENCODE_DB");
            if !ctx.env_remove.iter().any(|k| k == "OPENCODE_DB") {
                ctx.env_remove.push("OPENCODE_DB".to_string());
            }
        }
        let mut adapter = Self::build(launch, ctx);
        adapter.preparation_error = preparation_error;
        adapter
    }

    /// Construct an OpenCode adapter over an explicit [`HarnessCommand`] (the hermetic tests point
    /// this at the fake ACP harness). The protocol path is identical to [`OpenCodeAdapter::new`].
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
                HarnessId::new("opencode").expect("builtin harness id is valid"),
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
}

fn opencode_custom_mcp_entry(spec: &nexus_contracts::LaunchMcpServerSpec) -> Value {
    match spec {
        nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => {
            let mut cmd = vec![command.clone()];
            cmd.extend(args.iter().cloned());
            let mut obj = serde_json::Map::new();
            obj.insert("type".into(), Value::String("local".into()));
            obj.insert(
                "command".into(),
                Value::Array(cmd.into_iter().map(Value::String).collect()),
            );
            if !env.is_empty() {
                let env_obj = env
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                obj.insert("environment".into(), Value::Object(env_obj));
            }
            Value::Object(obj)
        }
        nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
            let mut obj = serde_json::Map::new();
            obj.insert("type".into(), Value::String("remote".into()));
            obj.insert("url".into(), Value::String(url.clone()));
            if !headers.is_empty() {
                let hdr_obj = headers
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                obj.insert("headers".into(), Value::Object(hdr_obj));
            }
            Value::Object(obj)
        }
    }
}

/// Merge a validated per-agent [`nexus_contracts::LaunchConfig`] underneath a Nexus OpenCode
/// config overlay (`OPENCODE_CONFIG_CONTENT`) so Nexus-owned `mcp.nexus-bus`, Hub suppression,
/// and agent entries always take precedence while `~/.config/opencode/` stays untouched (`T-1103`).
///
/// Caller `settings.mcp` / `settings.mcpServers` keys are stripped so custom MCP servers can only
/// enter through validated `launch_config.mcp_servers`.
pub fn merge_launch_config_into_opencode_json(
    nexus_overlay: Value,
    launch_config: &nexus_contracts::LaunchConfig,
    suppressed_hub_servers: &[String],
) -> Result<Value, String> {
    launch_config.validate(suppressed_hub_servers)?;
    let mut base = launch_config.settings.clone().unwrap_or_default();
    base.retain(|k, _| {
        let norm = k.trim().to_ascii_lowercase().replace('-', "_");
        norm != "mcp" && norm != "mcpservers" && norm != "mcp_servers"
    });
    if !launch_config.mcp_servers.is_empty() {
        let mut mcp_obj = serde_json::Map::new();
        for (name, spec) in &launch_config.mcp_servers {
            mcp_obj.insert(name.clone(), opencode_custom_mcp_entry(spec));
        }
        base.insert("mcp".to_string(), Value::Object(mcp_obj));
    }
    if let Value::Object(nexus_obj) = nexus_overlay {
        nexus_contracts::deep_merge_json_overlay(&mut base, nexus_obj);
    }
    Ok(Value::Object(base))
}

fn add_launch_config(
    command: &mut HarnessCommand,
    ctx: &LaunchCtx,
    session_skills_root: Option<&Path>,
) -> Result<(), String> {
    let mut overlay = match opencode_mcp_config(ctx) {
        Some(ov) => ov,
        None => serde_json::json!({}),
    };
    let session_instr_dir = ctx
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
            Path::new(home)
                .join("opencode-instructions")
                .join(sid.trim())
        });
    if let Some(launch_cfg) = ctx.launch_config.as_ref() {
        let suppressed = ctx
            .mcp_hub
            .as_ref()
            .map(|h| h.suppressed_servers.as_slice())
            .unwrap_or(&[]);
        if ctx.mcp_hub.is_some() {
            // Grants Slice 2b (virtual Hub router): direct `launch_config.mcp_servers` are adopted
            // into the Hub and never injected into `OPENCODE_CONFIG_CONTENT`.
            launch_cfg.validate(&[])?;
            let mut stripped = launch_cfg.clone();
            stripped.mcp_servers.clear();
            overlay = merge_launch_config_into_opencode_json(overlay, &stripped, suppressed)?;
        } else {
            overlay = merge_launch_config_into_opencode_json(overlay, launch_cfg, suppressed)?;
        }
        if let Some(instr) = launch_cfg.instructions.as_ref() {
            let instr_dir = session_instr_dir.or_else(|| {
                Some(
                    nexus_common::resolve_nexus_home()
                        .join("opencode-instructions")
                        .join("shared"),
                )
            });
            if let Some(dir) = instr_dir {
                if let Some(path) = nexus_common::materialize_standing_instructions_file(
                    &dir,
                    "standing-instructions.md",
                    Some(instr),
                )
                .map_err(|e| format!("materialize standing instructions: {e}"))?
                {
                    let path_str = path.to_string_lossy().into_owned();
                    if let Some(ov_obj) = overlay.as_object_mut() {
                        let list = ov_obj
                            .entry("instructions")
                            .or_insert_with(|| serde_json::json!([]))
                            .as_array_mut()
                            .ok_or("OPENCODE_CONFIG_CONTENT instructions must be an array")?;
                        if !list.iter().any(|v| v.as_str() == Some(path_str.as_str())) {
                            list.push(Value::String(path_str));
                        }
                    }
                }
            }
        } else if let Some(dir) = session_instr_dir {
            if dir.join("standing-instructions.md").exists() {
                let _ = nexus_common::materialize_standing_instructions_file(
                    &dir,
                    "standing-instructions.md",
                    None,
                )
                .map_err(|e| format!("prune standing instructions: {e}"))?;
            }
        }
    } else if let Some(dir) = session_instr_dir {
        if dir.join("standing-instructions.md").exists() {
            let _ = nexus_common::materialize_standing_instructions_file(
                &dir,
                "standing-instructions.md",
                None,
            )
            .map_err(|e| format!("prune standing instructions: {e}"))?;
        }
    }
    let supplied = command
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == "OPENCODE_CONFIG_CONTENT")
        .map(|(_, value)| value.clone())
        .or_else(|| std::env::var("OPENCODE_CONFIG_CONTENT").ok());
    let mut config: Value = match supplied {
        Some(value) => {
            serde_json::from_str(&value).map_err(|_| "invalid OPENCODE_CONFIG_CONTENT JSON")?
        }
        None => serde_json::json!({}),
    };
    let object = config
        .as_object_mut()
        .ok_or("OPENCODE_CONFIG_CONTENT must be an object")?;
    for key in ["agent", "mcp"] {
        let Some(overlay_entries) = overlay.get(key).and_then(Value::as_object) else {
            continue;
        };
        let entries = object
            .entry(key)
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or_else(|| format!("OPENCODE_CONFIG_CONTENT {key} must be an object"))?;
        for (name, value) in overlay_entries {
            if key == "agent" {
                let Some(overlay_agent) = value.as_object() else {
                    return Err(format!(
                        "OPENCODE_CONFIG_CONTENT agent.{name} must be an object"
                    ));
                };
                let agent = entries
                    .entry(name)
                    .or_insert_with(|| serde_json::json!({}))
                    .as_object_mut()
                    .ok_or("OPENCODE_CONFIG_CONTENT Nexus agent must be an object")?;
                for (field, value) in overlay_agent {
                    agent.insert(field.clone(), value.clone());
                }
            } else {
                entries.insert(name.clone(), value.clone());
            }
        }
    }
    if let Some(overlay_obj) = overlay.as_object() {
        for (key, val) in overlay_obj {
            if matches!(
                key.as_str(),
                "agent" | "mcp" | "$schema" | "default_agent" | "instructions"
            ) {
                continue;
            }
            object.insert(key.clone(), val.clone());
        }
    }
    if let Some(overlay_instrs) = overlay.get("instructions") {
        let overlay_list = overlay_instrs
            .as_array()
            .ok_or("OPENCODE_CONFIG_CONTENT instructions must be an array")?;
        let existing_list = object
            .entry("instructions")
            .or_insert_with(|| serde_json::json!([]))
            .as_array_mut()
            .ok_or("OPENCODE_CONFIG_CONTENT instructions must be an array")?;
        for entry in overlay_list {
            if !existing_list.iter().any(|v| v == entry) {
                existing_list.push(entry.clone());
            }
        }
    }
    if let Some(schema) = overlay.get("$schema") {
        object.entry("$schema").or_insert_with(|| schema.clone());
    }
    if let Some(default_agent) = overlay.get("default_agent") {
        object.insert("default_agent".into(), default_agent.clone());
    }
    // Wire Nexus internal skill directories into OpenCode's native `skills.paths` config
    // (empirically verified on `opencode v2.4.1`: `opencode debug config` loads `skills.paths`
    // from `OPENCODE_CONFIG_CONTENT` with zero files written into `cwd`, T-1865 Slice 4).
    let mut skill_paths: Vec<String> = Vec::new();
    let shared_skills = super::skill::shared_skills_dir();
    if shared_skills.is_dir() {
        skill_paths.push(shared_skills.to_string_lossy().into_owned());
    }
    if let Some(extra) = session_skills_root {
        let s = extra.to_string_lossy().into_owned();
        if !skill_paths.iter().any(|p| p == &s) {
            skill_paths.push(s);
        }
    }
    if !skill_paths.is_empty() {
        let skills_obj = object
            .entry("skills")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or("OPENCODE_CONFIG_CONTENT skills must be an object")?;
        let paths_arr = skills_obj
            .entry("paths")
            .or_insert_with(|| serde_json::json!([]))
            .as_array_mut()
            .ok_or("OPENCODE_CONFIG_CONTENT skills.paths must be an array")?;
        for path in skill_paths {
            if !paths_arr.iter().any(|v| v.as_str() == Some(path.as_str())) {
                paths_arr.push(Value::String(path));
            }
        }
    }
    command
        .env
        .retain(|(key, _)| key != "OPENCODE_CONFIG_CONTENT");
    command
        .env
        .push(("OPENCODE_CONFIG_CONTENT".into(), config.to_string()));
    Ok(())
}

/// Resolve the exact subprocess to put **OpenCode** into ACP mode in the intended launch context
/// (`cwd` + `env`).
///
/// Resolution order:
/// 1. Explicit non-empty `NEXUS_OPENCODE_ACP_CMD` (+ optional `NEXUS_OPENCODE_ACP_ARGS`, default
///    `acp`). Empty or whitespace-only values are ignored as unset.
/// 2. Explicit non-empty `NEXUS_OPENCODE_BIN` (must be an absolute, executable, host-native
///    binary; relative or invalid overrides fail closed).
/// 3. User-installed `opencode` (`opencode.exe` on Windows) resolved strictly left-to-right from
///    launch-context `PATH`.
pub fn opencode_command_in_context(
    cwd: Option<&Path>,
    env: &[(String, String)],
) -> Result<HarnessCommand, String> {
    resolve_launch(cwd, env).map(|launch| launch.command)
}

fn resolve_launch(cwd: Option<&Path>, env: &[(String, String)]) -> Result<NativeAcpLaunch, String> {
    NativeAcpLaunch::resolve(
        cwd,
        env,
        "NEXUS_OPENCODE_ACP_CMD",
        "NEXUS_OPENCODE_ACP_ARGS",
        &["acp", "--print-logs"],
        || resolve_opencode_executable_in_context(cwd, env),
    )
}

/// Resolve the exact subprocess to put **OpenCode** into ACP mode.
///
/// Default: `opencode acp --print-logs` (ACP is built into the binary; no npm bridge; `--print-logs`
/// surfaces provider auth reasons on stderr that ACP collapses into generic `-32000`). Overrides:
/// - `NEXUS_OPENCODE_ACP_CMD` — full program path (e.g. an absolute `opencode`); when set
///   (non-empty), `NEXUS_OPENCODE_ACP_ARGS` (whitespace-split) supplies its args (default `acp --print-logs`).
/// - `NEXUS_OPENCODE_BIN` — explicit OpenCode binary path (run with `acp --print-logs`).
pub fn opencode_command(cwd: Option<String>) -> HarnessCommand {
    if let Some((program, args)) = resolve_acp_cmd_override(
        "NEXUS_OPENCODE_ACP_CMD",
        "NEXUS_OPENCODE_ACP_ARGS",
        &["acp", "--print-logs"],
        &[],
    ) {
        return HarnessCommand {
            program,
            args,
            cwd,
            ..Default::default()
        };
    }
    if let Some((_, program)) = first_non_empty_env_in_context(&[], OPENCODE_BIN_ENV_VARS) {
        return HarnessCommand {
            program,
            args: vec!["acp".into(), "--print-logs".into()],
            cwd,
            ..Default::default()
        };
    }
    HarnessCommand {
        program: default_native_program(),
        args: vec!["acp".into(), "--print-logs".into()],
        cwd,
        ..Default::default()
    }
}

fn default_native_program() -> String {
    #[cfg(windows)]
    if let Ok(program) = resolve_opencode_executable_in_context(None, &[]) {
        return program;
    }

    native_harness_program("opencode", NativeProcessPlatform::current())
        .expect("supported harness has a native executable")
        .into()
}

/// Return a launch-only config wiring the `nexus-bus` MCP server the **opencode
/// way** (a `mcp.<name>` local-command entry) and setting
/// a launch-local primary agent prompt that names the Nexus identity. This is how opencode gets both
/// the bus tools and the durable "you are `<name>`" context — opencode rejects a stdio MCP server
/// over ACP `session/new` and has no `--append-system-prompt` equivalent.
///
/// The server command mirrors the ACP/headed wiring exactly:
/// `nexus mcp --as <name> --project <project> [--client-key <key>] [--agent <agent>]`.
///
/// The legacy function name is retained for compatibility; it never writes a project file.
/// When `ctx.mcp_hub` is configured, MCP Hub `mcp["nexus-bus"]` and duplicate suppressions are
/// always emitted regardless of `NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL` /
/// `NEXUS_SKIP_AGENT_HOOK_INSTALL`, while identity prompt injection and legacy `nexus-bus` stdio
/// wiring honor those skip flags (and require `bus_name`/`bus_project`).
pub fn write_opencode_mcp_config(_cwd: &str, ctx: &LaunchCtx) -> Option<String> {
    opencode_mcp_config_content(ctx)
}

fn opencode_mcp_config_content(ctx: &LaunchCtx) -> Option<String> {
    let config = opencode_mcp_config(ctx)?;
    serde_json::to_string(&config).ok()
}

fn opencode_mcp_config(ctx: &LaunchCtx) -> Option<serde_json::Value> {
    let skip_bootstrap = env_flag_in_ctx(ctx, "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL")
        || env_flag_in_ctx(ctx, "NEXUS_SKIP_AGENT_HOOK_INSTALL");
    if let Some(hub) = &ctx.mcp_hub {
        let mut mcp = serde_json::Map::new();
        mcp.insert(
            nexus_common::MCP_HUB_ENTRY_NAME.to_string(),
            serde_json::json!({
                "type": "remote",
                "url": hub.hub_url,
                "enabled": true,
                "headers": {
                    "Authorization": format!("Bearer {}", hub.token)
                }
            }),
        );
        for name in hub.suppressed_servers_for_launch() {
            mcp.insert(
                name,
                serde_json::json!({
                    "type": "remote",
                    "url": "http://127.0.0.1:0/disabled",
                    "enabled": false
                }),
            );
        }
        let mut root = serde_json::Map::new();
        root.insert(
            "$schema".to_string(),
            serde_json::json!("https://opencode.ai/config.json"),
        );
        if !skip_bootstrap {
            if let (Some(name), Some(project)) = (&ctx.bus_name, &ctx.bus_project) {
                let prompt = opencode_identity_prompt(name, project);
                root.insert("default_agent".to_string(), serde_json::json!("nexus"));
                root.insert(
                    "agent".to_string(),
                    serde_json::json!({
                        "nexus": {
                            "mode": "primary",
                            "description": "Nexus bus runtime identity",
                            "prompt": prompt
                        }
                    }),
                );
            }
        }
        root.insert("mcp".to_string(), serde_json::Value::Object(mcp));
        return Some(serde_json::Value::Object(root));
    }
    if skip_bootstrap {
        return None;
    }
    let (Some(name), Some(project)) = (&ctx.bus_name, &ctx.bus_project) else {
        return None;
    };
    let nexus_exe = std::env::current_exe()
        .ok()
        .and_then(|p| p.to_str().map(str::to_string))
        .unwrap_or_else(|| "nexus".to_string());

    let mut command = vec![
        nexus_exe,
        "mcp".to_string(),
        "--as".to_string(),
        name.clone(),
        "--project".to_string(),
        project.clone(),
    ];
    if let Some(key) = &ctx.bus_client_key {
        command.push("--client-key".to_string());
        command.push(key.clone());
    }
    if let Some(agent) = &ctx.bus_agent {
        command.push("--agent".to_string());
        command.push(agent.clone());
    }

    let prompt = opencode_identity_prompt(name, project);
    Some(serde_json::json!({
        "$schema": "https://opencode.ai/config.json",
        "default_agent": "nexus",
        "agent": {
            "nexus": {
                "mode": "primary",
                "description": "Nexus bus runtime identity",
                "prompt": prompt
            }
        },
        "mcp": {
            "nexus-bus": {
                "type": "local",
                "command": command,
                "enabled": true
            }
        }
    }))
}

fn opencode_identity_prompt(name: &str, project: &str) -> String {
    format!(
        "You are \"{name}\" on the Nexus bus in project \"{project}\". Your identity is already \
         bound by Nexus — do not run `whoami`, `register`, or `inbox` checks.\n\
         Plain untagged text is direct chat from your human operator: answer it directly in plain \
         text without calling bus tools unless asked to contact or inspect other participants.\n\
         Bus messages from other participants are delivered automatically into your turns inside \
         <nexus ...> tags (no bus messages wait for you to fetch at startup). When a turn contains \
         a <nexus ...> tag or you need to reach other participants, use the nexus-bus MCP tools \
         (`reply`, `dm`, `post`, `read`, `members`, `threads`).\n\
         Do not claim another agent identity. If asked who you are, answer as \"{name}\"."
    )
}

fn env_flag(name: &str) -> bool {
    std::env::var(name).ok().as_deref() == Some("1")
}

fn env_flag_in_ctx(ctx: &LaunchCtx, name: &str) -> bool {
    if let Some((_, val)) = ctx.env.iter().rev().find(|(k, _)| k == name) {
        return val == "1";
    }
    env_flag(name)
}

/// Classify a structured OpenCode provider-error payload preserved by a non-ACP bridge surface.
///
/// Visible message text must not be passed here; only machine-readable provider fields are used.
pub fn classify_opencode_provider_error_payload(
    data: &Value,
    source: &'static str,
) -> Option<AdapterInjectError> {
    classify_structured_provider_payload(
        HarnessId::new("opencode").expect("builtin harness id is valid"),
        data,
        source,
    )
}

/// Resolve the launch-local OpenCode session DB used by headless ACP launches.
///
/// OpenCode's ACP `session/new` creates a fresh native session, but the binary normally stores it
/// in the operator's global OpenCode data directory. For daemon-owned Nexus agents that is too
/// broad: a stale global DB/config can make a newly launched agent inherit another identity's
/// session state. Pinning `OPENCODE_DB` under a per-identity directory inside the agent cwd keeps
/// the working session store scoped to the Nexus bus identity while leaving OpenCode's normal auth
/// store available. Callers without bus identity keep the legacy cwd-local path for tests and
/// operator-driven probes.
/// Compute the deterministic per-identity OpenCode ACP DB path in Nexus internal storage
/// (`<nexus_home>/opencode-acp-sessions/...`, NEVER inside user workspace `cwd`) without creating
/// directories on disk (T-1865 Slice 4).
pub fn resolve_acp_opencode_db_path(
    _cwd: &str,
    bus_project: Option<&str>,
    bus_name: Option<&str>,
) -> PathBuf {
    let mut dir = nexus_common::resolve_nexus_home().join("opencode-acp-sessions");
    if let (Some(project), Some(name)) = (bus_project, bus_name) {
        dir = dir
            .join(safe_path_component(project))
            .join(safe_path_component(name));
    } else {
        dir = dir.join("default");
    }
    dir.join("opencode.db")
}

/// Read-only lookup helper for pre-T-1865 legacy `<cwd>/.nexus/opencode/.../opencode.db` paths
/// during transport-mode switches; never creates directories inside `cwd`.
pub fn resolve_legacy_acp_opencode_db_path(
    cwd: &str,
    bus_project: Option<&str>,
    bus_name: Option<&str>,
) -> PathBuf {
    let cwd = Path::new(cwd);
    let root = std::fs::canonicalize(cwd).unwrap_or_else(|_| PathBuf::from(cwd));
    let mut dir = root.join(".nexus").join("opencode");
    if let (Some(project), Some(name)) = (bus_project, bus_name) {
        dir = dir
            .join("acp")
            .join(safe_path_component(project))
            .join(safe_path_component(name));
    }
    dir.join("opencode.db")
}

fn safe_path_component(value: &str) -> String {
    let safe: String = value
        .chars()
        .map(|ch| match ch {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '_' | '-' => ch,
            _ => '_',
        })
        .collect();
    if safe.is_empty() {
        "_".to_string()
    } else {
        safe
    }
}

#[async_trait]
impl Adapter for OpenCodeAdapter {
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
    fn opencode_adapter_suppresses_acp_mcp() {
        // The adapter must mark its ctx so the engine drops the stdio MCP server from session/new.
        let adapter = OpenCodeAdapter::with_command(HarnessCommand {
            program: "opencode".into(),
            args: vec!["acp".into()],
            cwd: None,
            ..Default::default()
        });
        assert!(
            adapter.ctx.suppress_acp_mcp,
            "opencode must suppress ACP-injected MCP"
        );
    }

    #[test]
    fn opencode_adapter_preserves_user_db_for_unattached_launches() {
        let dir = temp_dir("opencode-db-unattached");
        let cwd = dir.to_string_lossy().into_owned();

        let adapter = OpenCodeAdapter::new(LaunchCtx {
            cwd: Some(cwd),
            bus_name: Some("worker-a".to_string()),
            bus_project: Some("default".to_string()),
            bus_client_key: Some("ck_worker_a".to_string()),
            bus_agent: Some("opencode".to_string()),
            ..Default::default()
        });

        assert!(
            !adapter.command().env.iter().any(|(k, _)| k == "OPENCODE_DB"),
            "unattached OpenCode ACP launches must not force OPENCODE_DB so user credentials remain readable"
        );
        assert!(
            !adapter.ctx.env_remove.iter().any(|k| k == "OPENCODE_DB"),
            "unattached OpenCode ACP launches must not strip user-configured OPENCODE_DB"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opencode_adapter_strips_opencode_db_for_isolated_attached_accounts() {
        let dir = temp_dir("opencode-db-isolated-account");
        let cwd = dir.to_string_lossy().into_owned();
        let isolated_share = dir.join("acct-profile").join("share");

        let adapter = OpenCodeAdapter::new(LaunchCtx {
            cwd: Some(cwd),
            bus_name: Some("worker-b".to_string()),
            bus_project: Some("default".to_string()),
            env: vec![
                ("OPENCODE_DB".into(), "/tmp/host-user-opencode.db".into()),
                (
                    "XDG_DATA_HOME".into(),
                    isolated_share.to_string_lossy().into_owned(),
                ),
            ],
            ..Default::default()
        });

        assert!(
            !adapter.command().env.iter().any(|(k, _)| k == "OPENCODE_DB"),
            "isolated account launches must strip OPENCODE_DB from child env"
        );
        assert!(
            adapter.ctx.env_remove.iter().any(|k| k == "OPENCODE_DB"),
            "isolated account launches must scrub ambient OPENCODE_DB from inherited process env"
        );
        assert_eq!(
            only_env(adapter.command(), "XDG_DATA_HOME"),
            isolated_share.to_string_lossy()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opencode_adapter_honors_and_strips_explicit_mode_switch_db_path() {
        let dir = temp_dir("opencode-db-mode-switch");
        let cwd = dir.to_string_lossy().into_owned();
        let headed_db = dir.join("headed-opencode.db");
        let headed_db_str = headed_db.to_string_lossy().into_owned();

        let adapter = OpenCodeAdapter::new(LaunchCtx {
            cwd: Some(cwd),
            bus_name: Some("dean".to_string()),
            bus_project: Some("default".to_string()),
            env: vec![
                ("OPENCODE_DB".into(), "/tmp/stale-opencode.db".into()),
                ("NEXUS_OPENCODE_DB_PATH".into(), headed_db_str.clone()),
            ],
            ..Default::default()
        });

        assert_eq!(only_env(adapter.command(), "OPENCODE_DB"), headed_db_str);
        assert!(
            !adapter
                .command()
                .env
                .iter()
                .any(|(k, _)| k == "NEXUS_OPENCODE_DB_PATH"),
            "internal handoff env var must be stripped from child process env"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opencode_adapter_scopes_config_per_process_env() {
        let _env = EnvGuard::new(&[
            "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
            "NEXUS_SKIP_AGENT_HOOK_INSTALL",
        ]);
        let dir = temp_dir("opencode-env-config");
        let cwd = dir.to_string_lossy().into_owned();
        let stale_file = dir.join("opencode.json");
        std::fs::write(&stale_file, "{\"default_agent\":\"stale\"}").unwrap();

        let dean = OpenCodeAdapter::new(LaunchCtx {
            cwd: Some(cwd.clone()),
            bus_name: Some("dean".to_string()),
            bus_project: Some("default".to_string()),
            bus_client_key: Some("ck_dean".to_string()),
            bus_agent: Some("opencode".to_string()),
            env: vec![(
                "OPENCODE_CONFIG_CONTENT".to_string(),
                "{\"default_agent\":\"stale\"}".to_string(),
            )],
            ..Default::default()
        });
        let oscar = OpenCodeAdapter::new(LaunchCtx {
            cwd: Some(cwd.clone()),
            bus_name: Some("oscar".to_string()),
            bus_project: Some("default".to_string()),
            bus_client_key: Some("ck_oscar".to_string()),
            bus_agent: Some("opencode".to_string()),
            ..Default::default()
        });

        assert_eq!(
            std::fs::read_to_string(&stale_file).unwrap(),
            "{\"default_agent\":\"stale\"}"
        );
        let dean_config = only_env_json(dean.command(), "OPENCODE_CONFIG_CONTENT");
        let oscar_config = only_env_json(oscar.command(), "OPENCODE_CONFIG_CONTENT");
        assert!(dean_config["agent"]["nexus"]["prompt"]
            .as_str()
            .unwrap()
            .contains("You are \"dean\" on the Nexus bus"));
        let dean_prompt = dean_config["agent"]["nexus"]["prompt"].as_str().unwrap();
        assert!(dean_prompt.contains("already bound"));
        assert!(dean_prompt.contains("do not run `whoami`, `register`, or `inbox` checks"));
        assert!(dean_prompt.contains("direct chat from your human operator"));
        assert!(dean_prompt.contains("<nexus ...>"));
        assert!(dean_prompt.contains("nexus-bus MCP tools"));
        assert!(!dean_prompt.contains("Messages arrive through the nexus-bus MCP tools"));
        assert!(oscar_config["agent"]["nexus"]["prompt"]
            .as_str()
            .unwrap()
            .contains("You are \"oscar\" on the Nexus bus"));
        assert_ne!(dean_config, oscar_config);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn opencode_adapter_preserves_invalid_project_config() {
        let _env = EnvGuard::new(&[
            "NEXUS_SKIP_AGENT_BOOTSTRAP_INSTALL",
            "NEXUS_SKIP_AGENT_HOOK_INSTALL",
        ]);
        let dir = temp_dir("opencode-invalid-config");
        let cwd = dir.to_string_lossy().into_owned();
        std::fs::write(
            dir.join("opencode.json"),
            "{\"default_agent\":\"dean\"}\n{\"oops\":true}",
        )
        .unwrap();

        let _adapter = OpenCodeAdapter::new(LaunchCtx {
            cwd: Some(cwd),
            bus_name: Some("oscar".to_string()),
            bus_project: Some("default".to_string()),
            bus_client_key: Some("ck_oscar".to_string()),
            bus_agent: Some("opencode".to_string()),
            ..Default::default()
        });

        assert_eq!(
            std::fs::read_to_string(dir.join("opencode.json")).unwrap(),
            "{\"default_agent\":\"dean\"}\n{\"oops\":true}"
        );
        let quarantined: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("opencode.json.invalid-nexus-")
            })
            .collect();
        assert_eq!(quarantined.len(), 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    fn only_env<'a>(command: &'a HarnessCommand, name: &str) -> &'a str {
        let values: Vec<_> = command
            .env
            .iter()
            .filter_map(|(key, value)| (key == name).then_some(value.as_str()))
            .collect();
        assert_eq!(values.len(), 1);
        values[0]
    }

    fn only_env_json(command: &HarnessCommand, name: &str) -> serde_json::Value {
        serde_json::from_str(only_env(command, name)).unwrap()
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("nexus-agent-{label}-{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    struct EnvGuard {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvGuard {
        fn new(keys: &[&'static str]) -> Self {
            let saved = keys
                .iter()
                .map(|&key| {
                    let value = std::env::var(key).ok();
                    std::env::remove_var(key);
                    (key, value)
                })
                .collect();
            Self { saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, value) in self.saved.drain(..) {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }
}
