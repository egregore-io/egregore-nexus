//! Per-runtime bridge directory and launch-local Claude settings.
//!
//! Claude's headed path does not have a Codex-style app-server socket. The native bridge uses
//! launch-local Claude hooks and append-only JSONL files under Nexus state so the daemon can later
//! forward structured activity without scraping the terminal.

use std::path::{Path, PathBuf};

use nexus_contracts::SessionId;
use serde_json::{json, Value};

use super::hooks;

/// File layout for one Claude native bridge runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeNativeBridgePaths {
    pub bridge_dir: PathBuf,
    pub settings_path: PathBuf,
    pub hook_log_path: PathBuf,
    pub message_delta_log_path: PathBuf,
    pub identity_path: PathBuf,
    pub statusline_path: PathBuf,
}

impl ClaudeNativeBridgePaths {
    /// Construct paths under the Nexus state root for `runtime_id`.
    pub fn new(state_root: &Path, runtime_id: &SessionId) -> Self {
        Self::from_bridge_dir(bridge_dir(state_root, runtime_id))
    }

    /// Construct bridge paths rooted at an explicit `bridge_dir`.
    pub fn from_bridge_dir(bridge_dir: PathBuf) -> Self {
        Self {
            settings_path: bridge_dir.join("settings.json"),
            hook_log_path: hooks::hook_log_path(&bridge_dir),
            message_delta_log_path: hooks::message_delta_log_path(&bridge_dir),
            identity_path: hooks::identity_path(&bridge_dir),
            statusline_path: hooks::statusline_path(&bridge_dir),
            bridge_dir,
        }
    }

    /// Launch-local `0600` MCP Hub config file path (`<bridge_dir>/mcp-config.json`).
    pub fn mcp_config_path(&self) -> PathBuf {
        self.bridge_dir.join("mcp-config.json")
    }
}

/// Deterministic bridge directory for a headed Claude runtime.
pub fn bridge_dir(state_root: &Path, runtime_id: &SessionId) -> PathBuf {
    state_root
        .join("claude-sessions")
        .join(runtime_id.0.as_str())
        .join("bridge")
}

/// Build the launch-local Claude settings JSON for the bridge.
pub fn launch_settings(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    project: &str,
    nexus_exe: &str,
) -> Value {
    launch_settings_with_identity(paths, name, project, nexus_exe, "", "")
}

/// Discover any user or project `statusLine` command in Claude Code's normal settings layers so
/// Nexus's launch-local `statusLine` capture can chain it instead of clobbering the user's footer.
pub fn discover_user_statusline_command(
    cwd: Option<&Path>,
    claude_config_dir: Option<&Path>,
    home: Option<&Path>,
) -> Option<String> {
    let mut candidates = Vec::new();
    if let Some(cwd) = cwd {
        candidates.push(cwd.join(".claude").join("settings.local.json"));
        candidates.push(cwd.join(".claude").join("settings.json"));
    }
    if let Some(dir) = claude_config_dir {
        candidates.push(dir.join("settings.json"));
    } else if let Some(home) = home {
        candidates.push(home.join(".claude").join("settings.json"));
    }
    for path in candidates {
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        let Some(sl) = value.get("statusLine").and_then(Value::as_object) else {
            continue;
        };
        if sl.get("type").and_then(Value::as_str) != Some("command") {
            continue;
        }
        let Some(cmd) = sl
            .get("command")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|c| !c.is_empty())
        else {
            continue;
        };
        if cmd.contains("NEXUS_CLAUDE_STATUSLINE_PATH") {
            continue;
        }
        return Some(cmd.to_owned());
    }
    None
}

/// Build launch-local Claude settings with an explicit Nexus runtime identity for the MCP server.
///
/// Empty `client_key`/`agent` preserves the legacy local shape. Daemon-owned headed launches pass
/// both values so the MCP command is authenticated as this runtime rather than by ambient shell env.
pub fn launch_settings_with_identity(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> Value {
    launch_settings_with_identity_and_statusline(
        paths, name, project, nexus_exe, client_key, agent, None,
    )
}

/// Build launch-local Claude settings with explicit Nexus runtime identity and an optional user
/// `statusLine` command to chain after capturing context-window and rate-limit telemetry.
pub fn launch_settings_with_identity_and_statusline(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    chain_statusline: Option<&str>,
) -> Value {
    launch_settings_with_mcp_hub_and_statusline(
        paths,
        None,
        name,
        project,
        nexus_exe,
        client_key,
        agent,
        chain_statusline,
    )
}

/// Build launch-local Claude settings; when `mcp_hub` is `Some`, `"mcpServers"` is omitted so
/// Claude receives `"nexus-bus"` from `--mcp-config <bridge_dir>/mcp-config.json` and suppresses
/// migrated global/project duplicates via `deniedMcpServers`, `disabledMcpjsonServers`, and
/// `enabledPlugins` while leaving user-owned non-hub MCP servers untouched.
#[allow(clippy::too_many_arguments)]
pub fn launch_settings_with_mcp_hub_and_statusline(
    paths: &ClaudeNativeBridgePaths,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    chain_statusline: Option<&str>,
) -> Value {
    if let Some(hub) = mcp_hub {
        let mut settings = json!({
            "hooks": hooks::settings_hooks(&paths.bridge_dir),
            "statusLine": {
                "type": "command",
                "command": hooks::statusline_command(&paths.bridge_dir, chain_statusline)
            }
        });
        if let Some(obj) = settings.as_object_mut() {
            let _ = crate::headed::apply_mcp_hub_settings(obj, hub);
        }
        return settings;
    }
    let mut mcp_args = vec![
        "mcp".to_string(),
        "--as".to_string(),
        name.to_string(),
        "--project".to_string(),
        project.to_string(),
    ];
    if !client_key.is_empty() {
        mcp_args.push("--client-key".to_string());
        mcp_args.push(client_key.to_string());
    }
    if !agent.is_empty() {
        mcp_args.push("--agent".to_string());
        mcp_args.push(agent.to_string());
    }
    json!({
        "hooks": hooks::settings_hooks(&paths.bridge_dir),
        "statusLine": {
            "type": "command",
            "command": hooks::statusline_command(&paths.bridge_dir, chain_statusline)
        },
        "mcpServers": {
            "nexus-bus": {
                "command": nexus_exe,
                "args": mcp_args
            }
        }
    })
}

/// Atomically write the launch-local `0600` MCP Hub config file (`<bridge_dir>/mcp-config.json`).
pub fn write_mcp_hub_config(
    paths: &ClaudeNativeBridgePaths,
    hub: &nexus_common::McpHubLaunchConfig,
) -> std::io::Result<PathBuf> {
    write_mcp_hub_config_with_launch_config(paths, hub, None)
}

/// Atomically write the launch-local `0600` MCP Hub config file (`<bridge_dir>/mcp-config.json`),
/// optionally merging validated agent-local (non-Hub) `launch_config.mcp_servers` alongside
/// `"nexus-bus"` without ever allowing `"nexus-bus"` or active Hub-suppressed servers to be
/// overridden (`T-1103`).
pub fn write_mcp_hub_config_with_launch_config(
    paths: &ClaudeNativeBridgePaths,
    hub: &nexus_common::McpHubLaunchConfig,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> std::io::Result<PathBuf> {
    hub.validate()
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    if let Some(cfg) = launch_config {
        cfg.validate(&hub.suppressed_servers)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    }
    std::fs::create_dir_all(&paths.bridge_dir)?;
    let path = paths.mcp_config_path();
    let mut payload = crate::headed::mcp_hub_config_json(hub);
    if let Some(cfg) = launch_config {
        if let Some(servers) = payload.get_mut("mcpServers").and_then(Value::as_object_mut) {
            for (name, spec) in &cfg.mcp_servers {
                servers.insert(name.clone(), claude_mcp_server_spec_json(spec));
            }
        }
    }
    let body = serde_json::to_string_pretty(&payload)?;
    nexus_common::write_private_file_atomic(&path, &body)?;
    Ok(path)
}

fn claude_mcp_server_spec_json(spec: &nexus_contracts::LaunchMcpServerSpec) -> Value {
    match spec {
        nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => {
            let mut obj = serde_json::Map::new();
            obj.insert("command".into(), Value::String(command.clone()));
            if !args.is_empty() {
                obj.insert(
                    "args".into(),
                    Value::Array(args.iter().cloned().map(Value::String).collect()),
                );
            }
            if !env.is_empty() {
                let env_obj = env
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect();
                obj.insert("env".into(), Value::Object(env_obj));
            }
            Value::Object(obj)
        }
        nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
            let mut obj = serde_json::Map::new();
            obj.insert("type".into(), Value::String("http".into()));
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

/// Strip reserved Nexus-owned keys from caller-supplied Claude `launchConfig.settings` (`T-1103`).
///
/// Custom MCP servers must be declared through validated `launchConfig.mcpServers` (never smuggled
/// via `settings.mcpServers`, where they would bypass Hub suppression when `mcp_hub.is_some()`),
/// and caller `settings.env` may never overwrite `NEXUS_*` identity/token environment variables.
pub fn sanitize_caller_claude_settings(
    caller_settings: &serde_json::Map<String, Value>,
) -> serde_json::Map<String, Value> {
    let mut sanitized = caller_settings.clone();
    sanitized.retain(|key, _| {
        let norm = key.trim().to_ascii_lowercase().replace('-', "_");
        norm != "mcpservers" && norm != "mcp_servers"
    });
    if let Some(Value::Object(env_obj)) = sanitized.get_mut("env") {
        env_obj.retain(|k, _| !k.trim().to_ascii_uppercase().starts_with("NEXUS_"));
    }
    sanitized
}

/// Prepare the bridge directory and write launch-local Claude settings merged with optional
/// caller-supplied [`nexus_contracts::LaunchConfig`] (`T-1103`). Nexus-owned bridge keys
/// (`hooks`, `statusLine`, `mcpServers`, Hub suppression keys) always take precedence over
/// caller settings so agent config can never break hooks or bus connectivity.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_settings_with_launch_config(
    paths: &ClaudeNativeBridgePaths,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    cwd: Option<&Path>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> std::io::Result<Value> {
    let suppressed = mcp_hub
        .map(|h| h.suppressed_servers.as_slice())
        .unwrap_or(&[]);
    if let Some(cfg) = launch_config {
        cfg.validate(suppressed)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    }
    std::fs::create_dir_all(&paths.bridge_dir)?;
    if let Some(hub) = mcp_hub {
        write_mcp_hub_config_with_launch_config(paths, hub, launch_config)?;
    }
    let config_dir = std::env::var_os("CLAUDE_CONFIG_DIR").map(PathBuf::from);
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let chain = discover_user_statusline_command(cwd, config_dir.as_deref(), home.as_deref());
    let mut nexus_settings = launch_settings_with_mcp_hub_and_statusline(
        paths,
        mcp_hub,
        name,
        project,
        nexus_exe,
        client_key,
        agent,
        chain.as_deref(),
    );
    if mcp_hub.is_none() {
        if let Some(cfg) = launch_config {
            if let Some(servers) = nexus_settings
                .get_mut("mcpServers")
                .and_then(Value::as_object_mut)
            {
                for (sname, spec) in &cfg.mcp_servers {
                    servers.insert(sname.clone(), claude_mcp_server_spec_json(spec));
                }
            }
        }
    }
    let merged = if let Some(caller_settings) = launch_config.and_then(|c| c.settings.as_ref()) {
        let mut base = sanitize_caller_claude_settings(caller_settings);
        if let Value::Object(nexus_obj) = nexus_settings {
            nexus_contracts::deep_merge_json_overlay(&mut base, nexus_obj);
        }
        Value::Object(base)
    } else {
        nexus_settings
    };
    let body = serde_json::to_vec_pretty(&merged)?;
    nexus_common::write_private_file_atomic(&paths.settings_path, &body_to_str(&body)?)?;
    Ok(merged)
}

fn body_to_str(bytes: &[u8]) -> std::io::Result<&str> {
    std::str::from_utf8(bytes)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))
}

/// Materialize resolved launch-local skills into `<bridge_dir>/launch-skills-plugin/` so Claude
/// loads them via `--plugin-dir` without mutating `~/.claude/` or shared git repositories (`T-1103`).
pub fn materialize_launch_skills_plugin(
    paths: &ClaudeNativeBridgePaths,
    skills: &[nexus_contracts::LaunchSkillSpec],
) -> std::io::Result<Option<PathBuf>> {
    let plugin_dir = paths.bridge_dir.join("launch-skills-plugin");
    if let Ok(meta) = std::fs::symlink_metadata(&plugin_dir) {
        if meta.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing symlink launch-skills-plugin directory",
            ));
        }
        if meta.file_type().is_dir() {
            std::fs::remove_dir_all(&plugin_dir)?;
        }
    }
    if skills.is_empty() {
        return Ok(None);
    }
    let meta_dir = plugin_dir.join(".claude-plugin");
    let skills_root = plugin_dir.join("skills");
    std::fs::create_dir_all(&meta_dir)?;
    std::fs::create_dir_all(&skills_root)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&plugin_dir, std::fs::Permissions::from_mode(0o700))?;
        std::fs::set_permissions(&meta_dir, std::fs::Permissions::from_mode(0o700))?;
        std::fs::set_permissions(&skills_root, std::fs::Permissions::from_mode(0o700))?;
    }
    let manifest = serde_json::to_string_pretty(&json!({
        "name": "nexus-launch-skills",
        "version": "1.0.0",
    }))?;
    nexus_common::write_private_file_atomic(&meta_dir.join("plugin.json"), &manifest)?;
    for skill in skills {
        let sdir = skills_root.join(&skill.name);
        std::fs::create_dir_all(&sdir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&sdir, std::fs::Permissions::from_mode(0o700))?;
        }
        nexus_common::write_private_file_atomic(&sdir.join("SKILL.md"), &skill.content)?;
    }
    Ok(Some(plugin_dir))
}

/// Materialize (or remove when `None`) `<bridge_dir>/standing-instructions.md` (`0600`) for
/// headed Claude `--append-system-prompt-file`.
pub fn materialize_standing_instructions(
    paths: &ClaudeNativeBridgePaths,
    instructions: Option<&nexus_contracts::LaunchStandingInstructions>,
) -> std::io::Result<Option<PathBuf>> {
    nexus_common::materialize_standing_instructions_file(
        &paths.bridge_dir,
        "standing-instructions.md",
        instructions,
    )
}

/// Prepare the bridge directory and write its launch-local Claude settings.
pub fn write_launch_settings(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    project: &str,
    nexus_exe: &str,
) -> std::io::Result<Value> {
    write_launch_settings_with_identity(paths, name, None, project, nexus_exe, "", "")
}

/// Prepare the bridge directory and write settings with an explicit Nexus runtime identity.
pub fn write_launch_settings_with_identity(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> std::io::Result<Value> {
    write_launch_settings_with_identity_in_cwd(
        paths, name, session_id, project, nexus_exe, client_key, agent, None,
    )
}

/// Prepare the bridge directory and write launch-local settings, preserving any existing user or
/// project `statusLine` command found under `cwd` or `$CLAUDE_CONFIG_DIR` / `$HOME/.claude`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_settings_with_identity_in_cwd(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    cwd: Option<&Path>,
) -> std::io::Result<Value> {
    write_launch_settings_with_mcp_hub_in_cwd(
        paths, name, session_id, project, nexus_exe, client_key, agent, cwd, None,
    )
}

/// Prepare the bridge directory and write launch-local settings, optionally writing `<bridge_dir>/mcp-config.json`
/// (`0600`) and omitting `"mcpServers"` from `settings.json` when `mcp_hub` is `Some`.
#[allow(clippy::too_many_arguments)]
pub fn write_launch_settings_with_mcp_hub_in_cwd(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    session_id: Option<&SessionId>,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
    cwd: Option<&Path>,
    mcp_hub: Option<&nexus_common::McpHubLaunchConfig>,
) -> std::io::Result<Value> {
    std::fs::create_dir_all(&paths.bridge_dir)?;
    if let Some(session_id) = session_id {
        write_bridge_identity(paths, name, session_id)?;
    }
    if let Some(hub) = mcp_hub {
        write_mcp_hub_config(paths, hub)?;
    }
    let config_dir = std::env::var_os("CLAUDE_CONFIG_DIR").map(PathBuf::from);
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let chain = discover_user_statusline_command(cwd, config_dir.as_deref(), home.as_deref());
    let settings = launch_settings_with_mcp_hub_and_statusline(
        paths,
        mcp_hub,
        name,
        project,
        nexus_exe,
        client_key,
        agent,
        chain.as_deref(),
    );
    let body = serde_json::to_vec_pretty(&settings)?;
    std::fs::write(&paths.settings_path, body)?;
    Ok(settings)
}

/// Write the bridge-local identity manifest consumed by the `SessionStart` guard.
pub fn write_bridge_identity(
    paths: &ClaudeNativeBridgePaths,
    name: &str,
    session_id: &SessionId,
) -> std::io::Result<()> {
    std::fs::create_dir_all(&paths.bridge_dir)?;
    let body = format!(
        "NEXUS_BRIDGE_NAME={}\nNEXUS_BRIDGE_SESSION_ID={}\n",
        shell_quote(name),
        shell_quote(&session_id.0)
    );
    std::fs::write(&paths.identity_path, body)
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}
