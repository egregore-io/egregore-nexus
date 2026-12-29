//! Headed Claude command builders.
//!
//! Claude accepts MCP configuration as one `--mcp-config <json>` argument. The
//! daemon-owned PTY/tmux launch also needs a permission bypass mode so a fresh
//! cwd can process injected turns without waiting at interactive permission or
//! trust gates. `bypassPermissions` is the complete mode; the redundant
//! `--dangerously-skip-permissions` switch is deliberately omitted because Claude rejects it for
//! root-owned container gates.

/// Headed PTY args for a daemon-owned Claude TUI.
pub fn headed_pty_args(name: &str, project: &str, nexus_exe: &str) -> Vec<String> {
    let mut args = headed_cli_args(name, project, nexus_exe);
    args.push("--permission-mode".into());
    args.push("bypassPermissions".into());
    args
}

/// Headed PTY args for a daemon-owned Claude TUI with a verified Nexus runtime identity.
pub fn headed_pty_args_with_identity(
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> Vec<String> {
    let mut args = headed_cli_args_with_identity(name, project, nexus_exe, client_key, agent);
    args.push("--permission-mode".into());
    args.push("bypassPermissions".into());
    args
}

/// Headed PTY args for a daemon-owned Claude TUI using a launch-local Hub-only MCP config file.
///
/// Passes `--mcp-config <path> --strict-mcp-config` so Nexus-launched Claude connects ONLY to
/// the single Hub entry without modifying the user's `~/.claude.json` or `.mcp.json`, and never
/// exposes bearer tokens in `argv`.
pub fn headed_pty_args_with_mcp_hub(mcp_config_path: &std::path::Path) -> Vec<String> {
    let mut args = headed_cli_args_with_mcp_hub(mcp_config_path);
    args.push("--permission-mode".into());
    args.push("bypassPermissions".into());
    args
}

/// Headed CLI args for `nexus launch claude` using a launch-local Hub-only MCP config file.
pub fn headed_cli_args_with_mcp_hub(mcp_config_path: &std::path::Path) -> Vec<String> {
    vec![
        "--mcp-config".into(),
        mcp_config_path.to_string_lossy().into_owned(),
        "--strict-mcp-config".into(),
    ]
}

/// Build the launch-local `mcp-config.json` payload containing strictly the single `"nexus-bus"`
/// Streamable HTTP MCP Hub entry.
pub fn mcp_hub_config_json(hub: &nexus_common::McpHubLaunchConfig) -> serde_json::Value {
    serde_json::json!({
        "mcpServers": {
            nexus_common::MCP_HUB_ENTRY_NAME: {
                "type": "http",
                "url": hub.hub_url,
                "headers": {
                    "Authorization": format!("Bearer {}", hub.token)
                }
            }
        }
    })
}

fn read_string_list_field(
    settings: &serde_json::Map<String, serde_json::Value>,
    key: &str,
) -> Result<Vec<String>, String> {
    match settings.get(key) {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| format!("Claude settings {key} entries must be strings"))
            })
            .collect(),
        Some(_) => Err(format!("Claude settings {key} must be an array")),
    }
}

fn validate_denied_mcp_server_entry(entry: &serde_json::Value) -> Result<(), String> {
    let obj = entry
        .as_object()
        .ok_or_else(|| "Claude settings deniedMcpServers entries must be objects".to_string())?;
    if obj.len() != 1 {
        return Err(
            "Claude settings deniedMcpServers entries must have exactly one of serverName, serverCommand, or serverUrl"
                .to_string(),
        );
    }
    let (key, value) = obj.iter().next().expect("checked len == 1");
    match key.as_str() {
        "serverName" | "serverUrl" => {
            if value.as_str().is_none_or(|s| s.trim().is_empty()) {
                return Err(format!(
                    "Claude settings deniedMcpServers.{key} must be a non-empty string"
                ));
            }
        }
        "serverCommand" => {
            // Claude's own schema accepts any strings as command/argument elements (including
            // empty or whitespace-only arguments); only the array must be non-empty.
            let valid = value
                .as_array()
                .is_some_and(|items| !items.is_empty() && items.iter().all(|item| item.is_string()));
            if !valid {
                return Err(
                    "Claude settings deniedMcpServers.serverCommand must be a non-empty array of strings"
                        .to_string(),
                );
            }
        }
        other => {
            return Err(format!(
                "Claude settings deniedMcpServers entry has unsupported key '{other}'; expected serverName, serverCommand, or serverUrl"
            ));
        }
    }
    Ok(())
}

fn read_denied_mcp_servers_field(
    settings: &serde_json::Map<String, serde_json::Value>,
) -> Result<Vec<serde_json::Value>, String> {
    match settings.get("deniedMcpServers") {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(serde_json::Value::Array(items)) => {
            for item in items {
                validate_denied_mcp_server_entry(item)?;
            }
            Ok(items.clone())
        }
        Some(_) => Err("Claude settings deniedMcpServers must be an array".to_string()),
    }
}

fn has_denied_server_name(entries: &[serde_json::Value], name: &str) -> bool {
    entries.iter().any(|entry| {
        entry
            .as_object()
            .and_then(|obj| obj.get("serverName"))
            .and_then(|v| v.as_str())
            == Some(name)
    })
}

fn push_unique(list: &mut Vec<String>, entry: &str) {
    if !list.iter().any(|existing| existing == entry) {
        list.push(entry.to_string());
    }
}

/// Merge launch-local MCP Hub suppression settings into a Claude `settings` JSON object while
/// preserving user-owned non-hub MCP servers and existing settings entries.
///
/// - `deniedMcpServers`: array of `{ "serverName": name }` objects for non-`nexus-bus` entries
///   from `hub.suppressed_servers_for_launch()` (never `"nexus-bus"`, which would block the
///   `--mcp-config` / ACP hub server itself), preserving existing valid `{ "serverName" |
///   "serverCommand" | "serverUrl" }` entries and failing closed on malformed entries.
/// - `disabledMcpjsonServers`: `["nexus-bus", ...suppressed]` (blocks project `.mcp.json`
///   duplicates without affecting `--mcp-config` or ACP `mcpServers`).
/// - `enabledPlugins`: sets `"playwright@claude-plugins-official": false` when `playwright` or
///   `playwright-mcp` is suppressed.
pub(crate) fn apply_mcp_hub_settings(
    settings: &mut serde_json::Map<String, serde_json::Value>,
    hub: &nexus_common::McpHubLaunchConfig,
) -> Result<(), String> {
    let suppressed = hub.suppressed_servers_for_launch();

    let mut denied = read_denied_mcp_servers_field(settings)?;
    for name in &suppressed {
        if name != nexus_common::MCP_HUB_ENTRY_NAME
            && !name.is_empty()
            && !has_denied_server_name(&denied, name)
        {
            denied.push(serde_json::json!({ "serverName": name }));
        }
    }
    settings.insert(
        "deniedMcpServers".to_string(),
        serde_json::Value::Array(denied),
    );

    let mut disabled_mcpjson = read_string_list_field(settings, "disabledMcpjsonServers")?;
    push_unique(&mut disabled_mcpjson, nexus_common::MCP_HUB_ENTRY_NAME);
    for name in &suppressed {
        push_unique(&mut disabled_mcpjson, name);
    }
    settings.insert(
        "disabledMcpjsonServers".to_string(),
        serde_json::Value::Array(
            disabled_mcpjson
                .into_iter()
                .map(serde_json::Value::String)
                .collect(),
        ),
    );

    if suppressed
        .iter()
        .any(|name| matches!(name.as_str(), "playwright" | "playwright-mcp"))
    {
        if matches!(settings.get("enabledPlugins"), Some(serde_json::Value::Null)) {
            settings.remove("enabledPlugins");
        }
        let plugins = settings
            .entry("enabledPlugins".to_string())
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or_else(|| "Claude settings enabledPlugins must be an object".to_string())?;
        plugins.insert(
            "playwright@claude-plugins-official".to_string(),
            serde_json::Value::Bool(false),
        );
    }

    Ok(())
}

/// Headed CLI args for `nexus launch claude`.
pub fn headed_cli_args(name: &str, project: &str, nexus_exe: &str) -> Vec<String> {
    headed_cli_args_with_identity(name, project, nexus_exe, "", "")
}

/// Headed CLI args for `nexus launch claude` with explicit Nexus MCP authentication.
///
/// Empty `client_key`/`agent` preserves the legacy local CLI shape for non-daemon callers. Daemon
/// launches must pass both so the MCP server cannot fall back to an ambient identity.
pub fn headed_cli_args_with_identity(
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> Vec<String> {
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
    let mcp = serde_json::json!({
        "mcpServers": {
            "nexus-bus": {
                "command": nexus_exe,
                "args": mcp_args
            }
        }
    })
    .to_string();
    vec!["--mcp-config".into(), mcp]
}

fn valid_cli_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 1024
        && !value.chars().any(|ch| ch.is_control() || ch.is_whitespace())
}

fn flag_value_from_tail(args: &[String], flag: &str) -> Option<String> {
    let prefix = format!("{flag}=");
    let mut found: Option<String> = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == flag {
            if let Some(value) = iter.next() {
                if valid_cli_token(value) {
                    found = Some(value.clone());
                }
            }
        } else if let Some(value) = arg.strip_prefix(&prefix) {
            if valid_cli_token(value) {
                found = Some(value.to_owned());
            }
        }
    }
    found
}

/// Extract the last valid `--model` value from a headed Claude launch tail, if any.
pub fn model_flag_from_tail(args: &[String]) -> Option<String> {
    flag_value_from_tail(args, "--model")
}

/// Extract the last valid `--effort` value from a headed Claude launch tail, if any.
pub fn effort_flag_from_tail(args: &[String]) -> Option<String> {
    flag_value_from_tail(args, "--effort")
}

/// Build the headed Claude revive argv tail (`--resume <native_id>`, plus optional per-agent
/// `--model <id>` and `--effort <level>` flags). Never sets `CLAUDE_CODE_EFFORT_LEVEL`.
pub fn build_revive_tail(
    native_id: &str,
    model: Option<&str>,
    effort: Option<&str>,
) -> Vec<String> {
    let mut tail = vec!["--resume".to_string(), native_id.to_string()];
    tail.extend(model_args(model, effort));
    tail
}

/// Model selection is shared by exact resumes and launches without a first turn.
pub fn model_args(model: Option<&str>, effort: Option<&str>) -> Vec<String> {
    let mut tail = Vec::new();
    if let Some(model) = model.filter(|v| valid_cli_token(v)) {
        tail.push("--model".to_string());
        tail.push(model.to_string());
    }
    if let Some(effort) = effort.filter(|v| valid_cli_token(v)) {
        tail.push("--effort".to_string());
        tail.push(effort.to_string());
    }
    tail
}

/// Drop the default `--permission-mode bypassPermissions` pair when a later argument (the
/// launch tail) chooses the permission mode itself, so Claude sees exactly one choice (T-1234).
pub fn keep_tail_permission_mode(args: &mut Vec<String>) {
    let Some(default) = args
        .windows(2)
        .position(|pair| pair[0] == "--permission-mode" && pair[1] == "bypassPermissions")
    else {
        return;
    };
    let later_choice = args[default + 2..].iter().any(|arg| {
        arg == "--permission-mode"
            || arg.starts_with("--permission-mode=")
            || arg == "--dangerously-skip-permissions"
    });
    if later_choice {
        args.drain(default..default + 2);
    }
}
