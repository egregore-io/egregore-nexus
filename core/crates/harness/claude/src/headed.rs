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
