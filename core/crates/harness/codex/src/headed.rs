/// Quote a single string as a TOML basic string (double-quoted, with the TOML escapes). Used to
/// build codex's `-c` inline-table MCP override so paths/args with spaces or quotes stay valid TOML.
fn toml_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            _ => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Render `items` as a TOML array of basic strings: `["a", "b"]`.
fn toml_str_array(items: &[&str]) -> String {
    let inner = items
        .iter()
        .map(|s| toml_quote(s))
        .collect::<Vec<_>>()
        .join(", ");
    format!("[{inner}]")
}

/// Headed (TUI) PTY args for codex: nexus-bus MCP via a `-c` inline-table TOML override
/// (codex rejects claude's `--mcp-config`) + approvals/sandbox bypass for a non-interactive
/// fresh-cwd PTY launch. IDENTICAL to the former nexus-pty codex arm.
pub fn headed_pty_args(name: &str, project: &str, nexus_exe: &str) -> Vec<String> {
    headed_pty_args_with_identity(name, project, nexus_exe, "", "")
}

/// Headed (TUI) PTY args for a daemon-owned codex runtime with verified Nexus MCP identity.
pub fn headed_pty_args_with_identity(
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> Vec<String> {
    let mcp_args = mcp_args(name, project, client_key, agent);
    let args_refs = mcp_args.iter().map(String::as_str).collect::<Vec<_>>();
    let args_toml = toml_str_array(&args_refs);
    let inline = format!(
        "mcp_servers.nexus-bus={{ command = {}, args = {} }}",
        toml_quote(nexus_exe),
        args_toml,
    );
    vec![
        "-c".into(),
        inline,
        "--dangerously-bypass-approvals-and-sandbox".into(),
    ]
}

/// Headed (TUI) PTY args for codex using the single `"nexus-bus"` MCP Hub entry + launch-local
/// suppression (`-c` overrides only, zero tokens in `argv`).
pub fn headed_pty_args_with_mcp_hub(hub: &nexus_common::McpHubLaunchConfig) -> Vec<String> {
    let mut args = headed_cli_args_with_mcp_hub(hub);
    args.push("--dangerously-bypass-approvals-and-sandbox".into());
    args
}

fn json_value_to_toml(value: &serde_json::Value) -> Result<String, String> {
    match value {
        serde_json::Value::Bool(b) => Ok(if *b { "true" } else { "false" }.to_string()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        serde_json::Value::String(s) => Ok(toml_quote(s)),
        serde_json::Value::Array(items) => {
            let mut rendered = Vec::with_capacity(items.len());
            for item in items {
                rendered.push(json_value_to_toml(item)?);
            }
            Ok(format!("[{}]", rendered.join(", ")))
        }
        serde_json::Value::Object(map) => {
            let mut pairs = Vec::with_capacity(map.len());
            for (k, v) in map {
                if v.is_null() {
                    continue;
                }
                let key = if k
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    && !k.is_empty()
                {
                    k.clone()
                } else {
                    toml_quote(k)
                };
                pairs.push(format!("{key} = {}", json_value_to_toml(v)?));
            }
            Ok(format!("{{ {} }}", pairs.join(", ")))
        }
        serde_json::Value::Null => Err("null values cannot be encoded as TOML".to_string()),
    }
}

fn is_valid_toml_bare_segment(seg: &str) -> bool {
    !seg.is_empty()
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn format_toml_key_path(prefix: &str, key: &str) -> String {
    let formatted = if is_valid_toml_bare_segment(key) {
        key.to_string()
    } else {
        toml_quote(key)
    };
    if prefix.is_empty() {
        formatted
    } else {
        format!("{prefix}.{formatted}")
    }
}

fn flatten_codex_settings(
    prefix: &str,
    map: &serde_json::Map<String, serde_json::Value>,
    out: &mut Vec<String>,
) -> Result<(), String> {
    for (k, v) in map {
        if v.is_null() {
            continue;
        }
        let path = format_toml_key_path(prefix, k);
        // Never allow caller settings to overwrite Nexus-managed MCP Hub entries.
        if path == "mcp_servers"
            || path == "mcp_servers.nexus-bus"
            || path.starts_with("mcp_servers.nexus-bus.")
        {
            continue;
        }
        if let serde_json::Value::Object(sub) = v {
            flatten_codex_settings(&path, sub, out)?;
        } else {
            out.push(format!("{path} = {}", json_value_to_toml(v)?));
        }
    }
    Ok(())
}

fn codex_custom_mcp_override(
    name: &str,
    spec: &nexus_contracts::LaunchMcpServerSpec,
) -> Result<String, String> {
    let key = format_toml_key_path("mcp_servers", name);
    let mut fields = Vec::new();
    match spec {
        nexus_contracts::LaunchMcpServerSpec::Stdio { command, args, env } => {
            fields.push(format!("command = {}", toml_quote(command)));
            if !args.is_empty() {
                let refs: Vec<&str> = args.iter().map(String::as_str).collect();
                fields.push(format!("args = {}", toml_str_array(&refs)));
            }
            if !env.is_empty() {
                let env_pairs: Vec<String> = env
                    .iter()
                    .map(|(k, v)| format!("{} = {}", format_toml_key_path("", k), toml_quote(v)))
                    .collect();
                fields.push(format!("env = {{ {} }}", env_pairs.join(", ")));
            }
        }
        nexus_contracts::LaunchMcpServerSpec::Http { url, headers } => {
            fields.push(format!("url = {}", toml_quote(url)));
            if !headers.is_empty() {
                let hdr_pairs: Vec<String> = headers
                    .iter()
                    .map(|(k, v)| format!("{} = {}", format_toml_key_path("", k), toml_quote(v)))
                    .collect();
                fields.push(format!("http_headers = {{ {} }}", hdr_pairs.join(", ")));
            }
        }
    }
    Ok(format!("{key}={{ {} }}", fields.join(", ")))
}

/// Build `-c` TOML overrides for a Codex launch combining optional caller [`LaunchConfig`]
/// (`T-1103`) underneath Nexus-managed MCP Hub overrides (so Hub suppression and `nexus-bus`
/// always win and `~/.codex/config.toml` is never modified).
pub fn codex_launch_config_overrides(
    hub: Option<&nexus_common::McpHubLaunchConfig>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> Result<Vec<String>, String> {
    let suppressed = hub.map(|h| h.suppressed_servers.as_slice()).unwrap_or(&[]);
    let mut overrides = Vec::new();
    if let Some(cfg) = launch_config {
        cfg.validate(suppressed)?;
        if let Some(settings) = cfg.settings.as_ref() {
            flatten_codex_settings("", settings, &mut overrides)?;
        }
        for (name, spec) in &cfg.mcp_servers {
            overrides.push(codex_custom_mcp_override(name, spec)?);
        }
    }
    if let Some(hub) = hub {
        overrides.extend(crate::app_server::supervisor::codex_mcp_hub_config_overrides(hub));
    }
    Ok(overrides)
}

/// Headed (TUI) PTY args for Codex with optional MCP Hub + per-agent [`LaunchConfig`] (`T-1103`).
pub fn headed_pty_args_with_launch_config(
    hub: Option<&nexus_common::McpHubLaunchConfig>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> Result<Vec<String>, String> {
    let mut args = Vec::new();
    for override_arg in codex_launch_config_overrides(hub, launch_config)? {
        args.push("-c".into());
        args.push(override_arg);
    }
    args.push("--dangerously-bypass-approvals-and-sandbox".into());
    Ok(args)
}

/// Headed CLI (`nexus launch codex`) args using the single `"nexus-bus"` MCP Hub entry +
/// launch-local suppression (`-c` overrides only, zero tokens in `argv`).
pub fn headed_cli_args_with_mcp_hub(hub: &nexus_common::McpHubLaunchConfig) -> Vec<String> {
    let mut args = Vec::new();
    for override_arg in crate::app_server::supervisor::codex_mcp_hub_config_overrides(hub) {
        args.push("-c".into());
        args.push(override_arg);
    }
    args
}

/// Headed CLI (`nexus launch codex`) args. DISTINCT from `headed_pty_args`: two
/// separate `-c` overrides, NO bypass flag. IDENTICAL to the former lifecycle codex
/// arm (build_harness_command). Preserved as-is; not unified with the PTY form.
pub fn headed_cli_args(name: &str, project: &str, nexus_exe: &str) -> Vec<String> {
    headed_cli_args_with_identity(name, project, nexus_exe, "", "")
}

/// Headed CLI (`nexus launch codex`) args with explicit Nexus MCP authentication.
pub fn headed_cli_args_with_identity(
    name: &str,
    project: &str,
    nexus_exe: &str,
    client_key: &str,
    agent: &str,
) -> Vec<String> {
    let mcp_args = mcp_args(name, project, client_key, agent);
    let args_toml = toml_str_array(&mcp_args.iter().map(String::as_str).collect::<Vec<_>>());
    vec![
        "-c".into(),
        format!(r#"mcp_servers.nexus-bus.command="{nexus_exe}""#),
        "-c".into(),
        format!("mcp_servers.nexus-bus.args={args_toml}"),
    ]
}

fn mcp_args(name: &str, project: &str, client_key: &str, agent: &str) -> Vec<String> {
    let mut args = vec![
        "mcp".to_string(),
        "--as".to_string(),
        name.to_string(),
        "--project".to_string(),
        project.to_string(),
    ];
    if !client_key.is_empty() {
        args.push("--client-key".to_string());
        args.push(client_key.to_string());
    }
    if !agent.is_empty() {
        args.push("--agent".to_string());
        args.push(agent.to_string());
    }
    args
}
