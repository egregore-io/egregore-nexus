/// Quote a single string as a TOML basic string (double-quoted, with the TOML escapes). Used to
/// build codex's `-c` inline-table MCP override so paths/args with spaces or quotes stay valid TOML.
fn toml_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\x0c' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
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
        "mcp_servers.nexus-bus={{ command = {}, args = {}, tools = {} }}",
        toml_quote(nexus_exe),
        args_toml,
        crate::app_server::supervisor::nexus_bus_tools_approval_toml(),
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

fn is_reserved_codex_mcp_key(key: &str) -> bool {
    let norm = key.trim().to_ascii_lowercase().replace('-', "_");
    norm == "mcp_servers" || norm == "mcpservers"
}

/// Strip reserved top-level `mcp_servers` variants from caller-supplied Codex `launchConfig.settings`
/// so custom MCP servers can only enter through validated `launchConfig.mcpServers` (`T-1103`).
pub fn sanitize_caller_codex_settings(
    caller: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Map<String, serde_json::Value> {
    caller
        .iter()
        .filter(|(k, _)| !is_reserved_codex_mcp_key(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn json_value_to_toml(value: &serde_json::Value, depth: usize) -> Result<String, String> {
    if depth > nexus_contracts::MAX_LAUNCH_SETTINGS_DEPTH {
        return Err(format!(
            "launchConfig.settings exceeds max nesting depth of {}",
            nexus_contracts::MAX_LAUNCH_SETTINGS_DEPTH
        ));
    }
    match value {
        serde_json::Value::Bool(b) => Ok(if *b { "true" } else { "false" }.to_string()),
        serde_json::Value::Number(n) => Ok(n.to_string()),
        serde_json::Value::String(s) => Ok(toml_quote(s)),
        serde_json::Value::Array(items) => {
            let mut rendered = Vec::with_capacity(items.len());
            for item in items {
                rendered.push(json_value_to_toml(item, depth + 1)?);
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
                pairs.push(format!("{key} = {}", json_value_to_toml(v, depth + 1)?));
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
    depth: usize,
    out: &mut Vec<String>,
) -> Result<(), String> {
    if depth > nexus_contracts::MAX_LAUNCH_SETTINGS_DEPTH {
        return Err(format!(
            "launchConfig.settings exceeds max nesting depth of {}",
            nexus_contracts::MAX_LAUNCH_SETTINGS_DEPTH
        ));
    }
    for (k, v) in map {
        if v.is_null() {
            continue;
        }
        // Custom MCP servers must enter strictly through validated `launchConfig.mcpServers`;
        // strip the entire `mcp_servers` (and case/dash variants) subtree from caller settings.
        if prefix.is_empty() && is_reserved_codex_mcp_key(k) {
            continue;
        }
        let path = format_toml_key_path(prefix, k);
        if let serde_json::Value::Object(sub) = v {
            flatten_codex_settings(&path, sub, depth + 1, out)?;
        } else {
            out.push(format!("{path} = {}", json_value_to_toml(v, depth + 1)?));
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

/// Build `-c` TOML overrides for caller [`LaunchConfig`] validated against `suppressed_hub_servers`
/// (without appending Nexus Hub overrides). Useful when the caller appends Hub overrides separately.
pub fn codex_caller_launch_config_overrides(
    suppressed_hub_servers: &[String],
    launch_config: &nexus_contracts::LaunchConfig,
) -> Result<Vec<String>, String> {
    launch_config.validate(suppressed_hub_servers)?;
    let mut overrides = Vec::new();
    if let Some(settings) = launch_config.settings.as_ref() {
        flatten_codex_settings("", settings, 0, &mut overrides)?;
    }
    for (name, spec) in &launch_config.mcp_servers {
        overrides.push(codex_custom_mcp_override(name, spec)?);
    }
    Ok(overrides)
}

/// Build `-c` TOML overrides for a Codex launch combining optional caller [`LaunchConfig`]
/// (`T-1103`) underneath Nexus-managed MCP Hub overrides (so Hub suppression and `nexus-bus`
/// always win and `~/.codex/config.toml` is never modified).
///
/// Grants Slice 2b (virtual Hub router): when `hub` is `Some`, `launch_config.mcp_servers` are
/// adopted as Hub-hosted providers (with credentials vaulted at the Hub) and are NEVER emitted
/// as direct `-c mcp_servers.<name>=...` CLI overrides.
pub fn codex_launch_config_overrides(
    hub: Option<&nexus_common::McpHubLaunchConfig>,
    launch_config: Option<&nexus_contracts::LaunchConfig>,
) -> Result<Vec<String>, String> {
    let suppressed = hub.map(|h| h.suppressed_servers.as_slice()).unwrap_or(&[]);
    let mut overrides = Vec::new();
    if let Some(cfg) = launch_config {
        if hub.is_some() {
            let mut stripped = cfg.clone();
            stripped.mcp_servers.clear();
            overrides.extend(codex_caller_launch_config_overrides(suppressed, &stripped)?);
        } else {
            overrides.extend(codex_caller_launch_config_overrides(suppressed, cfg)?);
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
        "-c".into(),
        format!(
            "mcp_servers.nexus-bus.tools={}",
            crate::app_server::supervisor::nexus_bus_tools_approval_toml()
        ),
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

/// Drop the default `--dangerously-bypass-approvals-and-sandbox` when a later argument (the launch
/// tail) chooses the approval policy or sandbox itself (T-1234); codex rejects the combination.
pub fn keep_tail_policy(args: &mut Vec<String>) {
    const BYPASS: &str = "--dangerously-bypass-approvals-and-sandbox";
    let Some(default) = args.iter().position(|arg| arg == BYPASS) else {
        return;
    };
    let rest = &args[default + 1..];
    let later_choice = rest.iter().enumerate().any(|(i, arg)| {
        ["-a", "--ask-for-approval", "-s", "--sandbox", "--full-auto"]
            .iter()
            .any(|flag| arg == flag || arg.starts_with(&format!("{flag}=")))
            || ((arg == "-c" || arg == "--config")
                && rest.get(i + 1).is_some_and(|kv| {
                    kv.starts_with("approval_policy=") || kv.starts_with("sandbox_mode=")
                }))
    });
    if later_choice {
        args.remove(default);
    }
}

/// Build strict `-c` TOML config overrides that route a Codex CLI or dedicated app-server
/// through the local per-agent Nexus Proxy (`T-1305`) while retaining Codex's native login
/// (`requires_openai_auth = true`, `supports_websockets = false`).
///
/// Validates that `base_url` is a loopback HTTP URL (`http://127.0.0.1:<port>/...`) without
/// whitespace or control characters so a malformed URL can never inject TOML or route off-host.
pub fn codex_proxy_config_overrides(base_url: &str) -> Result<Vec<String>, String> {
    let trimmed = base_url.trim();
    if !trimmed.starts_with("http://127.0.0.1:")
        || trimmed.bytes().any(|b| b <= 0x20 || b == 0x7f)
        || !trimmed.contains("/codex/v1")
    {
        return Err(
            "invalid Codex proxy base_url: expected loopback http://127.0.0.1:<port>/.../codex/v1"
                .into(),
        );
    }
    let provider_table = format!(
        "model_providers.nexus_proxy={{ name = \"Nexus Proxy\", base_url = {}, wire_api = \"responses\", requires_openai_auth = true, supports_websockets = false }}",
        toml_quote(trimmed)
    );
    Ok(vec![
        "model_provider=\"nexus_proxy\"".into(),
        provider_table,
    ])
}

/// Append `-c <override>` flags for `codex_proxy_config_overrides` at the tail of `args`
/// so caller-supplied `-c model_provider=...` overrides cannot bypass the proxy route.
pub fn append_codex_proxy_args(args: &mut Vec<String>, base_url: &str) -> Result<(), String> {
    for item in codex_proxy_config_overrides(base_url)? {
        args.push("-c".into());
        args.push(item);
    }
    Ok(())
}

#[cfg(test)]
mod proxy_launch_tests {
    use super::*;

    #[test]
    fn codex_proxy_overrides_format_loopback_provider_and_reject_non_loopback() {
        let url = "http://127.0.0.1:41234/a/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/codex/v1";
        let overrides = codex_proxy_config_overrides(url).expect("valid loopback url");
        assert_eq!(overrides.len(), 2);
        assert_eq!(overrides[0], "model_provider=\"nexus_proxy\"");
        assert!(overrides[1].contains("wire_api = \"responses\""));
        assert!(overrides[1].contains("requires_openai_auth = true"));
        assert!(overrides[1].contains("supports_websockets = false"));
        assert!(overrides[1].contains(url));

        assert!(codex_proxy_config_overrides("https://evil.example/codex/v1").is_err());
        assert!(codex_proxy_config_overrides("http://127.0.0.1:41234/other").is_err());
        assert!(
            codex_proxy_config_overrides("http://127.0.0.1:41234/a/x/codex/v1\nfoo=1").is_err()
        );
    }
}
