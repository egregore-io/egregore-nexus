//! Claude proxy launch qualification and child-environment injection (T-1010 Slice 1).
//!
//! Inspects effective Claude settings inputs (`env` overrides, `$CLAUDE_CONFIG_DIR/settings.json`
//! or `~/.claude/settings.json`, project `.claude/settings.json` and `.claude/settings.local.json`)
//! without reading or logging secret values. Fails closed (`ProxyRouteUnenforceable`) on higher-
//! precedence base-URL/gateway conflicts or malformed/unreadable settings files while preserving
//! unrelated native auth config and helpers unchanged.

use std::fmt;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use nexus_common::{NexusError, RedactedProxyUrl};
use nexus_contracts::ProxyErrorCode;
use serde_json::Value;

/// Environment variable used to route Claude Code model traffic to the local Nexus Proxy.
pub const ANTHROPIC_BASE_URL_ENV: &str = "ANTHROPIC_BASE_URL";

const GATEWAY_URL_ENV_KEYS: [&str; 3] = [
    "ANTHROPIC_VERTEX_BASE_URL",
    "ANTHROPIC_BEDROCK_BASE_URL",
    "ANTHROPIC_FOUNDRY_BASE_URL",
];

const GATEWAY_FLAG_ENV_KEYS: [&str; 3] = [
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "CLAUDE_CODE_USE_FOUNDRY",
];

/// Effective launch inputs inspected before admitting a proxy-routed Claude launch.
#[derive(Clone)]
pub struct ClaudeProxyLaunchContext<'a> {
    pub env: &'a [(String, String)],
    pub cwd: Option<&'a Path>,
    pub claude_config_dir: Option<&'a Path>,
    pub home_dir: Option<&'a Path>,
    pub expected_route: &'a RedactedProxyUrl,
}

impl fmt::Debug for ClaudeProxyLaunchContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaudeProxyLaunchContext")
            .field(
                "env_keys",
                &self.env.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            )
            .field("cwd", &self.cwd)
            .field("claude_config_dir", &self.claude_config_dir)
            .field("home_dir", &self.home_dir)
            .field("expected_route", &self.expected_route)
            .finish()
    }
}

/// Qualification receipt summarizing the settings layers inspected (secret-free).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeProxyQualification {
    pub inspected_settings_paths: Vec<PathBuf>,
    pub active_settings_paths: Vec<PathBuf>,
}

/// Typed refusal returned when Claude's effective routing cannot be enforced safely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeProxyQualificationError {
    pub code: ProxyErrorCode,
    pub reason: String,
}

impl ClaudeProxyQualificationError {
    fn unenforceable(reason: impl Into<String>) -> Self {
        Self {
            code: ProxyErrorCode::ProxyRouteUnenforceable,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for ClaudeProxyQualificationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code.as_str(), self.reason)
    }
}

impl std::error::Error for ClaudeProxyQualificationError {}

impl From<ClaudeProxyQualificationError> for NexusError {
    fn from(err: ClaudeProxyQualificationError) -> Self {
        NexusError::Invalid(err.to_string())
    }
}

/// Qualify a Claude launch before spawning so conflicting higher-precedence settings or
/// malformed/unreadable settings files fail closed with [`ProxyErrorCode::ProxyRouteUnenforceable`].
///
/// Unrelated native auth settings (e.g. `apiKeyHelper`, `ANTHROPIC_API_KEY`, OAuth state) are
/// neither logged nor treated as refusal reasons.
pub fn qualify_claude_proxy_launch(
    ctx: &ClaudeProxyLaunchContext<'_>,
) -> Result<ClaudeProxyQualification, ClaudeProxyQualificationError> {
    let expected_url = ctx.expected_route.expose_url();

    for (key, value) in ctx.env {
        if key == ANTHROPIC_BASE_URL_ENV {
            if value.trim().is_empty() || value != expected_url {
                return Err(ClaudeProxyQualificationError::unenforceable(
                    "conflicting env.ANTHROPIC_BASE_URL override present before launch",
                ));
            }
        } else if GATEWAY_URL_ENV_KEYS.contains(&key.as_str()) {
            if !value.trim().is_empty() {
                return Err(ClaudeProxyQualificationError::unenforceable(format!(
                    "conflicting gateway override env.{key} present before launch"
                )));
            }
        } else if GATEWAY_FLAG_ENV_KEYS.contains(&key.as_str()) && is_truthy_override(value) {
            return Err(ClaudeProxyQualificationError::unenforceable(format!(
                "conflicting gateway mode env.{key} enabled before launch"
            )));
        }
    }

    let mut inspected_settings_paths = Vec::new();
    let mut active_settings_paths = Vec::new();

    if let Some((layer_label, user_settings_path)) = resolve_user_settings_path(ctx) {
        inspected_settings_paths.push(user_settings_path.clone());
        if inspect_settings_file(&user_settings_path, layer_label, expected_url)? {
            active_settings_paths.push(user_settings_path);
        }
    }

    if let Some(cwd) = ctx.cwd {
        let project_settings = cwd.join(".claude").join("settings.json");
        inspected_settings_paths.push(project_settings.clone());
        if inspect_settings_file(
            &project_settings,
            "project .claude/settings.json",
            expected_url,
        )? {
            active_settings_paths.push(project_settings);
        }

        let project_local_settings = cwd.join(".claude").join("settings.local.json");
        inspected_settings_paths.push(project_local_settings.clone());
        if inspect_settings_file(
            &project_local_settings,
            "project .claude/settings.local.json",
            expected_url,
        )? {
            active_settings_paths.push(project_local_settings);
        }
    }

    Ok(ClaudeProxyQualification {
        inspected_settings_paths,
        active_settings_paths,
    })
}

/// Inject `ANTHROPIC_BASE_URL` into the child environment only (never via `--settings` or argv).
pub fn apply_claude_proxy_env(env: &mut Vec<(String, String)>, route: &RedactedProxyUrl) {
    env.retain(|(key, _)| key != ANTHROPIC_BASE_URL_ENV);
    env.push((
        ANTHROPIC_BASE_URL_ENV.to_string(),
        route.expose_url().to_string(),
    ));
}

fn resolve_user_settings_path(
    ctx: &ClaudeProxyLaunchContext<'_>,
) -> Option<(&'static str, PathBuf)> {
    let config_dir = ctx.claude_config_dir.map(Path::to_path_buf).or_else(|| {
        env_lookup(ctx.env, "CLAUDE_CONFIG_DIR")
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from)
    });
    if let Some(dir) = config_dir {
        return Some((
            "$CLAUDE_CONFIG_DIR/settings.json",
            dir.join("settings.json"),
        ));
    }
    let home = ctx.home_dir.map(Path::to_path_buf).or_else(|| {
        env_lookup(ctx.env, "HOME")
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from)
    });
    home.map(|h| {
        (
            "~/.claude/settings.json",
            h.join(".claude").join("settings.json"),
        )
    })
}

fn env_lookup<'a>(env: &'a [(String, String)], target: &str) -> Option<&'a str> {
    env.iter()
        .rev()
        .find_map(|(k, v)| (k == target).then_some(v.as_str()))
}

fn inspect_settings_file(
    path: &Path,
    layer_label: &str,
    expected_url: &str,
) -> Result<bool, ClaudeProxyQualificationError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(ClaudeProxyQualificationError::unenforceable(format!(
                "unreadable Claude settings file ({layer_label}): {}",
                err.kind()
            )));
        }
    };
    let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
        ClaudeProxyQualificationError::unenforceable(format!(
            "malformed JSON in Claude settings file ({layer_label})"
        ))
    })?;
    let obj = parsed.as_object().ok_or_else(|| {
        ClaudeProxyQualificationError::unenforceable(format!(
            "Claude settings root must be a JSON object ({layer_label})"
        ))
    })?;

    match obj.get("env") {
        None | Some(Value::Null) => {}
        Some(Value::Object(env_map)) => {
            inspect_settings_env_map(env_map, layer_label, expected_url)?;
        }
        Some(_) => {
            return Err(ClaudeProxyQualificationError::unenforceable(format!(
                "Claude settings env field must be an object ({layer_label})"
            )));
        }
    }

    Ok(true)
}

fn inspect_settings_env_map(
    env_map: &serde_json::Map<String, Value>,
    layer_label: &str,
    expected_url: &str,
) -> Result<(), ClaudeProxyQualificationError> {
    if let Some(val) = env_map.get(ANTHROPIC_BASE_URL_ENV) {
        match val {
            Value::Null => {}
            Value::String(url) if url == expected_url => {}
            _ => {
                return Err(ClaudeProxyQualificationError::unenforceable(format!(
                    "conflicting {ANTHROPIC_BASE_URL_ENV} in {layer_label} env"
                )));
            }
        }
    }

    for key in GATEWAY_URL_ENV_KEYS {
        if let Some(val) = env_map.get(key) {
            match val {
                Value::Null => {}
                Value::String(s) if s.trim().is_empty() => {}
                _ => {
                    return Err(ClaudeProxyQualificationError::unenforceable(format!(
                        "conflicting gateway override {key} in {layer_label} env"
                    )));
                }
            }
        }
    }

    for key in GATEWAY_FLAG_ENV_KEYS {
        if let Some(val) = env_map.get(key) {
            let active = match val {
                Value::Null => false,
                Value::Bool(b) => *b,
                Value::String(s) => is_truthy_override(s),
                _ => true,
            };
            if active {
                return Err(ClaudeProxyQualificationError::unenforceable(format!(
                    "conflicting gateway mode {key} in {layer_label} env"
                )));
            }
        }
    }

    Ok(())
}

fn is_truthy_override(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty()
        && !matches!(
            trimmed.to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        )
}
