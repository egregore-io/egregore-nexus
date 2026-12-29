//! Per-agent launch-time configuration contract (`T-1103`).
//!
//! The Lens Nexus plugin owns the hierarchical config store (`defaults -> project -> group -> agent`)
//! and resolves one bounded `LaunchConfig` snapshot per agent launch or resume. The Nexus daemon
//! stays a pure broker: it validates this payload fail-closed, persists the resolved snapshot per
//! runtime (`0600`) for revive/mode-switch continuity, syncs `hub_grants` to `nexus-mcp-hub`, and
//! injects settings, custom non-Hub MCP servers, and skills launch-locally per harness without
//! ever mutating global user config files or shared git repositories.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use typeshare::typeshare;

use crate::ids::SessionId;

/// Current schema version for [`LaunchConfig`].
pub const LAUNCH_CONFIG_VERSION: u32 = 1;

/// Maximum serialized byte size of [`LaunchConfig::settings`].
pub const MAX_LAUNCH_SETTINGS_BYTES: usize = 64 * 1024;

/// Maximum JSON object/array nesting depth permitted in [`LaunchConfig::settings`].
pub const MAX_LAUNCH_SETTINGS_DEPTH: usize = 64;

/// Maximum number of custom non-Hub MCP servers in one [`LaunchConfig`].
pub const MAX_LAUNCH_MCP_SERVERS: usize = 32;

/// Maximum number of CLI arguments for one stdio MCP server in [`LaunchConfig::mcp_servers`].
pub const MAX_LAUNCH_MCP_ARGS: usize = 64;

/// Maximum number of MCP Hub grant rules in one [`LaunchConfig`].
pub const MAX_LAUNCH_HUB_GRANTS: usize = 64;

/// Maximum number of launch-local skills in one [`LaunchConfig`].
pub const MAX_LAUNCH_SKILLS: usize = 32;

/// Maximum byte size of one skill's `SKILL.md` content.
pub const MAX_LAUNCH_SKILL_BYTES: usize = 64 * 1024;

/// Maximum UTF-8 byte size of [`LaunchStandingInstructions::text`].
pub const MAX_LAUNCH_INSTRUCTIONS_BYTES: usize = 64 * 1024;

fn default_launch_config_version() -> u32 {
    LAUNCH_CONFIG_VERSION
}

/// Effect of one resolved MCP Hub grant rule.
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchGrantEffect {
    Allow,
    Deny,
}

/// One resolved MCP Hub grant rule (`*`, `<provider>`, or `<provider>/<tool>`).
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchHubGrant {
    pub target: String,
    pub effect: LaunchGrantEffect,
}

/// One agent-local (non-Hub) MCP server specification injected at launch.
#[typeshare(serialized_as = "Value")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum LaunchMcpServerSpec {
    Stdio {
        command: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        args: Vec<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        env: BTreeMap<String, String>,
    },
    Http {
        url: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        headers: BTreeMap<String, String>,
    },
}

/// One resolved skill materialized launch-locally (`<skills_dir>/<name>/SKILL.md`).
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchSkillSpec {
    pub name: String,
    pub content: String,
}

/// Resolved standing instructions (Global Team Rules + Project + Role + Agent layers)
/// delivered at agent boot/revive via native harness channels and proxy overlay.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchStandingInstructions {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_tag: Option<String>,
}

/// Bounded per-agent launch configuration handed from the Lens Nexus plugin (or CLI) to Nexus.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchConfig {
    #[serde(default = "default_launch_config_version")]
    pub version: u32,
    /// Harness-scoped settings JSON object merged underneath Nexus-protected bridge keys.
    #[typeshare(serialized_as = "Option<Value>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<Map<String, Value>>,
    /// Agent-local non-Hub MCP servers keyed by server name.
    #[typeshare(serialized_as = "Record<string, LaunchMcpServerSpec>")]
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mcp_servers: BTreeMap<String, LaunchMcpServerSpec>,
    /// Resolved MCP Hub access rules synced to `nexus-mcp-hub` before launch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hub_grants: Vec<LaunchHubGrant>,
    /// Resolved skills materialized launch-locally without polluting global config or shared repos.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skills: Vec<LaunchSkillSpec>,
    /// Resolved standing instructions compiled from Global Team Rules + Project + Role + Agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<LaunchStandingInstructions>,
}

impl Default for LaunchConfig {
    fn default() -> Self {
        Self {
            version: LAUNCH_CONFIG_VERSION,
            settings: None,
            mcp_servers: BTreeMap::new(),
            hub_grants: Vec::new(),
            skills: Vec::new(),
            instructions: None,
        }
    }
}

fn is_valid_mcp_server_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 64 {
        return false;
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn is_valid_skill_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 64 {
        return false;
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

fn is_valid_hub_grant_target(target: &str) -> bool {
    let trimmed = target.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return false;
    }
    if trimmed == "*" {
        return true;
    }
    let valid_seg = |seg: &str| {
        !seg.is_empty()
            && seg.len() <= 64
            && seg
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    };
    if let Some((provider, tool)) = trimmed.split_once('/') {
        !tool.contains('/') && valid_seg(provider) && valid_seg(tool)
    } else {
        valid_seg(trimmed)
    }
}

fn normalized_server_key(name: &str) -> String {
    name.trim().to_ascii_lowercase().replace('-', "_")
}

fn validate_settings_value(value: &Value, depth: usize) -> Result<(), String> {
    if depth > MAX_LAUNCH_SETTINGS_DEPTH {
        return Err(format!(
            "launchConfig.settings exceeds max nesting depth of {MAX_LAUNCH_SETTINGS_DEPTH}"
        ));
    }
    match value {
        Value::Object(map) => validate_settings_map(map, depth + 1),
        Value::Array(items) => {
            for item in items {
                validate_settings_value(item, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate_settings_map(map: &Map<String, Value>, depth: usize) -> Result<(), String> {
    if depth > MAX_LAUNCH_SETTINGS_DEPTH {
        return Err(format!(
            "launchConfig.settings exceeds max nesting depth of {MAX_LAUNCH_SETTINGS_DEPTH}"
        ));
    }
    for (key, value) in map {
        if key.contains('\0') {
            return Err("launchConfig.settings keys must not contain NUL bytes".to_string());
        }
        validate_settings_value(value, depth)?;
    }
    Ok(())
}

impl LaunchConfig {
    /// Fail-closed validation of schema bounds, reserved names, path safety, and Hub-suppression
    /// bypass prevention.
    pub fn validate(&self, suppressed_hub_servers: &[String]) -> Result<(), String> {
        if self.version != LAUNCH_CONFIG_VERSION {
            return Err(format!(
                "unsupported launchConfig version {}; expected {}",
                self.version, LAUNCH_CONFIG_VERSION
            ));
        }

        if let Some(settings) = &self.settings {
            validate_settings_map(settings, 1)?;
            let encoded_len = serde_json::to_vec(settings)
                .map_err(|err| format!("serialize launchConfig.settings: {err}"))?
                .len();
            if encoded_len > MAX_LAUNCH_SETTINGS_BYTES {
                return Err(format!(
                    "launchConfig.settings exceeds {} byte limit ({encoded_len} bytes)",
                    MAX_LAUNCH_SETTINGS_BYTES
                ));
            }
        }

        if self.mcp_servers.len() > MAX_LAUNCH_MCP_SERVERS {
            return Err(format!(
                "launchConfig.mcpServers exceeds limit of {MAX_LAUNCH_MCP_SERVERS}"
            ));
        }
        let suppressed_norm: Vec<String> = suppressed_hub_servers
            .iter()
            .map(|s| normalized_server_key(s))
            .filter(|s| !s.is_empty())
            .collect();

        for (name, spec) in &self.mcp_servers {
            if !is_valid_mcp_server_name(name) {
                return Err(format!("invalid launchConfig.mcpServers name {name:?}"));
            }
            if name.eq_ignore_ascii_case("nexus-bus")
                || normalized_server_key(name) == "nexus_bus"
            {
                return Err(
                    "launchConfig.mcpServers cannot override reserved server \"nexus-bus\""
                        .to_string(),
                );
            }
            let norm = normalized_server_key(name);
            if suppressed_norm.iter().any(|s| s == &norm) {
                return Err(format!(
                    "launchConfig.mcpServers entry {name:?} conflicts with active MCP Hub suppressed server; use hubGrants instead"
                ));
            }
            match spec {
                LaunchMcpServerSpec::Stdio { command, args, env } => {
                    if command.trim().is_empty() || command.contains('\0') {
                        return Err(format!(
                            "launchConfig.mcpServers.{name}.command must be a non-empty executable"
                        ));
                    }
                    if args.len() > MAX_LAUNCH_MCP_ARGS {
                        return Err(format!(
                            "launchConfig.mcpServers.{name}.args exceeds limit of {MAX_LAUNCH_MCP_ARGS}"
                        ));
                    }
                    if args.iter().any(|arg| arg.contains('\0')) {
                        return Err(format!(
                            "launchConfig.mcpServers.{name}.args must not contain NUL bytes"
                        ));
                    }
                    for (k, v) in env {
                        if k.trim().is_empty() || k.contains('\0') || v.contains('\0') {
                            return Err(format!(
                                "launchConfig.mcpServers.{name}.env contains invalid key or NUL byte"
                            ));
                        }
                    }
                }
                LaunchMcpServerSpec::Http { url, headers } => {
                    let trimmed = url.trim();
                    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://"))
                        || trimmed.contains('\0')
                    {
                        return Err(format!(
                            "launchConfig.mcpServers.{name}.url must be an http:// or https:// URL"
                        ));
                    }
                    for (k, v) in headers {
                        if k.trim().is_empty() || k.contains('\0') || v.contains('\0') {
                            return Err(format!(
                                "launchConfig.mcpServers.{name}.headers contains invalid key or NUL byte"
                            ));
                        }
                    }
                }
            }
        }

        if self.hub_grants.len() > MAX_LAUNCH_HUB_GRANTS {
            return Err(format!(
                "launchConfig.hubGrants exceeds limit of {MAX_LAUNCH_HUB_GRANTS}"
            ));
        }
        for grant in &self.hub_grants {
            if !is_valid_hub_grant_target(&grant.target) {
                return Err(format!(
                    "invalid launchConfig.hubGrants target {:?}",
                    grant.target
                ));
            }
        }

        if self.skills.len() > MAX_LAUNCH_SKILLS {
            return Err(format!(
                "launchConfig.skills exceeds limit of {MAX_LAUNCH_SKILLS}"
            ));
        }
        let mut seen_skills = std::collections::BTreeSet::new();
        for skill in &self.skills {
            if !is_valid_skill_name(&skill.name) {
                return Err(format!("invalid launchConfig.skills name {:?}", skill.name));
            }
            if skill.name == "nexus-bus" {
                return Err(
                    "launchConfig.skills cannot override reserved skill \"nexus-bus\"".to_string(),
                );
            }
            if !seen_skills.insert(skill.name.as_str()) {
                return Err(format!("duplicate launchConfig.skills name {:?}", skill.name));
            }
            if skill.content.len() > MAX_LAUNCH_SKILL_BYTES {
                return Err(format!(
                    "launchConfig.skills[{:?}] exceeds {} byte limit",
                    skill.name, MAX_LAUNCH_SKILL_BYTES
                ));
            }
        }

        if let Some(instr) = &self.instructions {
            if instr.text.trim().is_empty() {
                return Err("launchConfig.instructions.text must not be empty".to_string());
            }
            if instr.text.contains('\0') {
                return Err(
                    "launchConfig.instructions.text must not contain NUL bytes".to_string(),
                );
            }
            if instr.text.len() > MAX_LAUNCH_INSTRUCTIONS_BYTES {
                return Err(format!(
                    "launchConfig.instructions.text exceeds {} byte limit ({} bytes)",
                    MAX_LAUNCH_INSTRUCTIONS_BYTES,
                    instr.text.len()
                ));
            }
            if let Some(sha) = &instr.sha256 {
                if sha.is_empty()
                    || sha.len() > 64
                    || !sha.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err(
                        "launchConfig.instructions.sha256 must be 1..=64 ASCII hex characters"
                            .to_string(),
                    );
                }
            }
            for (field, val, max_len) in [
                ("roleId", &instr.role_id, 128usize),
                ("projectId", &instr.project_id, 128usize),
                ("versionTag", &instr.version_tag, 160usize),
            ] {
                if let Some(v) = val {
                    if v.trim().is_empty()
                        || v.len() > max_len
                        || v.chars().any(char::is_control)
                    {
                        return Err(format!(
                            "launchConfig.instructions.{field} must be 1..={max_len} non-control characters"
                        ));
                    }
                }
            }
        }

        Ok(())
    }

    /// True when the config has no settings, custom MCP servers, Hub grants, skills, or
    /// standing instructions.
    pub fn is_empty(&self) -> bool {
        self.settings.as_ref().is_none_or(Map::is_empty)
            && self.mcp_servers.is_empty()
            && self.hub_grants.is_empty()
            && self.skills.is_empty()
            && self.instructions.is_none()
    }
}

/// Deep-merge a Nexus-protected JSON object `overlay` on top of a caller-supplied `base` map so
/// Nexus-owned bridge keys (hooks, statusLine, nexus-bus, Hub suppression) always take precedence.
/// Bounded to [`MAX_LAUNCH_SETTINGS_DEPTH`] levels to prevent stack overflow on pathological inputs.
pub fn deep_merge_json_overlay(base: &mut Map<String, Value>, overlay: Map<String, Value>) {
    deep_merge_json_overlay_depth(base, overlay, 0);
}

fn deep_merge_json_overlay_depth(
    base: &mut Map<String, Value>,
    overlay: Map<String, Value>,
    depth: usize,
) {
    for (k, v) in overlay {
        if depth >= MAX_LAUNCH_SETTINGS_DEPTH {
            base.insert(k, v);
            continue;
        }
        match (base.get_mut(&k), v) {
            (Some(Value::Object(base_obj)), Value::Object(overlay_obj)) => {
                deep_merge_json_overlay_depth(base_obj, overlay_obj, depth + 1);
            }
            (_, val) => {
                base.insert(k, val);
            }
        }
    }
}

/// How a harness delivers or enforces one role capability surface.
#[typeshare]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleDeliverySupport {
    Native,
    Workaround,
    Unsupported,
}

/// Capability summary for one role delivery surface (instructions, skills, MCP tools, built-in tools).
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleSurfaceCapability {
    pub support: RoleDeliverySupport,
    pub mechanism: String,
    pub survives_compaction: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Honest per-harness report returned whenever role launch configuration is applied to a session.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleDeliveryCapabilityReport {
    pub harness: String,
    pub mode: String,
    pub instructions: RoleSurfaceCapability,
    pub skills: RoleSurfaceCapability,
    pub mcp_tools: RoleSurfaceCapability,
    pub builtin_tools: RoleSurfaceCapability,
    pub live_update_applied: bool,
    pub restart_required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limitations: Vec<String>,
}

/// Request to apply or clear a session's resolved launch configuration and role artifacts.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ApplyLaunchConfigRequest {
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_config: Option<LaunchConfig>,
}

/// Result of applying or clearing a session's launch configuration through the unified role adapter.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApplyLaunchConfigResponse {
    pub session_id: SessionId,
    pub applied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub report: RoleDeliveryCapabilityReport,
}
