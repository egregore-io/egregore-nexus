//! Agent memory and task limits (`MemoryHigh` / `MemoryMax` / `TasksMax`) and per-harness /
//! per-agent launch environment overrides (`GOMEMLIMIT`, `GOGC`, etc.).

use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const DEFAULT_AGENT_MEMORY_HIGH: &str = "2G";
pub const DEFAULT_AGENT_MEMORY_MAX: &str = "3G";
pub const DEFAULT_AGY_GOMEMLIMIT: &str = "1500MiB";
pub const DEFAULT_AGY_GOGC: &str = "50";
pub const MIN_FINITE_MEMORY_BYTES: u64 = 16 * 1024 * 1024;
pub const MIN_TASKS_MAX: u64 = 1;
pub const MAX_TASKS_MAX: u64 = 1_000_000;
pub const APPLY_POLICY_NEXT_NATURAL_RESTART: &str = "next_natural_restart";
pub const AGENT_MEMORY_SETTINGS_FILE: &str = "agent-memory.json";

const MAX_HARNESS_OVERRIDES: usize = 32;
const MAX_AGENT_OVERRIDES: usize = 256;
const MAX_ENV_ENTRIES_PER_PROFILE: usize = 64;
const MAX_HARNESS_ID_LEN: usize = 64;
const MAX_AGENT_ID_LEN: usize = 256;
const MAX_ENV_KEY_LEN: usize = 128;
const MAX_ENV_VAL_LEN: usize = 4096;

const RESERVED_ENV_PREFIXES: &[&str] = &["NEXUS_", "CODEX_", "DYLD_"];
const RESERVED_ENV_EXACT: &[&str] = &[
    "CLAUDE_CONFIG_DIR",
    "CLAUDE_CODE_SESSION_ID",
    "HERMES_HOME",
    "OPENCODE_HOME",
    "OPENCODE_CONFIG_DIR",
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "LD_PRELOAD",
    "LD_LIBRARY_PATH",
    "DBUS_SESSION_BUS_ADDRESS",
    "XDG_RUNTIME_DIR",
    "TERM",
    "COLORTERM",
    "NO_COLOR",
];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScopeMemoryLimits {
    #[serde(
        default,
        alias = "memory_high",
        skip_serializing_if = "Option::is_none"
    )]
    pub memory_high: Option<String>,
    #[serde(default, alias = "memory_max", skip_serializing_if = "Option::is_none")]
    pub memory_max: Option<String>,
    #[serde(default, alias = "tasks_max", skip_serializing_if = "Option::is_none")]
    pub tasks_max: Option<u64>,
}

impl ScopeMemoryLimits {
    pub fn is_empty(&self) -> bool {
        self.memory_high.is_none() && self.memory_max.is_none() && self.tasks_max.is_none()
    }
}

/// Per-agent memory limit policy mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentMemoryMode {
    /// Inherit global/harness defaults (no per-agent override stored).
    #[default]
    Inherit,
    /// Apply per-agent custom overrides layered on top of global/harness defaults.
    Custom,
    /// Explicitly disable `MemoryHigh`, `MemoryMax`, `TasksMax`, and `GOMEMLIMIT` for this agent
    /// even when global or harness defaults are configured.
    None,
}

impl AgentMemoryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Inherit => "inherit",
            Self::Custom => "custom",
            Self::None => "none",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryProfileOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<AgentMemoryMode>,
    #[serde(
        default,
        alias = "memory_high",
        skip_serializing_if = "Option::is_none"
    )]
    pub memory_high: Option<String>,
    #[serde(default, alias = "memory_max", skip_serializing_if = "Option::is_none")]
    pub memory_max: Option<String>,
    #[serde(default, alias = "tasks_max", skip_serializing_if = "Option::is_none")]
    pub tasks_max: Option<u64>,
    #[serde(
        default,
        alias = "agy_go_mem_limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub agy_go_mem_limit: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl MemoryProfileOverride {
    /// Effective mode for an entry stored in `agents`: omitting `mode` preserves legacy T-661
    /// custom overrides.
    pub fn effective_mode(&self) -> AgentMemoryMode {
        self.mode.unwrap_or(AgentMemoryMode::Custom)
    }

    pub fn has_custom_values(&self) -> bool {
        self.memory_high.is_some()
            || self.memory_max.is_some()
            || self.tasks_max.is_some()
            || self.agy_go_mem_limit.is_some()
            || !self.env.is_empty()
    }
}

pub type HarnessMemoryOverride = MemoryProfileOverride;
pub type AgentMemoryOverride = MemoryProfileOverride;

fn default_memory_high() -> Option<String> {
    Some(DEFAULT_AGENT_MEMORY_HIGH.to_string())
}

fn default_memory_max() -> Option<String> {
    Some(DEFAULT_AGENT_MEMORY_MAX.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GlobalMemorySettings {
    #[serde(default = "default_memory_high", alias = "memory_high")]
    pub memory_high: Option<String>,
    #[serde(default = "default_memory_max", alias = "memory_max")]
    pub memory_max: Option<String>,
    #[serde(default, alias = "tasks_max", skip_serializing_if = "Option::is_none")]
    pub tasks_max: Option<u64>,
    #[serde(
        default,
        alias = "agy_go_mem_limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub agy_go_mem_limit: Option<String>,
}

impl Default for GlobalMemorySettings {
    fn default() -> Self {
        Self {
            memory_high: default_memory_high(),
            memory_max: default_memory_max(),
            tasks_max: None,
            agy_go_mem_limit: None,
        }
    }
}

pub fn default_harness_memory_overrides() -> BTreeMap<String, MemoryProfileOverride> {
    let mut env = BTreeMap::new();
    env.insert("GOMEMLIMIT".to_string(), DEFAULT_AGY_GOMEMLIMIT.to_string());
    env.insert("GOGC".to_string(), DEFAULT_AGY_GOGC.to_string());

    let mut harnesses = BTreeMap::new();
    harnesses.insert(
        "agy".to_string(),
        MemoryProfileOverride {
            mode: None,
            memory_high: None,
            memory_max: None,
            tasks_max: None,
            agy_go_mem_limit: None,
            env,
        },
    );
    harnesses
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentMemorySettings {
    #[serde(default)]
    pub global: GlobalMemorySettings,
    #[serde(default = "default_harness_memory_overrides")]
    pub harnesses: BTreeMap<String, MemoryProfileOverride>,
    #[serde(default)]
    pub agents: BTreeMap<String, MemoryProfileOverride>,
}

impl Default for AgentMemorySettings {
    fn default() -> Self {
        Self {
            global: GlobalMemorySettings::default(),
            harnesses: default_harness_memory_overrides(),
            agents: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMemoryDefaults {
    pub memory_high: String,
    pub memory_max: String,
    pub harnesses: BTreeMap<String, MemoryProfileOverride>,
}

impl Default for AgentMemoryDefaults {
    fn default() -> Self {
        Self {
            memory_high: DEFAULT_AGENT_MEMORY_HIGH.to_string(),
            memory_max: DEFAULT_AGENT_MEMORY_MAX.to_string(),
            harnesses: default_harness_memory_overrides(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMemorySettingsResponse {
    pub defaults: AgentMemoryDefaults,
    pub global: GlobalMemorySettings,
    pub harnesses: BTreeMap<String, MemoryProfileOverride>,
    pub agents: BTreeMap<String, MemoryProfileOverride>,
    pub apply_policy: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentMemorySettingsUpdate {
    #[serde(default)]
    pub global: GlobalMemorySettings,
    #[serde(default = "default_harness_memory_overrides")]
    pub harnesses: BTreeMap<String, MemoryProfileOverride>,
    #[serde(default)]
    pub agents: BTreeMap<String, MemoryProfileOverride>,
    /// Echoed read-only defaults block from `GET`; accepted and ignored on `PUT`.
    #[serde(default)]
    pub defaults: Option<serde_json::Value>,
    #[serde(default)]
    pub apply_policy: Option<String>,
}

impl AgentMemorySettingsUpdate {
    pub fn into_settings(self) -> Result<AgentMemorySettings, String> {
        if let Some(policy) = self.apply_policy.as_deref() {
            if policy != APPLY_POLICY_NEXT_NATURAL_RESTART {
                return Err(format!(
                    "unsupported applyPolicy {policy:?}; expected {APPLY_POLICY_NEXT_NATURAL_RESTART:?}"
                ));
            }
        }
        let mut settings = AgentMemorySettings {
            global: self.global,
            harnesses: self.harnesses,
            agents: self.agents,
        };
        settings.validate()?;
        // Saving `mode: "inherit"` removes the override entry so the persisted map stays tidy.
        settings
            .agents
            .retain(|_, ov| ov.mode != Some(AgentMemoryMode::Inherit));
        Ok(settings)
    }
}

/// Effective memory/task limits resolved for a specific agent (for admin APIs and diagnostics).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveAgentMemoryLimits {
    pub mode: AgentMemoryMode,
    #[serde(
        default,
        alias = "memory_high",
        skip_serializing_if = "Option::is_none"
    )]
    pub memory_high: Option<String>,
    #[serde(default, alias = "memory_max", skip_serializing_if = "Option::is_none")]
    pub memory_max: Option<String>,
    #[serde(default, alias = "tasks_max", skip_serializing_if = "Option::is_none")]
    pub tasks_max: Option<u64>,
    #[serde(
        default,
        alias = "agy_go_mem_limit",
        skip_serializing_if = "Option::is_none"
    )]
    pub agy_go_mem_limit: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl EffectiveAgentMemoryLimits {
    /// Raw configured scope limits (`memory_high`, `memory_max`, `tasks_max`).
    pub fn scope_limits(&self) -> ScopeMemoryLimits {
        ScopeMemoryLimits {
            memory_high: self.memory_high.clone(),
            memory_max: self.memory_max.clone(),
            tasks_max: self.tasks_max,
        }
    }

    /// Systemd-normalized scope limits (finite memory values normalized to decimal bytes,
    /// `"infinity"` preserved verbatim, `tasks_max` validated).
    pub fn normalized_scope_limits(&self) -> Result<ScopeMemoryLimits, String> {
        let memory_high = self
            .memory_high
            .as_deref()
            .map(format_systemd_memory_property)
            .transpose()?;
        let memory_max = self
            .memory_max
            .as_deref()
            .map(format_systemd_memory_property)
            .transpose()?;
        let tasks_max = self.tasks_max.map(validate_tasks_max).transpose()?;
        Ok(ScopeMemoryLimits {
            memory_high,
            memory_max,
            tasks_max,
        })
    }
}

/// Per-agent memory settings wire response (`GET/PUT/DELETE .../agents/:agentId`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentMemoryAgentResponse {
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<String>,
    pub r#override: Option<MemoryProfileOverride>,
    pub effective: EffectiveAgentMemoryLimits,
    pub global: GlobalMemorySettings,
    pub apply_policy: String,
    pub applies_to_new_launches_only: bool,
}

/// Per-agent memory override update payload (`PUT .../agents/:agentId`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentMemoryAgentUpdate {
    #[serde(default)]
    pub mode: Option<AgentMemoryMode>,
    #[serde(default, alias = "memory_high")]
    pub memory_high: Option<String>,
    #[serde(default, alias = "memory_max")]
    pub memory_max: Option<String>,
    #[serde(default, alias = "tasks_max")]
    pub tasks_max: Option<u64>,
    #[serde(default, alias = "agy_go_mem_limit")]
    pub agy_go_mem_limit: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

impl AgentMemoryAgentUpdate {
    pub fn into_override(self) -> MemoryProfileOverride {
        MemoryProfileOverride {
            mode: Some(self.mode.unwrap_or(AgentMemoryMode::Custom)),
            memory_high: self.memory_high,
            memory_max: self.memory_max,
            tasks_max: self.tasks_max,
            agy_go_mem_limit: self.agy_go_mem_limit,
            env: self.env,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedAgentMemory {
    pub mode: AgentMemoryMode,
    pub memory_high: Option<String>,
    pub memory_max: Option<String>,
    pub tasks_max: Option<u64>,
    pub agy_go_mem_limit: Option<String>,
    pub env: BTreeMap<String, String>,
    pub unset_env: Vec<String>,
}

impl ResolvedAgentMemory {
    pub fn scope_limits(&self) -> ScopeMemoryLimits {
        ScopeMemoryLimits {
            memory_high: self.memory_high.clone(),
            memory_max: self.memory_max.clone(),
            tasks_max: self.tasks_max,
        }
    }
}

fn clamp_high_to_max(memory_high: Option<String>, memory_max: Option<&str>) -> Option<String> {
    if let (Some(high_str), Some(max_str)) = (memory_high.as_deref(), memory_max) {
        if let (Ok(Some(high_bytes)), Ok(Some(max_bytes))) = (
            parse_systemd_memory_bytes(high_str),
            parse_systemd_memory_bytes(max_str),
        ) {
            if high_bytes > max_bytes {
                return Some(max_str.to_string());
            }
        }
    }
    memory_high
}

impl AgentMemorySettings {
    pub fn to_response(&self) -> AgentMemorySettingsResponse {
        AgentMemorySettingsResponse {
            defaults: AgentMemoryDefaults::default(),
            global: self.global.clone(),
            harnesses: self.harnesses.clone(),
            agents: self.agents.clone(),
            apply_policy: APPLY_POLICY_NEXT_NATURAL_RESTART.to_string(),
        }
    }

    pub fn agent_response(
        &self,
        agent_id: &str,
        harness: Option<&str>,
    ) -> AgentMemoryAgentResponse {
        let normalized_harness = harness
            .map(|h| h.trim().to_ascii_lowercase())
            .filter(|h| !h.is_empty());
        AgentMemoryAgentResponse {
            agent_id: agent_id.to_string(),
            effective: self.effective_for_agent(normalized_harness.as_deref(), Some(agent_id)),
            harness: normalized_harness,
            r#override: self.agents.get(agent_id).cloned(),
            global: self.global.clone(),
            apply_policy: APPLY_POLICY_NEXT_NATURAL_RESTART.to_string(),
            applies_to_new_launches_only: true,
        }
    }

    fn resolve_agy_go_mem_limit(
        &self,
        agy_harness: Option<&MemoryProfileOverride>,
        agent_ov: Option<&MemoryProfileOverride>,
    ) -> Option<(String, String)> {
        let candidate = if let Some(val) = agent_ov.and_then(|a| a.agy_go_mem_limit.as_deref()) {
            Some(val)
        } else if let Some(val) = agent_ov.and_then(|a| a.env.get("GOMEMLIMIT").map(String::as_str))
        {
            Some(val)
        } else if let Some(val) = agy_harness.and_then(|h| h.agy_go_mem_limit.as_deref()) {
            Some(val)
        } else {
            let harness_env_limit =
                agy_harness.and_then(|h| h.env.get("GOMEMLIMIT").map(String::as_str));
            if let Some(val) = harness_env_limit {
                if val != DEFAULT_AGY_GOMEMLIMIT || self.global.agy_go_mem_limit.is_none() {
                    Some(val)
                } else {
                    self.global
                        .agy_go_mem_limit
                        .as_deref()
                        .or(harness_env_limit)
                }
            } else {
                self.global.agy_go_mem_limit.as_deref()
            }
        };

        // Validate and normalize to canonical `<bytes>B` (1..=i64::MAX). Fail closed if an
        // invalid/tampered value bypassed persistence validation.
        let raw = candidate?;
        let bytes = parse_go_mem_limit_bytes(raw).ok()?;
        Some((raw.to_string(), format!("{bytes}B")))
    }

    /// Resolve the effective limits for `agent_id`. When `harness` is known, delegates directly to
    /// [`Self::resolve`] so the admin wire readout matches launched runtime enforcement identically.
    /// When `harness` is `None` (unregistered agent), resolves `global < agents.<agent_id>`.
    pub fn effective_for_agent(
        &self,
        harness: Option<&str>,
        agent_id: Option<&str>,
    ) -> EffectiveAgentMemoryLimits {
        if let Some(h) = harness.map(str::trim).filter(|h| !h.is_empty()) {
            let resolved = self.resolve(h, agent_id);
            return EffectiveAgentMemoryLimits {
                mode: resolved.mode,
                memory_high: resolved.memory_high,
                memory_max: resolved.memory_max,
                tasks_max: resolved.tasks_max,
                agy_go_mem_limit: resolved.agy_go_mem_limit,
                env: resolved.env,
            };
        }

        let agent_ov = agent_id.and_then(|id| self.agents.get(id));
        let mode = match agent_ov {
            None => AgentMemoryMode::Inherit,
            Some(ov) => ov.effective_mode(),
        };
        if mode == AgentMemoryMode::None {
            return EffectiveAgentMemoryLimits {
                mode: AgentMemoryMode::None,
                memory_high: None,
                memory_max: None,
                tasks_max: None,
                agy_go_mem_limit: None,
                env: BTreeMap::new(),
            };
        }

        let memory_max = agent_ov
            .and_then(|a| a.memory_max.clone())
            .or_else(|| self.global.memory_max.clone());
        let memory_high = clamp_high_to_max(
            agent_ov
                .and_then(|a| a.memory_high.clone())
                .or_else(|| self.global.memory_high.clone()),
            memory_max.as_deref(),
        );
        let tasks_max = agent_ov.and_then(|a| a.tasks_max).or(self.global.tasks_max);
        let agy_go_mem_limit = agent_ov
            .and_then(|a| a.agy_go_mem_limit.clone())
            .or_else(|| agent_ov.and_then(|a| a.env.get("GOMEMLIMIT").cloned()))
            .or_else(|| self.global.agy_go_mem_limit.clone())
            .filter(|val| parse_go_mem_limit_bytes(val).is_ok());
        let env = agent_ov.map(|a| a.env.clone()).unwrap_or_default();

        EffectiveAgentMemoryLimits {
            mode,
            memory_high,
            memory_max,
            tasks_max,
            agy_go_mem_limit,
            env,
        }
    }

    pub fn resolve(&self, harness: &str, agent_id: Option<&str>) -> ResolvedAgentMemory {
        let harness_key = harness.trim().to_ascii_lowercase();
        let harness_ov = self.harnesses.get(&harness_key);
        let agent_ov = agent_id.and_then(|id| self.agents.get(id));
        let mode = match agent_ov {
            None => AgentMemoryMode::Inherit,
            Some(ov) => ov.effective_mode(),
        };

        if mode == AgentMemoryMode::None {
            return ResolvedAgentMemory {
                mode: AgentMemoryMode::None,
                memory_high: None,
                memory_max: None,
                tasks_max: None,
                agy_go_mem_limit: None,
                env: BTreeMap::new(),
                unset_env: vec!["GOMEMLIMIT".to_string()],
            };
        }

        let mut env = harness_ov.map(|h| h.env.clone()).unwrap_or_default();
        if let Some(agent) = agent_ov {
            for (key, value) in &agent.env {
                env.insert(key.clone(), value.clone());
            }
        }

        let agy_go_mem_limit = if harness_key == "agy" {
            // Strip any raw/tampered GOMEMLIMIT copied from profile env so only a validated,
            // canonical Go `<bytes>B` limit (1..=i64::MAX) is ever emitted.
            env.remove("GOMEMLIMIT");
            if let Some((display_limit, normalized_env)) =
                self.resolve_agy_go_mem_limit(harness_ov, agent_ov)
            {
                env.insert("GOMEMLIMIT".to_string(), normalized_env);
                Some(display_limit)
            } else {
                None
            }
        } else {
            None
        };

        let memory_max = agent_ov
            .and_then(|a| a.memory_max.clone())
            .or_else(|| harness_ov.and_then(|h| h.memory_max.clone()))
            .or_else(|| self.global.memory_max.clone());
        // Cross-layer guard: a harness override may tighten `memory_max` while an agent override
        // raises only `memory_high` (each valid against `global` independently). Clamp `memory_high`
        // down to `memory_max` so `systemd-run` never receives `MemoryHigh > MemoryMax`.
        let memory_high = clamp_high_to_max(
            agent_ov
                .and_then(|a| a.memory_high.clone())
                .or_else(|| harness_ov.and_then(|h| h.memory_high.clone()))
                .or_else(|| self.global.memory_high.clone()),
            memory_max.as_deref(),
        );
        let tasks_max = agent_ov
            .and_then(|a| a.tasks_max)
            .or_else(|| harness_ov.and_then(|h| h.tasks_max))
            .or(self.global.tasks_max);

        ResolvedAgentMemory {
            mode,
            memory_high,
            memory_max,
            tasks_max,
            agy_go_mem_limit,
            env,
            unset_env: Vec::new(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        let global_high =
            validate_opt_limit(self.global.memory_high.as_deref(), "global.memoryHigh")?;
        let global_max = validate_opt_limit(self.global.memory_max.as_deref(), "global.memoryMax")?;
        if let (Some(Some(high)), Some(Some(max))) = (global_high, global_max) {
            if high > max {
                return Err(format!(
                    "global memoryHigh ({}) must be <= memoryMax ({})",
                    self.global.memory_high.as_deref().unwrap_or_default(),
                    self.global.memory_max.as_deref().unwrap_or_default(),
                ));
            }
        }
        if let Some(tasks_max) = self.global.tasks_max {
            validate_tasks_max(tasks_max).map_err(|err| format!("global.tasksMax: {err}"))?;
        }
        if let Some(limit) = self.global.agy_go_mem_limit.as_deref() {
            validate_agy_go_mem_limit(limit)
                .map_err(|err| format!("global.agyGoMemLimit: {err}"))?;
        }

        if self.harnesses.len() > MAX_HARNESS_OVERRIDES {
            return Err(format!(
                "harnesses exceeds maximum of {MAX_HARNESS_OVERRIDES} entries"
            ));
        }
        for (harness_id, ov) in &self.harnesses {
            validate_harness_id(harness_id)?;
            if matches!(
                ov.mode,
                Some(AgentMemoryMode::Inherit | AgentMemoryMode::None)
            ) {
                return Err(format!(
                    "harnesses.{harness_id}: mode {:?} is only supported for per-agent overrides",
                    ov.mode.unwrap().as_str()
                ));
            }
            validate_profile_override(
                &format!("harnesses.{harness_id}"),
                ov,
                &self.global,
                global_high,
                global_max,
            )?;
        }

        if self.agents.len() > MAX_AGENT_OVERRIDES {
            return Err(format!(
                "agents exceeds maximum of {MAX_AGENT_OVERRIDES} entries"
            ));
        }
        for (agent_id, ov) in &self.agents {
            validate_agent_id(agent_id)?;
            match ov.mode {
                Some(mode @ (AgentMemoryMode::Inherit | AgentMemoryMode::None)) => {
                    if ov.has_custom_values() {
                        return Err(format!(
                            "agents.{agent_id}: mode {:?} cannot set memoryHigh, memoryMax, tasksMax, agyGoMemLimit, or env",
                            mode.as_str()
                        ));
                    }
                }
                None | Some(AgentMemoryMode::Custom) => {
                    validate_profile_override(
                        &format!("agents.{agent_id}"),
                        ov,
                        &self.global,
                        global_high,
                        global_max,
                    )?;
                }
            }
        }

        Ok(())
    }
}

/// Parse a systemd memory limit string (`"2G"`, `"1500MiB"`, `"1.5G"`, `"16777216"`, `"infinity"`).
///
/// Returns `Ok(None)` for `"infinity"` and `Ok(Some(bytes))` for finite limits >= 16 MiB.
pub fn parse_systemd_memory_bytes(raw: &str) -> Result<Option<u64>, String> {
    if raw.is_empty() {
        return Err("memory limit must not be empty".to_string());
    }
    if raw.trim() != raw
        || raw
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '=' | ',' | '/'))
    {
        return Err(format!(
            "memory limit {raw:?} contains disallowed whitespace or control/separator characters"
        ));
    }
    if raw == "infinity" {
        return Ok(None);
    }

    let suffix_table: &[(&str, u128)] = &[
        ("TiB", 1024_u128.pow(4)),
        ("GiB", 1024_u128.pow(3)),
        ("MiB", 1024_u128.pow(2)),
        ("KiB", 1024_u128),
        ("T", 1024_u128.pow(4)),
        ("G", 1024_u128.pow(3)),
        ("M", 1024_u128.pow(2)),
        ("K", 1024_u128),
    ];

    let mut matched_unit: Option<(&str, u128)> = None;
    for &(suffix, multiplier) in suffix_table {
        if let Some(num) = raw.strip_suffix(suffix) {
            matched_unit = Some((num, multiplier));
            break;
        }
    }

    let (num_str, multiplier, allow_decimal) = match matched_unit {
        Some((num, multiplier)) => (num, multiplier, true),
        None => (raw, 1_u128, false),
    };

    if num_str.is_empty() {
        return Err(format!(
            "invalid memory limit {raw:?}: missing numeric value"
        ));
    }

    let (whole_str, frac_str) = match num_str.split_once('.') {
        Some((whole, frac)) => {
            if !allow_decimal {
                return Err(format!(
                    "invalid memory limit {raw:?}: fractional bytes require a unit suffix (K/M/G/T)"
                ));
            }
            if whole.is_empty()
                || frac.is_empty()
                || frac.len() > 3
                || !whole.bytes().all(|b| b.is_ascii_digit())
                || !frac.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(format!("invalid memory limit {raw:?}"));
            }
            (whole, Some(frac))
        }
        None => {
            if !num_str.bytes().all(|b| b.is_ascii_digit()) {
                return Err(format!("invalid memory limit {raw:?}"));
            }
            if !allow_decimal && num_str.starts_with('0') {
                return Err(format!("invalid byte memory limit {raw:?}"));
            }
            (num_str, None)
        }
    };

    let whole = whole_str
        .parse::<u128>()
        .map_err(|_| format!("invalid memory limit {raw:?}"))?;
    let (frac, scale) = match frac_str {
        Some(f) => {
            let parsed = f
                .parse::<u128>()
                .map_err(|_| format!("invalid memory limit {raw:?}"))?;
            (parsed, 10_u128.pow(f.len() as u32))
        }
        None => (0_u128, 1_u128),
    };

    let scaled = whole
        .checked_mul(scale)
        .and_then(|v| v.checked_add(frac))
        .and_then(|v| v.checked_mul(multiplier))
        .ok_or_else(|| format!("memory limit {raw:?} overflows 64-bit byte range"))?;
    let bytes_u128 = scaled / scale;
    if bytes_u128 == 0 {
        return Err(format!("memory limit {raw:?} must be greater than zero"));
    }
    let bytes =
        u64::try_from(bytes_u128).map_err(|_| format!("memory limit {raw:?} exceeds u64::MAX"))?;
    if bytes < MIN_FINITE_MEMORY_BYTES {
        return Err(format!(
            "memory limit {raw:?} ({bytes} bytes) is below minimum {MIN_FINITE_MEMORY_BYTES} bytes (16 MiB)"
        ));
    }
    Ok(Some(bytes))
}

/// Validate and normalize a systemd memory limit string for `systemd-run --property=...`.
///
/// `"infinity"` is preserved verbatim; finite values are normalized to decimal byte strings
/// (accepted by systemd v249+ `parse_size`, which rejects binary IEC suffixes such as `MiB`/`TiB`).
pub fn format_systemd_memory_property(raw: &str) -> Result<String, String> {
    match parse_systemd_memory_bytes(raw)? {
        None => Ok("infinity".to_string()),
        Some(bytes) => Ok(bytes.to_string()),
    }
}

/// Validate a positive `TasksMax` process/thread count (`1..=1_000_000`).
pub fn validate_tasks_max(value: u64) -> Result<u64, String> {
    if !(MIN_TASKS_MAX..=MAX_TASKS_MAX).contains(&value) {
        return Err(format!(
            "tasksMax ({value}) must be between {MIN_TASKS_MAX} and {MAX_TASKS_MAX}"
        ));
    }
    Ok(value)
}

/// Validate and format `TasksMax` for `systemd-run --property=TasksMax=...`.
pub fn format_systemd_tasks_max_property(value: u64) -> Result<String, String> {
    Ok(validate_tasks_max(value)?.to_string())
}

/// Parse an Antigravity `GOMEMLIMIT` value using Go's `runtime/string.go::parseByteCount`
/// grammar (`^\d+(B|KiB|MiB|GiB|TiB)?$`, strictly case-sensitive units) bounded to Go's
/// positive signed `int64` range (`1..=9_223_372_036_854_775_807`, i.e., `1..=i64::MAX`).
///
/// Rejects systemd-only forms (`2G`, `2048MB`, `2GB`, `512K`, `512M`, `1T`, `100%`, `8EiB`),
/// fractional numbers (`1.5GiB`), zero (`0`, `0B`), negative values (`-1GiB`), lowercase/mixed-case
/// units (`2gib`), `"infinity"`, and signed `int64` overflow.
pub fn parse_go_mem_limit_bytes(raw: &str) -> Result<i64, String> {
    if raw.is_empty() {
        return Err("agyGoMemLimit must not be empty".to_string());
    }

    let suffix_table: &[(&str, i64)] = &[
        ("TiB", 1024_i64.pow(4)),
        ("GiB", 1024_i64.pow(3)),
        ("MiB", 1024_i64.pow(2)),
        ("KiB", 1024_i64),
        ("B", 1_i64),
    ];

    let mut matched_unit: Option<(&str, i64)> = None;
    for &(suffix, multiplier) in suffix_table {
        if let Some(num) = raw.strip_suffix(suffix) {
            matched_unit = Some((num, multiplier));
            break;
        }
    }

    let (num_str, multiplier) = matched_unit.unwrap_or((raw, 1_i64));
    if num_str.is_empty() || !num_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!(
            "invalid Go GOMEMLIMIT {raw:?}: expected positive integer bytes or integer with B/KiB/MiB/GiB/TiB suffix"
        ));
    }

    let count = num_str.parse::<i64>().map_err(|_| {
        format!(
            "Go GOMEMLIMIT {raw:?} overflows signed 64-bit integer range (1..={})",
            i64::MAX
        )
    })?;
    if count == 0 {
        return Err(format!("Go GOMEMLIMIT {raw:?} must be greater than zero"));
    }

    count.checked_mul(multiplier).ok_or_else(|| {
        format!(
            "Go GOMEMLIMIT {raw:?} overflows signed 64-bit integer range (1..={})",
            i64::MAX
        )
    })
}

/// Format a validated Go `GOMEMLIMIT` value as a canonical Go integer-byte string (`<bytes>B`).
pub fn format_go_mem_limit_bytes(raw: &str) -> Result<String, String> {
    let bytes = parse_go_mem_limit_bytes(raw)?;
    Ok(format!("{bytes}B"))
}

/// Validate an Antigravity `GOMEMLIMIT` override string against Go's `runtime/string.go::parseByteCount`
/// grammar (`^\d+(B|KiB|MiB|GiB|TiB)?$`) and positive signed `int64` range (`1..=i64::MAX`).
pub fn validate_agy_go_mem_limit(raw: &str) -> Result<(), String> {
    validate_launch_env_entry("GOMEMLIMIT", raw)?;
    if raw == "infinity" {
        return Err(
            "agyGoMemLimit does not accept \"infinity\"; use mode \"none\" to disable limits"
                .to_string(),
        );
    }
    parse_go_mem_limit_bytes(raw)?;
    Ok(())
}

pub fn validate_launch_env_entry(key: &str, val: &str) -> Result<(), String> {
    if key.is_empty() || key.len() > MAX_ENV_KEY_LEN {
        return Err(format!(
            "environment variable name {key:?} must be 1..={MAX_ENV_KEY_LEN} characters"
        ));
    }
    let bytes = key.as_bytes();
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        || !bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(format!(
            "environment variable name {key:?} must match ^[A-Za-z_][A-Za-z0-9_]*$"
        ));
    }
    let upper = key.to_ascii_uppercase();
    if RESERVED_ENV_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
        || RESERVED_ENV_EXACT.contains(&upper.as_str())
    {
        return Err(format!("environment variable {key:?} is reserved by Nexus"));
    }
    if val.len() > MAX_ENV_VAL_LEN {
        return Err(format!(
            "environment variable {key:?} value exceeds {MAX_ENV_VAL_LEN} bytes"
        ));
    }
    if val.bytes().any(|b| matches!(b, b'\0' | b'\r' | b'\n')) {
        return Err(format!(
            "environment variable {key:?} value must not contain NUL or newline characters"
        ));
    }
    Ok(())
}

fn validate_opt_limit(raw: Option<&str>, field: &str) -> Result<Option<Option<u64>>, String> {
    match raw {
        None => Ok(None),
        Some(value) => parse_systemd_memory_bytes(value)
            .map(Some)
            .map_err(|err| format!("{field}: {err}")),
    }
}

pub fn validate_harness_id(harness_id: &str) -> Result<(), String> {
    if harness_id.is_empty() || harness_id.len() > MAX_HARNESS_ID_LEN {
        return Err(format!(
            "harness id {harness_id:?} must be 1..={MAX_HARNESS_ID_LEN} characters"
        ));
    }
    let bytes = harness_id.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        || !bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
    {
        return Err(format!(
            "harness id {harness_id:?} must match ^[a-z0-9][a-z0-9_-]*$"
        ));
    }
    Ok(())
}

pub fn validate_agent_id(agent_id: &str) -> Result<(), String> {
    if agent_id.is_empty() || agent_id.len() > MAX_AGENT_ID_LEN {
        return Err(format!(
            "agent id {agent_id:?} must be 1..={MAX_AGENT_ID_LEN} characters"
        ));
    }
    if !agent_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(format!("agent id {agent_id:?} must match ^[a-zA-Z0-9_-]+$"));
    }
    Ok(())
}

fn validate_profile_override(
    scope: &str,
    ov: &MemoryProfileOverride,
    global: &GlobalMemorySettings,
    global_high: Option<Option<u64>>,
    global_max: Option<Option<u64>>,
) -> Result<(), String> {
    let own_high = validate_opt_limit(ov.memory_high.as_deref(), &format!("{scope}.memoryHigh"))?;
    let own_max = validate_opt_limit(ov.memory_max.as_deref(), &format!("{scope}.memoryMax"))?;
    if let (Some(Some(high)), Some(Some(max))) = (own_high, own_max) {
        if high > max {
            return Err(format!(
                "{scope}: memoryHigh ({}) must be <= memoryMax ({})",
                ov.memory_high.as_deref().unwrap_or_default(),
                ov.memory_max.as_deref().unwrap_or_default(),
            ));
        }
    }

    let eff_high = own_high.or(global_high);
    let eff_max = own_max.or(global_max);
    if let (Some(Some(high)), Some(Some(max))) = (eff_high, eff_max) {
        if high > max {
            let high_label = ov
                .memory_high
                .as_deref()
                .or(global.memory_high.as_deref())
                .unwrap_or_default();
            let max_label = ov
                .memory_max
                .as_deref()
                .or(global.memory_max.as_deref())
                .unwrap_or_default();
            return Err(format!(
                "{scope}: effective memoryHigh ({high_label}) must be <= effective memoryMax ({max_label})"
            ));
        }
    }

    if let Some(tasks_max) = ov.tasks_max {
        validate_tasks_max(tasks_max).map_err(|err| format!("{scope}.tasksMax: {err}"))?;
    }
    if let Some(limit) = ov.agy_go_mem_limit.as_deref() {
        validate_agy_go_mem_limit(limit).map_err(|err| format!("{scope}.agyGoMemLimit: {err}"))?;
        if let Some(env_limit) = ov.env.get("GOMEMLIMIT").map(String::as_str) {
            if env_limit != limit {
                return Err(format!(
                    "{scope}: agyGoMemLimit ({limit}) conflicts with env.GOMEMLIMIT ({env_limit})"
                ));
            }
        }
    }

    if ov.env.len() > MAX_ENV_ENTRIES_PER_PROFILE {
        return Err(format!(
            "{scope}.env exceeds maximum of {MAX_ENV_ENTRIES_PER_PROFILE} entries"
        ));
    }
    for (key, value) in &ov.env {
        validate_launch_env_entry(key, value).map_err(|err| format!("{scope}.env: {err}"))?;
    }
    Ok(())
}

pub fn agent_memory_settings_path(nexus_home: &Path) -> PathBuf {
    nexus_home.join(AGENT_MEMORY_SETTINGS_FILE)
}

pub fn read_agent_memory_settings(
    nexus_home: &Path,
) -> Result<Option<AgentMemorySettings>, String> {
    let path = agent_memory_settings_path(nexus_home);
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("stat {}: {error}", path.display())),
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(format!(
            "refusing non-regular or symlinked agent memory settings at {}",
            path.display()
        ));
    }
    let mut file =
        std::fs::File::open(&path).map_err(|error| format!("open {}: {error}", path.display()))?;
    let opened_meta = file
        .metadata()
        .map_err(|error| format!("fstat {}: {error}", path.display()))?;
    if !opened_meta.is_file() {
        return Err(format!(
            "refusing non-regular agent memory settings at {}",
            path.display()
        ));
    }
    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .map_err(|error| format!("read {}: {error}", path.display()))?;
    let settings: AgentMemorySettings =
        serde_json::from_str(&raw).map_err(|error| format!("parse {}: {error}", path.display()))?;
    settings
        .validate()
        .map_err(|error| format!("validate {}: {error}", path.display()))?;
    Ok(Some(settings))
}

fn replace_file_atomically(temporary: &Path, destination: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::rename(temporary, destination)
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{
            MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
        };
        let src: Vec<u16> = temporary
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let dst: Vec<u16> = destination
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        // SAFETY: `src` and `dst` are valid NUL-terminated UTF-16 buffers for the duration of the call.
        let ok = unsafe {
            MoveFileExW(
                src.as_ptr(),
                dst.as_ptr(),
                MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
            )
        };
        if ok == 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(())
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        std::fs::rename(temporary, destination)
    }
}

pub fn persist_agent_memory_settings(
    nexus_home: &Path,
    settings: &AgentMemorySettings,
) -> Result<(), String> {
    persist_agent_memory_settings_with_replace(nexus_home, settings, replace_file_atomically)
}

#[doc(hidden)]
pub fn persist_agent_memory_settings_with_replace<F>(
    nexus_home: &Path,
    settings: &AgentMemorySettings,
    replace: F,
) -> Result<(), String>
where
    F: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    settings.validate()?;
    std::fs::create_dir_all(nexus_home)
        .map_err(|error| format!("create {}: {error}", nexus_home.display()))?;

    let path = agent_memory_settings_path(nexus_home);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(format!(
                    "refusing to overwrite non-regular or symlinked path {}",
                    path.display()
                ));
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(format!("stat {}: {error}", path.display())),
    }

    let encoded = serde_json::to_string_pretty(settings)
        .map_err(|error| format!("serialize agent memory settings: {error}"))?;
    let temporary = nexus_home.join(format!(
        ".{AGENT_MEMORY_SETTINGS_FILE}.tmp-{}-{}",
        std::process::id(),
        Uuid::new_v4()
    ));

    let write_result = (|| -> std::io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&temporary)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(encoded.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(error) = write_result {
        let _ = std::fs::remove_file(&temporary);
        return Err(format!("write {}: {error}", temporary.display()));
    }

    if let Err(error) = replace(&temporary, &path) {
        let _ = std::fs::remove_file(&temporary);
        return Err(format!(
            "rename {} to {}: {error}",
            temporary.display(),
            path.display()
        ));
    }
    Ok(())
}
