//! Local per-agent soft focus toggles (`tools/list` prompt hygiene, NOT security grants).
//!
//! Defaults (approved 2026-12-02):
//! - `nexus_bus` and `playwright` enabled by default.
//! - `chrome_devtools` disabled by default.
//! - Soft focus by default (`strict_focus = false`): local callers are trusted; focus toggles
//!   filter `tools/list` without blocking explicit `tools/call` on valid local providers.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Mutex, RwLock};

use serde::{Deserialize, Serialize};

use crate::tokens::write_private_atomic;
use crate::types::{
    VerifiedCaller, BUILTIN_BUS_PROVIDER_ID, CHROME_DEVTOOLS_PROVIDER_ID,
    DEFAULT_BROWSER_PROVIDER_ID,
};

/// Default focus rules applied to all local agents unless overridden per-agent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FocusDefaults {
    #[serde(default)]
    pub enabled_providers: BTreeSet<String>,
    #[serde(default)]
    pub disabled_providers: BTreeSet<String>,
    /// Soft focus (false, default): focus toggles filter `tools/list` only.
    /// Strict focus (true): `tools/call` also refuses disabled providers.
    #[serde(default)]
    pub strict_focus: bool,
}

impl Default for FocusDefaults {
    fn default() -> Self {
        let mut enabled = BTreeSet::new();
        enabled.insert(BUILTIN_BUS_PROVIDER_ID.to_string());
        enabled.insert(DEFAULT_BROWSER_PROVIDER_ID.to_string());
        let mut disabled = BTreeSet::new();
        disabled.insert(CHROME_DEVTOOLS_PROVIDER_ID.to_string());
        Self {
            enabled_providers: enabled,
            disabled_providers: disabled,
            strict_focus: false,
        }
    }
}

/// Per-agent focus override (keyed by `agent_id` or `agent_name`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AgentFocusOverride {
    #[serde(default)]
    pub enable: BTreeSet<String>,
    #[serde(default)]
    pub disable: BTreeSet<String>,
    #[serde(default)]
    pub hide_tools: BTreeSet<String>,
}

/// On-disk / in-memory focus configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct FocusConfig {
    #[serde(default)]
    pub defaults: FocusDefaults,
    #[serde(default)]
    pub agents: BTreeMap<String, AgentFocusOverride>,
}

/// Thread-safe store for per-agent focus toggles with optional atomic JSON persistence.
pub struct FocusStore {
    state: RwLock<FocusConfig>,
    persist_path: Option<PathBuf>,
    persist_lock: Mutex<()>,
}

impl Default for FocusStore {
    fn default() -> Self {
        Self::in_memory()
    }
}

impl FocusStore {
    pub fn in_memory() -> Self {
        Self {
            state: RwLock::new(FocusConfig::default()),
            persist_path: None,
            persist_lock: Mutex::new(()),
        }
    }

    pub fn from_file(path: PathBuf) -> Self {
        let loaded = std::fs::read_to_string(&path)
            .ok()
            .and_then(|raw| serde_json::from_str::<FocusConfig>(&raw).ok())
            .unwrap_or_default();
        Self {
            state: RwLock::new(loaded),
            persist_path: Some(path),
            persist_lock: Mutex::new(()),
        }
    }

    pub fn snapshot(&self) -> FocusConfig {
        self.state.read().expect("focus lock poisoned").clone()
    }

    pub fn get_agent_override(&self, agent_key: &str) -> AgentFocusOverride {
        self.state
            .read()
            .expect("focus lock poisoned")
            .agents
            .get(agent_key)
            .cloned()
            .unwrap_or_default()
    }

    pub fn set_agent_override(
        &self,
        agent_key: impl Into<String>,
        override_cfg: AgentFocusOverride,
    ) -> Result<(), std::io::Error> {
        let _plock = self.persist_lock.lock().expect("focus persist lock poisoned");
        let mut next = self.state.read().expect("focus lock poisoned").clone();
        next.agents.insert(agent_key.into(), override_cfg);
        self.persist_if_configured(&next)?;
        *self.state.write().expect("focus lock poisoned") = next;
        Ok(())
    }

    pub fn set_strict_focus(&self, strict: bool) -> Result<(), std::io::Error> {
        let _plock = self.persist_lock.lock().expect("focus persist lock poisoned");
        let mut next = self.state.read().expect("focus lock poisoned").clone();
        next.defaults.strict_focus = strict;
        self.persist_if_configured(&next)?;
        *self.state.write().expect("focus lock poisoned") = next;
        Ok(())
    }

    pub fn strict_focus(&self) -> bool {
        self.state
            .read()
            .expect("focus lock poisoned")
            .defaults
            .strict_focus
    }

    /// Return whether `provider_id` itself is enabled in `tools/list` for `caller` (checked before
    /// calling `provider.list_tools()` so focus-disabled lazy providers never spawn on discovery).
    pub fn is_provider_enabled_in_list(&self, caller: &VerifiedCaller, provider_id: &str) -> bool {
        let guard = self.state.read().expect("focus lock poisoned");
        let agent_override = guard
            .agents
            .get(&caller.agent_id)
            .or_else(|| guard.agents.get(&caller.name));

        if let Some(ov) = agent_override {
            if ov.disable.contains(provider_id) {
                return false;
            }
            if ov.enable.contains(provider_id) {
                return true;
            }
        }
        !guard.defaults.disabled_providers.contains(provider_id)
    }

    /// Return whether a tool from `provider_id` should appear in `tools/list` for `caller`.
    ///
    /// Resolution order:
    /// 1. Built-in `nexus_bus` is enabled unless explicitly disabled in the agent's override.
    /// 2. Per-agent override (matched by `agent_id`, then `name`):
    ///    - If tool wire_name or tool_id is in `hide_tools` -> hidden.
    ///    - If `provider_id` is in `disable` -> hidden.
    ///    - If `provider_id` is in `enable` -> visible.
    /// 3. Defaults:
    ///    - If `provider_id` is in `defaults.disabled_providers` -> hidden.
    ///    - Otherwise visible (open local-trusted default for newly registered providers).
    pub fn is_visible_in_list(
        &self,
        caller: &VerifiedCaller,
        provider_id: &str,
        tool_id: &str,
        wire_name: &str,
    ) -> bool {
        let guard = self.state.read().expect("focus lock poisoned");
        let agent_override = guard
            .agents
            .get(&caller.agent_id)
            .or_else(|| guard.agents.get(&caller.name));

        if let Some(ov) = agent_override {
            if ov.hide_tools.contains(wire_name) || ov.hide_tools.contains(tool_id) {
                return false;
            }
            if ov.disable.contains(provider_id) {
                return false;
            }
            if ov.enable.contains(provider_id) {
                return true;
            }
        }

        if guard.defaults.disabled_providers.contains(provider_id) {
            return false;
        }
        true
    }

    /// Return whether a local `tools/call` is allowed under current focus mode.
    ///
    /// Under default soft focus (`strict_focus == false`), local callers are trusted and all valid
    /// local providers remain callable even if hidden from `tools/list`.
    pub fn is_callable_locally(
        &self,
        caller: &VerifiedCaller,
        provider_id: &str,
        tool_id: &str,
        wire_name: &str,
    ) -> bool {
        if !self.strict_focus() {
            return true;
        }
        self.is_visible_in_list(caller, provider_id, tool_id, wire_name)
    }

    fn persist_if_configured(&self, cfg: &FocusConfig) -> Result<(), std::io::Error> {
        let Some(path) = &self.persist_path else {
            return Ok(());
        };
        let bytes = serde_json::to_vec_pretty(cfg)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        write_private_atomic(path, &bytes)
    }
}
