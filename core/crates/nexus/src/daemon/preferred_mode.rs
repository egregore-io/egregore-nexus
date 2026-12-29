//! Durable per-identity headed/headless mode preference (T-1864).
//!
//! The acceptance rule: every agent's chat stays as he left it, with the same headed or
//! headless mode across restarts, resumes, installs, rollbacks, and crash recovery. Never
//! auto-switch modes. Persist the chosen mode per identity and restore it whenever a session
//! row's transport needs rehydration or verification.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Persisted execution mode for a registered agent identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PersistedRuntimeMode {
    Headed,
    Headless,
}

impl PersistedRuntimeMode {
    pub fn from_transport(transport: Option<&str>) -> Option<Self> {
        match transport.map(str::trim) {
            Some("acp") => Some(Self::Headless),
            Some("pty") | Some("codex-appserver") | Some("opencode-plugin") => Some(Self::Headed),
            _ => None,
        }
    }

    pub fn is_headless(self) -> bool {
        matches!(self, Self::Headless)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Headed => "headed",
            Self::Headless => "headless",
        }
    }

    /// Canonical Nexus transport label for `(harness, mode)`.
    pub fn transport_for_harness(self, harness: &str) -> &'static str {
        match self {
            Self::Headless => "acp",
            Self::Headed => match harness.trim().to_ascii_lowercase().as_str() {
                "codex" => "codex-appserver",
                "opencode" => "opencode-plugin",
                _ => "pty",
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityModeRecord {
    pub agent_id: String,
    pub mode: PersistedRuntimeMode,
    pub transport: String,
    pub harness: Option<String>,
    pub updated_at_ms: i64,
}

fn mode_file_path(nexus_home: &Path, agent_id: &str) -> Option<PathBuf> {
    let trimmed = agent_id.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
    {
        return None;
    }
    Some(
        nexus_home
            .join("runtime")
            .join("preferred-modes")
            .join(format!("{trimmed}.json")),
    )
}

/// Atomically persist the operator-chosen mode for `agent_id`.
pub fn save_identity_mode(
    nexus_home: &Path,
    agent_id: &str,
    mode: PersistedRuntimeMode,
    harness: Option<&str>,
    transport: Option<&str>,
) -> std::io::Result<()> {
    let Some(path) = mode_file_path(nexus_home, agent_id) else {
        return Ok(());
    };
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let resolved_transport = transport
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            mode.transport_for_harness(harness.unwrap_or("claude"))
                .to_string()
        });
    let record = IdentityModeRecord {
        agent_id: agent_id.trim().to_string(),
        mode,
        transport: resolved_transport,
        harness: harness.map(|h| h.trim().to_string()),
        updated_at_ms: nexus_common::now(),
    };
    let bytes = serde_json::to_vec_pretty(&record)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = path.with_extension(format!("json.tmp.{}", std::process::id()));
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

/// Load the persisted preferred mode record for `agent_id`, if present.
pub fn load_identity_mode(nexus_home: &Path, agent_id: &str) -> Option<IdentityModeRecord> {
    let path = mode_file_path(nexus_home, agent_id)?;
    let raw = std::fs::read(&path).ok()?;
    serde_json::from_slice(&raw).ok()
}

/// Resolve the effective transport for a session row, preferring the row's persisted transport
/// and falling back to the identity's durable `preferred-mode.json` if the row's transport was
/// cleared or absent (e.g. after rollback). Never auto-switches a populated mode.
pub fn resolve_effective_transport(
    nexus_home: &Path,
    agent_id: Option<&str>,
    row_transport: Option<&str>,
    harness: Option<&str>,
) -> Option<String> {
    if let Some(t) = row_transport.map(str::trim).filter(|t| !t.is_empty()) {
        return Some(t.to_string());
    }
    let aid = agent_id?;
    let saved = load_identity_mode(nexus_home, aid)?;
    if !saved.transport.trim().is_empty() {
        Some(saved.transport)
    } else {
        Some(
            saved
                .mode
                .transport_for_harness(harness.unwrap_or("claude"))
                .to_string(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persists_and_restores_mixed_fleet_modes_across_restarts_and_rollbacks() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();

        save_identity_mode(
            home,
            "a_triage",
            PersistedRuntimeMode::Headed,
            Some("claude"),
            Some("pty"),
        )
        .unwrap();
        save_identity_mode(
            home,
            "a_kernel",
            PersistedRuntimeMode::Headless,
            Some("agy"),
            Some("acp"),
        )
        .unwrap();
        save_identity_mode(
            home,
            "a_rover",
            PersistedRuntimeMode::Headed,
            Some("codex"),
            Some("codex-appserver"),
        )
        .unwrap();

        // Explicit transport stays untouched (never auto-switched).
        assert_eq!(
            resolve_effective_transport(home, Some("a_triage"), Some("pty"), Some("claude"))
                .as_deref(),
            Some("pty")
        );
        assert_eq!(
            resolve_effective_transport(home, Some("a_kernel"), Some("acp"), Some("agy"))
                .as_deref(),
            Some("acp")
        );

        // If a rollback or fresh bind clears row.transport, restore exact persisted mode per identity.
        assert_eq!(
            resolve_effective_transport(home, Some("a_triage"), None, Some("claude")).as_deref(),
            Some("pty")
        );
        assert_eq!(
            resolve_effective_transport(home, Some("a_kernel"), None, Some("agy")).as_deref(),
            Some("acp")
        );
        assert_eq!(
            resolve_effective_transport(home, Some("a_rover"), None, Some("codex")).as_deref(),
            Some("codex-appserver")
        );

        // Switching mode explicitly updates the persisted preference.
        save_identity_mode(
            home,
            "a_kernel",
            PersistedRuntimeMode::Headed,
            Some("agy"),
            Some("pty"),
        )
        .unwrap();
        assert_eq!(
            load_identity_mode(home, "a_kernel").unwrap().mode,
            PersistedRuntimeMode::Headed
        );
    }
}
