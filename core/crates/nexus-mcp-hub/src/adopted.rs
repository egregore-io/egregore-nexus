//! Adopted non-Hub MCP server registry (`adopted_providers.json`, `0600` atomic write) with
//! vaulted secret storage and per-agent default-parity scoping (Grants Slice 2b).
//!
//! Security invariants:
//! - Raw HTTP headers (API keys, Bearer tokens) and sensitive stdio env vars NEVER appear in
//!   `adopted_providers.json`, logs, or generated harness configs; they are stored encrypted in
//!   [`SecretVault`] (`adopted/<providerId>/{header,env}/<name>`) and injected live by the Hub.
//! - Original source files (`.mcp.json`, `~/.claude.json`, `~/.codex/config.toml`) are NEVER
//!   modified; their source label & original server name are preserved as provenance metadata.
//! - Default state equals today: each adopted server tracks `default_agents` (the exact agents
//!   that originally had it configured), so adopting a server never exposes it to unrelated
//!   agents until an operator explicitly toggles it on in the Hub.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::tokens::write_private_atomic;
use crate::types::{validate_provider_id, HubError, McpProvider, BUILTIN_BUS_PROVIDER_ID};
use crate::upstream::{ManagedStdioConfig, ManagedStdioProvider};
use crate::upstream_http::{validate_upstream_http_url, ManagedHttpConfig, ManagedHttpProvider};
use crate::vault::SecretVault;

pub const ADOPTED_SCHEMA_VERSION: u32 = 1;
const DEFAULT_ADOPTED_IDLE_TTL_SEC: u64 = 300;

/// Transport configuration supplied to `providers.adopt` (may carry raw secret headers/env which
/// are immediately vaulted and never persisted in plaintext).
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AdoptTransportSpec {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
    Http {
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
}

/// Request payload for Hub IPC `providers.adopt`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdoptProviderRequest {
    pub original_name: String,
    #[serde(default)]
    pub display_name: Option<String>,
    pub source: String,
    #[serde(default)]
    pub for_agent_id: Option<String>,
    pub transport: AdoptTransportSpec,
}

/// Persisted, secret-free transport definition stored in `adopted_providers.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PersistedAdoptedTransport {
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        /// Map of env var name -> [`SecretVault`] key (zero raw secret values on disk).
        #[serde(default)]
        env_vault_keys: BTreeMap<String, String>,
    },
    Http {
        url: String,
        /// Map of HTTP header name -> [`SecretVault`] key (zero raw secret values on disk).
        #[serde(default)]
        header_vault_keys: BTreeMap<String, String>,
    },
}

/// One persisted adopted provider entry (`adopted_providers.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdoptedProviderRecord {
    pub provider_id: String,
    pub original_name: String,
    pub display_name: String,
    pub source: String,
    /// Additional sources that also declared this same provider.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub sources: BTreeSet<String>,
    /// Exact agent IDs that had this server configured prior to adoption (default parity scope).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub default_agents: BTreeSet<String>,
    pub transport: PersistedAdoptedTransport,
    pub adopted_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdoptedProvidersDocument {
    pub version: u32,
    #[serde(default)]
    pub providers: BTreeMap<String, AdoptedProviderRecord>,
}

/// Public summary of one adopted provider (contains ONLY key names, never secret values).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdoptedProviderView {
    pub provider_id: String,
    pub original_name: String,
    pub display_name: String,
    pub source: String,
    pub sources: Vec<String>,
    pub default_agents: Vec<String>,
    pub transport_kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    pub secret_key_names: Vec<String>,
}

impl From<&AdoptedProviderRecord> for AdoptedProviderView {
    fn from(r: &AdoptedProviderRecord) -> Self {
        let (transport_kind, url, command, secret_key_names) = match &r.transport {
            PersistedAdoptedTransport::Stdio {
                command,
                env_vault_keys,
                ..
            } => (
                "stdio".to_string(),
                None,
                Some(command.clone()),
                env_vault_keys.keys().cloned().collect(),
            ),
            PersistedAdoptedTransport::Http {
                url,
                header_vault_keys,
            } => (
                "http".to_string(),
                Some(url.clone()),
                None,
                header_vault_keys.keys().cloned().collect(),
            ),
        };
        Self {
            provider_id: r.provider_id.clone(),
            original_name: r.original_name.clone(),
            display_name: r.display_name.clone(),
            source: r.source.clone(),
            sources: r.sources.iter().cloned().collect(),
            default_agents: r.default_agents.iter().cloned().collect(),
            transport_kind,
            url,
            command,
            secret_key_names,
        }
    }
}

/// Result returned by `providers.adopt`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdoptProviderResult {
    pub provider_id: String,
    pub original_name: String,
    pub adopted: bool,
    pub changed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped_reason: Option<String>,
}

/// Normalize an arbitrary MCP server name (e.g. `"agents-ui"`, `"chrome-devtools"`, `"lens"`)
/// into a valid Hub provider ID (`^[a-z][a-z0-9_]{0,31}$`, never containing `"__"`).
pub fn normalize_adopted_provider_id(original_name: &str) -> Result<String, HubError> {
    let trimmed = original_name.trim();
    if trimmed.is_empty() {
        return Err(HubError::InvalidIdentifier(
            "adopted MCP server name must not be empty".into(),
        ));
    }
    let mut out = String::with_capacity(trimmed.len() + 2);
    let mut prev_underscore = false;
    for ch in trimmed.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_underscore = false;
        } else if !prev_underscore && !out.is_empty() {
            out.push('_');
            prev_underscore = true;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() || !out.as_bytes()[0].is_ascii_lowercase() {
        out = format!("p_{out}");
    }
    if out.len() > 32 {
        out.truncate(32);
        while out.ends_with('_') {
            out.pop();
        }
    }
    // Guarantee no double-underscore separator even after truncation.
    while out.contains("__") {
        out = out.replace("__", "_");
    }
    validate_provider_id(&out)?;
    Ok(out)
}

/// True when `name` refers to the Hub's own built-in entry and must never be adopted as an
/// external server.
pub fn is_hub_reserved_server_name(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "nexus-bus" | "nexus_bus" | "nexus-mcp-hub" | "nexus_mcp_hub" | "nexus-hub"
    )
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn vault_header_key(provider_id: &str, header_name: &str) -> String {
    format!("adopted/{provider_id}/header/{header_name}")
}

fn vault_env_key(provider_id: &str, env_name: &str) -> String {
    format!("adopted/{provider_id}/env/{env_name}")
}

/// Thread-safe, atomically persisted (`0600`) store of adopted non-Hub MCP server definitions.
pub struct AdoptedProviderRegistry {
    path: Option<PathBuf>,
    doc: RwLock<AdoptedProvidersDocument>,
}

impl AdoptedProviderRegistry {
    pub fn in_memory() -> Self {
        Self {
            path: None,
            doc: RwLock::new(AdoptedProvidersDocument {
                version: ADOPTED_SCHEMA_VERSION,
                providers: BTreeMap::new(),
            }),
        }
    }

    pub fn from_file(path: PathBuf) -> Result<Self, HubError> {
        let doc = if path.exists() {
            let meta = std::fs::symlink_metadata(&path).map_err(|err| {
                HubError::Internal(format!(
                    "stat adopted providers file '{}': {err}",
                    path.display()
                ))
            })?;
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(HubError::Internal(format!(
                    "refusing non-regular adopted providers file '{}'",
                    path.display()
                )));
            }
            let raw = std::fs::read_to_string(&path).map_err(|err| {
                HubError::Internal(format!(
                    "read adopted providers file '{}': {err}",
                    path.display()
                ))
            })?;
            serde_json::from_str::<AdoptedProvidersDocument>(&raw).map_err(|err| {
                HubError::Internal(format!(
                    "parse adopted providers file '{}': {err}",
                    path.display()
                ))
            })?
        } else {
            AdoptedProvidersDocument {
                version: ADOPTED_SCHEMA_VERSION,
                providers: BTreeMap::new(),
            }
        };
        Ok(Self {
            path: Some(path),
            doc: RwLock::new(doc),
        })
    }

    fn persist_locked(&self, doc: &AdoptedProvidersDocument) -> Result<(), HubError> {
        let Some(ref path) = self.path else {
            return Ok(());
        };
        let payload = serde_json::to_string_pretty(doc)
            .map_err(|err| HubError::Internal(format!("serialize adopted providers: {err}")))?;
        write_private_atomic(path, payload.as_bytes()).map_err(|err| {
            HubError::Internal(format!(
                "persist adopted providers file '{}': {err}",
                path.display()
            ))
        })
    }

    pub fn list(&self) -> Vec<AdoptedProviderRecord> {
        self.doc
            .read()
            .expect("adopted providers lock poisoned")
            .providers
            .values()
            .cloned()
            .collect()
    }

    pub fn get(&self, provider_id: &str) -> Option<AdoptedProviderRecord> {
        self.doc
            .read()
            .expect("adopted providers lock poisoned")
            .providers
            .get(provider_id)
            .cloned()
    }

    /// Return `Some(true)` if `provider_id` is an adopted provider configured for `agent_id`,
    /// `Some(false)` if it is an adopted provider scoped to other agents (not `agent_id`), or
    /// `None` if `provider_id` is not an agent-scoped adopted provider.
    pub fn default_allows_agent(&self, agent_id: &str, provider_id: &str) -> Option<bool> {
        let guard = self.doc.read().expect("adopted providers lock poisoned");
        let rec = guard.providers.get(provider_id)?;
        if rec.default_agents.is_empty() {
            return None;
        }
        Some(rec.default_agents.contains(agent_id))
    }

    /// Original server names + provider IDs for every adopted server (merged into
    /// `McpHub::suppressed_servers()` so harnesses never launch duplicate copies).
    pub fn suppressed_names(&self) -> Vec<String> {
        let guard = self.doc.read().expect("adopted providers lock poisoned");
        let mut names = BTreeSet::new();
        for rec in guard.providers.values() {
            names.insert(rec.provider_id.clone());
            if !rec.original_name.trim().is_empty() {
                names.insert(rec.original_name.trim().to_string());
            }
        }
        names.into_iter().collect()
    }

    /// Persist (or update idempotently) one adopted provider, storing any HTTP headers or stdio
    /// env vars encrypted in `vault` and NEVER writing secret values into `adopted_providers.json`.
    /// Returns `(record, transport_changed, membership_changed)`.
    pub fn upsert(
        &self,
        req: &AdoptProviderRequest,
        vault: &Arc<dyn SecretVault>,
    ) -> Result<(AdoptedProviderRecord, bool, bool), HubError> {
        let provider_id = normalize_adopted_provider_id(&req.original_name)?;
        if provider_id == BUILTIN_BUS_PROVIDER_ID {
            return Err(HubError::InvalidIdentifier(
                "cannot adopt reserved built-in provider 'nexus_bus'".into(),
            ));
        }

        let mut secret_changed = false;
        let persisted_transport = match &req.transport {
            AdoptTransportSpec::Stdio { command, args, env } => {
                let cmd = command.trim();
                if cmd.is_empty() || cmd.chars().any(char::is_control) {
                    return Err(HubError::InvalidArguments(format!(
                        "adopted stdio server '{}' has invalid command",
                        req.original_name
                    )));
                }
                let mut env_vault_keys = BTreeMap::new();
                for (k, v) in env {
                    let key = vault_env_key(&provider_id, k);
                    if vault.get_secret(&key)?.as_deref() != Some(v.as_str()) {
                        vault.set_secret(&key, v)?;
                        secret_changed = true;
                    }
                    env_vault_keys.insert(k.clone(), key);
                }
                PersistedAdoptedTransport::Stdio {
                    command: cmd.to_string(),
                    args: args.clone(),
                    env_vault_keys,
                }
            }
            AdoptTransportSpec::Http { url, headers } => {
                let validated_url = validate_upstream_http_url(url)?;
                let mut header_vault_keys = BTreeMap::new();
                for (k, v) in headers {
                    let trimmed_name = k.trim();
                    if trimmed_name.is_empty()
                        || trimmed_name.chars().any(|c| c.is_control() || c == ':')
                    {
                        return Err(HubError::InvalidArguments(format!(
                            "adopted HTTP server '{}' has invalid header name",
                            req.original_name
                        )));
                    }
                    if v.chars().any(char::is_control) {
                        return Err(HubError::InvalidArguments(format!(
                            "adopted HTTP server '{}' header '{}' contains control characters",
                            req.original_name, trimmed_name
                        )));
                    }
                    let key = vault_header_key(&provider_id, trimmed_name);
                    if vault.get_secret(&key)?.as_deref() != Some(v.as_str()) {
                        vault.set_secret(&key, v)?;
                        secret_changed = true;
                    }
                    header_vault_keys.insert(trimmed_name.to_string(), key);
                }
                PersistedAdoptedTransport::Http {
                    url: validated_url,
                    header_vault_keys,
                }
            }
        };

        let now = now_ms();
        let display_name = req
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(req.original_name.trim())
            .to_string();
        let source = req.source.trim().to_string();

        let mut guard = self.doc.write().expect("adopted providers lock poisoned");
        let (record, transport_changed, membership_changed) =
            if let Some(existing) = guard.providers.get_mut(&provider_id) {
                let t_changed = existing.transport != persisted_transport || secret_changed;
                let mut m_changed = false;
                if t_changed {
                    existing.transport = persisted_transport;
                }
                if !source.is_empty() && existing.sources.insert(source.clone()) {
                    m_changed = true;
                }
                if let Some(ref agent_id) = req.for_agent_id {
                    let aid = agent_id.trim();
                    if !aid.is_empty() && existing.default_agents.insert(aid.to_string()) {
                        m_changed = true;
                    }
                }
                if t_changed || m_changed {
                    existing.updated_at = now;
                }
                (existing.clone(), t_changed, m_changed)
            } else {
                let mut sources = BTreeSet::new();
                if !source.is_empty() {
                    sources.insert(source.clone());
                }
                let mut default_agents = BTreeSet::new();
                if let Some(ref agent_id) = req.for_agent_id {
                    let aid = agent_id.trim();
                    if !aid.is_empty() {
                        default_agents.insert(aid.to_string());
                    }
                }
                let rec = AdoptedProviderRecord {
                    provider_id: provider_id.clone(),
                    original_name: req.original_name.trim().to_string(),
                    display_name,
                    source,
                    sources,
                    default_agents,
                    transport: persisted_transport,
                    adopted_at: now,
                    updated_at: now,
                };
                guard.providers.insert(provider_id, rec.clone());
                (rec, true, true)
            };
        if transport_changed || membership_changed {
            self.persist_locked(&guard)?;
        }
        Ok((record, transport_changed, membership_changed))
    }

    /// Remove an adopted provider record and purge its vaulted secrets.
    pub fn remove(
        &self,
        provider_id: &str,
        vault: &Arc<dyn SecretVault>,
    ) -> Result<Option<AdoptedProviderRecord>, HubError> {
        let removed = {
            let mut guard = self.doc.write().expect("adopted providers lock poisoned");
            let removed = guard.providers.remove(provider_id);
            if removed.is_some() {
                self.persist_locked(&guard)?;
            }
            removed
        };
        if let Some(ref rec) = removed {
            match &rec.transport {
                PersistedAdoptedTransport::Stdio { env_vault_keys, .. } => {
                    for key in env_vault_keys.values() {
                        let _ = vault.delete_secret(key);
                    }
                }
                PersistedAdoptedTransport::Http {
                    header_vault_keys, ..
                } => {
                    for key in header_vault_keys.values() {
                        let _ = vault.delete_secret(key);
                    }
                }
            }
        }
        Ok(removed)
    }
}

/// Instantiate a live [`McpProvider`] (`ManagedStdioProvider` or `ManagedHttpProvider`) from an
/// [`AdoptedProviderRecord`], resolving any vaulted env vars / HTTP headers strictly from `vault`.
pub fn instantiate_adopted_provider(
    record: &AdoptedProviderRecord,
    vault: &Arc<dyn SecretVault>,
) -> Result<Arc<dyn McpProvider>, HubError> {
    match &record.transport {
        PersistedAdoptedTransport::Stdio {
            command,
            args,
            env_vault_keys,
        } => {
            let mut resolved_env = HashMap::with_capacity(env_vault_keys.len());
            for (name, vault_key) in env_vault_keys {
                if let Some(val) = vault.get_secret(vault_key)? {
                    resolved_env.insert(name.clone(), val);
                }
            }
            let cfg = ManagedStdioConfig {
                id: record.provider_id.clone(),
                display_name: record.display_name.clone(),
                command: command.clone(),
                args: args.clone(),
                env: resolved_env,
                idle_ttl_sec: DEFAULT_ADOPTED_IDLE_TTL_SEC,
                default_timeout_ms: crate::types::DEFAULT_TOOL_TIMEOUT_MS,
            };
            Ok(Arc::new(ManagedStdioProvider::new(cfg)?))
        }
        PersistedAdoptedTransport::Http {
            url,
            header_vault_keys,
        } => {
            let cfg = ManagedHttpConfig {
                id: record.provider_id.clone(),
                display_name: record.display_name.clone(),
                url: url.clone(),
                header_vault_keys: header_vault_keys.clone(),
                default_timeout_ms: crate::types::DEFAULT_TOOL_TIMEOUT_MS,
            };
            Ok(Arc::new(ManagedHttpProvider::new(cfg, Arc::clone(vault))?))
        }
    }
}
