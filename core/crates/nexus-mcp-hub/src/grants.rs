//! Nexus-owned per-agent MCP access grants (T-921).
//!
//! Stored atomically (`0600`) in `$NEXUS_HOME/mcp-hub/grants.json` and enforced directly inside
//! `nexus-mcp-hub` on both `tools/list` and `tools/call` so no local or remote MCP caller can
//! bypass a revoked provider or tool.
//!
//! Decision rule for `(caller, provider_id, tool_id)` (Hub-as-sole-grant-authority, deny wins everywhere):
//! 1. Match ONLY by immutable `caller.agent_id` (never mutable display `name`).
//! 2. Global Hub switches (deny wins everywhere across every project and session):
//!    - Global provider disabled: `<provider>` disabled -> DENY (`global_provider_disabled`)
//!    - Global tool disabled: `<provider>/<tool>` disabled -> DENY (`global_tool_disabled`)
//! 3. Per-agent explicit denies (deny wins over any narrower or broader allow):
//!    - `*` Deny -> DENY (`explicit_wildcard_deny`)
//!    - `<provider>` Deny -> DENY (`explicit_provider_deny`)
//!    - `<provider>/<tool>` Deny -> DENY (`explicit_tool_deny`)
//! 4. Per-agent explicit allows (when no deny matches):
//!    - `<provider>/<tool>` Allow -> ALLOW (`explicit_tool_allow`)
//!    - `<provider>` Allow -> ALLOW (`explicit_provider_allow`)
//!    - `*` Allow -> ALLOW (`explicit_wildcard_allow`)
//! 5. Fallback default policy when no rule matches:
//!    - `CallerOrigin::Remote`: ALWAYS DENY (explicit allow grant required).
//!    - `CallerOrigin::Local`: governed by `default_policy` (`AllowLocal` by default; optional
//!      `DenyAll` strict allowlist mode).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::tokens::write_private_atomic;
use crate::types::{
    validate_provider_id, validate_tool_id, CallerOrigin, HubError, VerifiedCaller,
};

/// Persisted schema version for `grants.json` (`2` adds global `disabledProviders` / `disabledTools`;
/// `1` files load cleanly and upgrade atomically on the next write).
pub const GRANTS_SCHEMA_VERSION: u32 = 2;

/// Maximum number of retained audit entries in `grants.json`.
pub const MAX_GRANT_AUDIT_ENTRIES: usize = 200;

/// Maximum number of retained in-memory `would_deny` observation entries.
pub const MAX_WOULD_DENY_ENTRIES: usize = 200;

/// Env var controlling the per-gap `DenyAll` enforcement switch (OFF / Log-Only by default).
/// Accepts `"1"`/`"true"`/`"all"` (global enforce), `"0"`/`"false"` (explicit log-only), or a
/// comma-separated list of provider IDs to enforce per-gap (e.g. `"memory,chrome_devtools"`).
pub const ENFORCE_DENY_ALL_ENV: &str = "NEXUS_MCP_HUB_ENFORCE_DENY_ALL";

/// Current one-time grant migration version (`1` = `AllowLocal` migrated to explicit local `*`
/// Allow rules for all existing identities + `DefaultGrantPolicy::DenyAll` in Log-Only mode).
pub const CURRENT_GRANTS_MIGRATION_VERSION: u32 = 1;

/// Maximum length of an optional grant/revoke note.
pub const MAX_GRANT_NOTE_LEN: usize = 256;

/// Maximum length of an `agent_id` or `actor` string.
pub const MAX_IDENTITY_LEN: usize = 128;

/// Effect of an explicit per-agent MCP access rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantEffect {
    Allow,
    Deny,
}

/// Default policy for local callers with no matching per-agent grant rule.
///
/// Remote callers (`CallerOrigin::Remote`) are ALWAYS denied unless an explicit `Allow` rule
/// matches their `agent_id`, regardless of this setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DefaultGrantPolicy {
    /// Local agents may list and call providers/tools unless explicitly denied.
    #[default]
    AllowLocal,
    /// Fail-closed allowlist: even local agents must hold an explicit `Allow` grant.
    DenyAll,
}

/// Parsed, canonical grant target.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantTarget {
    /// Wildcard matching all providers and tools (`*`).
    All,
    /// Provider-wide target (`<provider>`).
    Provider(String),
    /// Single tool target (`<provider>/<tool>`).
    Tool { provider: String, tool: String },
}

impl GrantTarget {
    /// Parse a target string (`*`, `<provider>`, `<provider>/<tool>`, or `<provider>__<tool>`)
    /// into its canonical representation.
    pub fn parse(raw: &str) -> Result<Self, HubError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(HubError::InvalidArguments(
                "grant target must not be empty".into(),
            ));
        }
        if trimmed == "*" {
            return Ok(Self::All);
        }
        if let Some((provider, tool)) = trimmed.split_once('/') {
            if tool.contains('/') {
                return Err(HubError::InvalidIdentifier(format!(
                    "grant target '{trimmed}' must contain at most one '/' separator"
                )));
            }
            validate_grant_provider(provider)?;
            validate_tool_id(tool)?;
            return Ok(Self::Tool {
                provider: provider.to_string(),
                tool: tool.to_string(),
            });
        }
        if trimmed.contains("__") {
            let parts: Vec<&str> = trimmed.split("__").collect();
            if parts.len() != 2 {
                return Err(HubError::InvalidIdentifier(format!(
                    "grant target '{trimmed}' has ambiguous '__' separators; use '<provider>/<tool>'"
                )));
            }
            validate_grant_provider(parts[0])?;
            validate_tool_id(parts[1])?;
            return Ok(Self::Tool {
                provider: parts[0].to_string(),
                tool: parts[1].to_string(),
            });
        }
        validate_grant_provider(trimmed)?;
        Ok(Self::Provider(trimmed.to_string()))
    }

    /// Canonical wire/storage string (`*`, `<provider>`, or `<provider>/<tool>`).
    pub fn canonical(&self) -> String {
        match self {
            Self::All => "*".to_string(),
            Self::Provider(p) => p.clone(),
            Self::Tool { provider, tool } => format!("{provider}/{tool}"),
        }
    }

    /// Provider identifier targeted by this rule, if scoped to a single provider.
    pub fn provider_id(&self) -> Option<&str> {
        match self {
            Self::All => None,
            Self::Provider(p) => Some(p.as_str()),
            Self::Tool { provider, .. } => Some(provider.as_str()),
        }
    }
}

fn validate_grant_provider(provider: &str) -> Result<(), HubError> {
    validate_provider_id(provider)?;
    if provider.contains("__") {
        return Err(HubError::InvalidIdentifier(format!(
            "provider id '{provider}' must not contain namespace separator '__'"
        )));
    }
    Ok(())
}

/// Validate an immutable `agent_id` stored as a grant subject.
pub fn validate_agent_id(agent_id: &str) -> Result<String, HubError> {
    let trimmed = agent_id.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_IDENTITY_LEN {
        return Err(HubError::InvalidIdentifier(format!(
            "agentId must be 1..={MAX_IDENTITY_LEN} characters"
        )));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        return Err(HubError::InvalidIdentifier(format!(
            "agentId '{trimmed}' contains invalid characters"
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_actor(actor: &str) -> Result<String, HubError> {
    let trimmed = actor.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_IDENTITY_LEN {
        return Err(HubError::InvalidArguments(format!(
            "actor must be 1..={MAX_IDENTITY_LEN} characters"
        )));
    }
    if trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err(HubError::InvalidArguments(
            "actor must not contain control characters".into(),
        ));
    }
    Ok(trimmed.to_string())
}

fn validate_note(note: Option<String>) -> Result<Option<String>, HubError> {
    match note {
        None => Ok(None),
        Some(raw) => {
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                return Ok(None);
            }
            if trimmed.len() > MAX_GRANT_NOTE_LEN {
                return Err(HubError::InvalidArguments(format!(
                    "note exceeds maximum length of {MAX_GRANT_NOTE_LEN} characters"
                )));
            }
            if trimmed.bytes().any(|b| b.is_ascii_control()) {
                return Err(HubError::InvalidArguments(
                    "note must not contain control characters".into(),
                ));
            }
            Ok(Some(trimmed))
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// One persisted per-agent MCP access rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantEntry {
    pub agent_id: String,
    pub target: String,
    pub effect: GrantEffect,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_scope: Option<CallerOrigin>,
    pub updated_at: i64,
    pub updated_by: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Mutation kind captured in the bounded grant audit trail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrantAuditOp {
    Grant,
    Revoke,
    Reset,
    Migrate,
    ConfigureEnforcement,
    SetGlobal,
    MigrateAuthority,
}

/// One immutable audit record for a grant mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantAuditEntry {
    pub revision: u64,
    pub at: i64,
    pub actor: String,
    pub op: GrantAuditOp,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<GrantEffect>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Persisted on-disk document (`$NEXUS_HOME/mcp-hub/grants.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantsDocument {
    pub version: u32,
    pub revision: u64,
    #[serde(default)]
    pub default_policy: DefaultGrantPolicy,
    /// One-time migration version (`0` = pre-migration, `1` = `AllowLocal` migrated to explicit
    /// local `*` grants + `DenyAll` policy).
    #[serde(default)]
    pub migration_version: u32,
    /// Global `DenyAll` enforcement switch (T-1923 Slice 3 / security-batch rule): OFF (`false`)
    /// by default so `DenyAll` runs in **Log-Only** mode (logging `would_deny` while still
    /// allowing calls) until explicitly enabled after a clean zero-`would_deny` observation window.
    #[serde(default)]
    pub enforce_deny_all: bool,
    /// Optional per-gap (per-provider) `DenyAll` enforcement allowlist (empty by default).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enforce_deny_all_providers: Vec<String>,
    /// Globally disabled MCP providers (`<provider>`). Denies every agent across every project
    /// immediately; no per-agent grant, role, or skill can override.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_providers: Vec<String>,
    /// Globally disabled MCP tools (`<provider>/<tool>`). Denies every agent across every project
    /// immediately; no per-agent grant, role, or skill can override.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    #[serde(default)]
    pub grants: Vec<GrantEntry>,
    #[serde(default)]
    pub audit: Vec<GrantAuditEntry>,
}

impl Default for GrantsDocument {
    fn default() -> Self {
        Self {
            version: GRANTS_SCHEMA_VERSION,
            revision: 0,
            default_policy: DefaultGrantPolicy::AllowLocal,
            migration_version: 0,
            enforce_deny_all: false,
            enforce_deny_all_providers: Vec::new(),
            disabled_providers: Vec::new(),
            disabled_tools: Vec::new(),
            updated_at: None,
            grants: Vec::new(),
            audit: Vec::new(),
        }
    }
}

/// Read-only snapshot returned by `grants.list`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantsSnapshot {
    pub revision: u64,
    pub default_policy: DefaultGrantPolicy,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enforce_deny_all_providers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_providers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_tools: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    pub grants: Vec<GrantEntry>,
}

/// Request body for `grants.set_global` (enable or disable a provider or tool globally at the Hub).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetGlobalGrantRequest {
    pub target: String,
    pub enabled: bool,
    pub actor: String,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub expected_revision: Option<u64>,
}

/// Result of a `grants.set_global` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetGlobalGrantResult {
    pub revision: u64,
    pub target: String,
    pub enabled: bool,
    pub changed: bool,
    #[serde(default)]
    pub notified_sessions: usize,
}

/// Global enabled state for one tool under a provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalToolState {
    pub tool_id: String,
    pub wire_name: String,
    pub enabled: bool,
}

/// Global enabled state for one provider or plugin tool source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalProviderState {
    pub provider_id: String,
    pub display_name: String,
    pub online: bool,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
    pub tools: Vec<GlobalToolState>,
}

/// Global Hub provider/tool switch report returned by `grants.global`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalGrantsSnapshot {
    pub revision: u64,
    pub default_policy: DefaultGrantPolicy,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_providers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_tools: Vec<String>,
    pub providers: Vec<GlobalProviderState>,
}

/// One legacy external grant imported from roles or `launchConfig.hubGrants` during authority migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalAgentGrantImport {
    pub agent_id: String,
    pub target: String,
    pub effect: GrantEffect,
    #[serde(default)]
    pub source: String,
}

/// One explicit Hub deny that a legacy role/launchConfig or narrower allow previously overrode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OverriddenDenyRecord {
    pub agent_id: String,
    pub target: String,
    pub denied_by: String,
    pub overridden_by_source: String,
    pub overridden_target: String,
}

/// Parity report returned by `grants.migrate_authority`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrateAuthorityParityReport {
    pub revision: u64,
    pub parity_ok: bool,
    pub imported_count: usize,
    pub migrated_grants: Vec<GrantEntry>,
    pub overridden_denies: Vec<OverriddenDenyRecord>,
    pub unexpected_diffs: Vec<String>,
}

/// Result of one-time idempotent `AllowLocal -> explicit Local * Allow + DenyAll (log-only)` migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrateDenyAllResult {
    pub migrated: bool,
    pub revision: u64,
    pub migration_version: u32,
    pub default_policy: DefaultGrantPolicy,
    pub enforce_deny_all: bool,
    pub granted_agent_ids: Vec<String>,
}

/// Result of updating the per-gap `DenyAll` enforcement switch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnforcementConfigResult {
    pub revision: u64,
    pub default_policy: DefaultGrantPolicy,
    pub enforce_deny_all: bool,
    pub enforce_deny_all_providers: Vec<String>,
    pub changed: bool,
}

/// One bounded in-memory `would_deny` observation entry captured in Log-Only mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WouldDenyObservation {
    pub at: i64,
    pub agent_id: String,
    pub agent_name: String,
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_id: Option<String>,
    pub action: String,
    pub reason: String,
    pub count: u64,
}

/// Summary of `would_deny` observations during the Log-Only window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WouldDenySummary {
    pub total_count: u64,
    pub unique_count: usize,
    pub default_policy: DefaultGrantPolicy,
    pub migration_version: u32,
    pub enforce_deny_all: bool,
    pub enforce_deny_all_providers: Vec<String>,
    pub entries: Vec<WouldDenyObservation>,
}

/// Result of a `POST /grants/set` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetGrantResult {
    pub revision: u64,
    pub entry: GrantEntry,
    pub changed: bool,
}

/// Result of a `POST /grants/reset` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResetGrantsResult {
    pub revision: u64,
    pub removed_count: usize,
}

/// Evaluated access decision for one `(agent_id, origin, provider, tool)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantDecision {
    pub allowed: bool,
    pub effect: GrantEffect,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_target: Option<String>,
    pub is_override: bool,
    /// True when `DefaultGrantPolicy::DenyAll` is active in **Log-Only** mode (enforcement OFF):
    /// the call is still allowed during observation, but WOULD be denied once enforcement is on.
    #[serde(default)]
    pub would_deny: bool,
    /// Whether this provider/tool is enabled globally at the Hub (false if disabled globally).
    #[serde(default = "default_true")]
    pub global_enabled: bool,
    /// Authoritative blocking layer when denied (`global_provider`, `global_tool`,
    /// `agent_wildcard`, `agent_provider`, `agent_tool`, or `None`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Request body for `grants.set`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetGrantRequest {
    pub agent_id: String,
    pub target: String,
    pub effect: GrantEffect,
    pub actor: String,
    #[serde(default)]
    pub origin_scope: Option<CallerOrigin>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub expected_revision: Option<u64>,
}

/// Request body for `POST /grants/reset`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResetGrantsRequest {
    pub agent_id: String,
    #[serde(default)]
    pub target: Option<String>,
    pub actor: String,
    #[serde(default)]
    pub expected_revision: Option<u64>,
}

/// Effective decision for one tool under a provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveToolGrant {
    pub tool_id: String,
    pub wire_name: String,
    pub allowed: bool,
    pub effect: GrantEffect,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_target: Option<String>,
    pub is_override: bool,
    #[serde(default)]
    pub would_deny: bool,
    #[serde(default = "default_true")]
    pub global_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
    #[serde(default = "default_true")]
    pub can_grant_for_agent: bool,
}

/// Effective decision summary for one registered provider or plugin tool source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveProviderGrant {
    pub provider_id: String,
    pub display_name: String,
    pub online: bool,
    pub allowed: bool,
    pub effect: GrantEffect,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matched_target: Option<String>,
    pub is_override: bool,
    #[serde(default)]
    pub would_deny: bool,
    #[serde(default = "default_true")]
    pub global_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
    #[serde(default = "default_true")]
    pub can_grant_for_agent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_display_name: Option<String>,
    pub tools: Vec<EffectiveToolGrant>,
}

/// Full effective access explanation returned by `grants.effective`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveGrantsReport {
    pub revision: u64,
    pub agent_id: String,
    pub origin: CallerOrigin,
    pub default_policy: DefaultGrantPolicy,
    #[serde(default)]
    pub migration_version: u32,
    #[serde(default)]
    pub enforce_deny_all: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enforce_deny_all_providers: Vec<String>,
    pub overrides: Vec<GrantEntry>,
    pub providers: Vec<EffectiveProviderGrant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScopedRule {
    effect: GrantEffect,
    origin_scope: Option<CallerOrigin>,
}

fn scope_sort_key(scope: Option<CallerOrigin>) -> u8 {
    match scope {
        None => 0,
        Some(CallerOrigin::Local) => 1,
        Some(CallerOrigin::Remote) => 2,
    }
}

fn rule_matches_origin(scope: Option<CallerOrigin>, origin: CallerOrigin) -> bool {
    scope.is_none() || scope == Some(origin)
}

fn env_enforce_deny_all_override(provider_id: &str) -> Option<bool> {
    let raw = std::env::var(ENFORCE_DENY_ALL_ENV).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "1" | "true" | "yes" | "all") {
        return Some(true);
    }
    if matches!(lower.as_str(), "0" | "false" | "no" | "off" | "log_only") {
        return Some(false);
    }
    Some(
        trimmed
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .any(|p| p == provider_id),
    )
}

/// Indexed in-memory representation paired with the persisted document.
#[derive(Debug, Clone, Default)]
struct GrantsIndex {
    doc: GrantsDocument,
    /// `agent_id` -> `(canonical_target -> Vec<ScopedRule>)` where duplicate or overlapping
    /// matching rules at the same specificity tier resolve fail-closed (Deny wins over Allow).
    by_agent: BTreeMap<String, BTreeMap<String, Vec<ScopedRule>>>,
    disabled_providers: BTreeSet<String>,
    disabled_tools: BTreeSet<String>,
}

impl GrantsIndex {
    /// Validate, canonicalize, and deduplicate a persisted/mutated grants document so
    /// `doc.grants` and `by_agent` ALWAYS share one canonical `(agent_id, target, origin_scope)`.
    ///
    /// Accepts schema v1 and v2 documents seamlessly and upgrades `doc.version` to v2 on commit.
    /// If a hand-edited file contains aliases (e.g. `demo__danger` vs `demo/danger`, padded
    /// `agent_id`) or duplicate rules for the same canonical key, Deny wins over Allow
    /// (fail-closed) until an explicit operator mutation commits a replacement.
    fn from_document(mut doc: GrantsDocument) -> Result<Self, HubError> {
        if doc.version != 1 && doc.version != GRANTS_SCHEMA_VERSION {
            return Err(HubError::Internal(format!(
                "unsupported grants.json schema version {} (expected 1 or {})",
                doc.version, GRANTS_SCHEMA_VERSION
            )));
        }
        doc.version = GRANTS_SCHEMA_VERSION;
        let mut clean_providers = Vec::new();
        for raw_p in doc.enforce_deny_all_providers.drain(..) {
            let trimmed = raw_p.trim();
            if trimmed.is_empty() {
                continue;
            }
            validate_grant_provider(trimmed)?;
            if !clean_providers.iter().any(|p| p == trimmed) {
                clean_providers.push(trimmed.to_string());
            }
        }
        clean_providers.sort();
        doc.enforce_deny_all_providers = clean_providers;

        let mut disabled_providers = BTreeSet::new();
        for raw_p in doc.disabled_providers.drain(..) {
            let trimmed = raw_p.trim();
            if trimmed.is_empty() {
                continue;
            }
            match GrantTarget::parse(trimmed)? {
                GrantTarget::Provider(p) => {
                    disabled_providers.insert(p);
                }
                _ => {
                    return Err(HubError::InvalidIdentifier(format!(
                        "disabledProviders entry '{trimmed}' must be a provider identifier"
                    )));
                }
            }
        }
        doc.disabled_providers = disabled_providers.iter().cloned().collect();

        let mut disabled_tools = BTreeSet::new();
        for raw_t in doc.disabled_tools.drain(..) {
            let trimmed = raw_t.trim();
            if trimmed.is_empty() {
                continue;
            }
            match GrantTarget::parse(trimmed)? {
                GrantTarget::Tool { provider, tool } => {
                    disabled_tools.insert(format!("{provider}/{tool}"));
                }
                _ => {
                    return Err(HubError::InvalidIdentifier(format!(
                        "disabledTools entry '{trimmed}' must be a '<provider>/<tool>' target"
                    )));
                }
            }
        }
        doc.disabled_tools = disabled_tools.iter().cloned().collect();

        let mut deduped: BTreeMap<(String, String, u8), GrantEntry> = BTreeMap::new();
        for mut entry in doc.grants.drain(..) {
            let agent_id = validate_agent_id(&entry.agent_id)?;
            let canonical = GrantTarget::parse(&entry.target)?.canonical();
            entry.agent_id = agent_id.clone();
            entry.target = canonical.clone();
            let key = (agent_id, canonical, scope_sort_key(entry.origin_scope));
            match deduped.get(&key) {
                Some(existing)
                    if existing.effect == GrantEffect::Deny && entry.effect != GrantEffect::Deny =>
                {
                    // Fail-closed: Deny beats Allow on conflicting duplicate rules.
                }
                _ => {
                    deduped.insert(key, entry);
                }
            }
        }
        let mut by_agent: BTreeMap<String, BTreeMap<String, Vec<ScopedRule>>> = BTreeMap::new();
        doc.grants = Vec::with_capacity(deduped.len());
        for ((agent_id, canonical, _), entry) in deduped {
            by_agent
                .entry(agent_id)
                .or_default()
                .entry(canonical)
                .or_default()
                .push(ScopedRule {
                    effect: entry.effect,
                    origin_scope: entry.origin_scope,
                });
            doc.grants.push(entry);
        }
        Ok(Self {
            doc,
            by_agent,
            disabled_providers,
            disabled_tools,
        })
    }

    fn resolve_tier(
        rules: &BTreeMap<String, Vec<ScopedRule>>,
        target: &str,
        origin: CallerOrigin,
    ) -> Option<GrantEffect> {
        let entries = rules.get(target)?;
        let mut saw_allow = false;
        for rule in entries {
            if !rule_matches_origin(rule.origin_scope, origin) {
                continue;
            }
            if rule.effect == GrantEffect::Deny {
                return Some(GrantEffect::Deny);
            }
            saw_allow = true;
        }
        saw_allow.then_some(GrantEffect::Allow)
    }

    fn is_deny_all_enforced_for(&self, provider_id: &str) -> bool {
        if let Some(env_override) = env_enforce_deny_all_override(provider_id) {
            return env_override;
        }
        self.doc.enforce_deny_all
            || self
                .doc
                .enforce_deny_all_providers
                .iter()
                .any(|p| p == provider_id)
    }

    fn evaluate_for(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
        tool_id: Option<&str>,
    ) -> GrantDecision {
        // 1. Global Hub kill-switches win everywhere across every project and running session.
        if self.disabled_providers.contains(provider_id) {
            return GrantDecision {
                allowed: false,
                effect: GrantEffect::Deny,
                reason: "global_provider_disabled".into(),
                matched_target: Some(provider_id.to_string()),
                is_override: true,
                would_deny: false,
                global_enabled: false,
                blocked_by: Some("global_provider".into()),
            };
        }
        if let Some(tid) = tool_id {
            let tool_target = format!("{provider_id}/{tid}");
            if self.disabled_tools.contains(&tool_target) {
                return GrantDecision {
                    allowed: false,
                    effect: GrantEffect::Deny,
                    reason: "global_tool_disabled".into(),
                    matched_target: Some(tool_target),
                    is_override: true,
                    would_deny: false,
                    global_enabled: false,
                    blocked_by: Some("global_tool".into()),
                };
            }
        }

        // 2. Per-agent explicit DENIES always win over any narrower or broader Allow.
        if let Some(rules) = self.by_agent.get(agent_id) {
            if Self::resolve_tier(rules, "*", origin) == Some(GrantEffect::Deny) {
                return GrantDecision {
                    allowed: false,
                    effect: GrantEffect::Deny,
                    reason: "explicit_wildcard_deny".into(),
                    matched_target: Some("*".to_string()),
                    is_override: true,
                    would_deny: false,
                    global_enabled: true,
                    blocked_by: Some("agent_wildcard".into()),
                };
            }
            if Self::resolve_tier(rules, provider_id, origin) == Some(GrantEffect::Deny) {
                return GrantDecision {
                    allowed: false,
                    effect: GrantEffect::Deny,
                    reason: "explicit_provider_deny".into(),
                    matched_target: Some(provider_id.to_string()),
                    is_override: true,
                    would_deny: false,
                    global_enabled: true,
                    blocked_by: Some("agent_provider".into()),
                };
            }
            if let Some(tid) = tool_id {
                let tool_target = format!("{provider_id}/{tid}");
                if Self::resolve_tier(rules, &tool_target, origin) == Some(GrantEffect::Deny) {
                    return GrantDecision {
                        allowed: false,
                        effect: GrantEffect::Deny,
                        reason: "explicit_tool_deny".into(),
                        matched_target: Some(tool_target),
                        is_override: true,
                        would_deny: false,
                        global_enabled: true,
                        blocked_by: Some("agent_tool".into()),
                    };
                }
            }

            // 3. Per-agent explicit ALLOWS (only reached when NO deny matched at any level).
            if let Some(tid) = tool_id {
                let tool_target = format!("{provider_id}/{tid}");
                if Self::resolve_tier(rules, &tool_target, origin) == Some(GrantEffect::Allow) {
                    return GrantDecision {
                        allowed: true,
                        effect: GrantEffect::Allow,
                        reason: "explicit_tool_allow".into(),
                        matched_target: Some(tool_target),
                        is_override: true,
                        would_deny: false,
                        global_enabled: true,
                        blocked_by: None,
                    };
                }
            }
            if Self::resolve_tier(rules, provider_id, origin) == Some(GrantEffect::Allow) {
                return GrantDecision {
                    allowed: true,
                    effect: GrantEffect::Allow,
                    reason: "explicit_provider_allow".into(),
                    matched_target: Some(provider_id.to_string()),
                    is_override: true,
                    would_deny: false,
                    global_enabled: true,
                    blocked_by: None,
                };
            }
            if Self::resolve_tier(rules, "*", origin) == Some(GrantEffect::Allow) {
                return GrantDecision {
                    allowed: true,
                    effect: GrantEffect::Allow,
                    reason: "explicit_wildcard_allow".into(),
                    matched_target: Some("*".to_string()),
                    is_override: true,
                    would_deny: false,
                    global_enabled: true,
                    blocked_by: None,
                };
            }
        }

        // Fail-closed for remote callers: never inherit AllowLocal or Log-Only DenyAll.
        if origin == CallerOrigin::Remote {
            return GrantDecision {
                allowed: false,
                effect: GrantEffect::Deny,
                reason: "remote_default_deny".into(),
                matched_target: None,
                is_override: false,
                would_deny: false,
                global_enabled: true,
                blocked_by: None,
            };
        }

        match self.doc.default_policy {
            DefaultGrantPolicy::AllowLocal => GrantDecision {
                allowed: true,
                effect: GrantEffect::Allow,
                reason: "default_allow_local".into(),
                matched_target: None,
                is_override: false,
                would_deny: false,
                global_enabled: true,
                blocked_by: None,
            },
            DefaultGrantPolicy::DenyAll => {
                if self.is_deny_all_enforced_for(provider_id) {
                    GrantDecision {
                        allowed: false,
                        effect: GrantEffect::Deny,
                        reason: "default_deny_all".into(),
                        matched_target: None,
                        is_override: false,
                        would_deny: false,
                        global_enabled: true,
                        blocked_by: None,
                    }
                } else {
                    // Two-mode rollout (Log-Only default): still allow while flagging `would_deny`
                    // so every call DenyAll would refuse is logged and audited before enforcement.
                    GrantDecision {
                        allowed: true,
                        effect: GrantEffect::Allow,
                        reason: "would_deny_default_deny_all".into(),
                        matched_target: None,
                        is_override: false,
                        would_deny: true,
                        global_enabled: true,
                        blocked_by: None,
                    }
                }
            }
        }
    }

    /// Legacy specificity-first evaluator used strictly by `migrate_role_and_launch_grants` to
    /// snapshot pre-upgrade callable tools and detect explicit denies previously overridden by
    /// narrower Allow rules or role/launchConfig grants.
    fn evaluate_legacy_specificity(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
        tool_id: Option<&str>,
    ) -> GrantDecision {
        if let Some(rules) = self.by_agent.get(agent_id) {
            if let Some(tid) = tool_id {
                let tool_target = format!("{provider_id}/{tid}");
                if let Some(effect) = Self::resolve_tier(rules, &tool_target, origin) {
                    return GrantDecision {
                        allowed: effect == GrantEffect::Allow,
                        effect,
                        reason: match effect {
                            GrantEffect::Allow => "explicit_tool_allow".into(),
                            GrantEffect::Deny => "explicit_tool_deny".into(),
                        },
                        matched_target: Some(tool_target),
                        is_override: true,
                        would_deny: false,
                        global_enabled: true,
                        blocked_by: (effect == GrantEffect::Deny).then(|| "agent_tool".into()),
                    };
                }
            }
            if let Some(effect) = Self::resolve_tier(rules, provider_id, origin) {
                return GrantDecision {
                    allowed: effect == GrantEffect::Allow,
                    effect,
                    reason: match effect {
                        GrantEffect::Allow => "explicit_provider_allow".into(),
                        GrantEffect::Deny => "explicit_provider_deny".into(),
                    },
                    matched_target: Some(provider_id.to_string()),
                    is_override: true,
                    would_deny: false,
                    global_enabled: true,
                    blocked_by: (effect == GrantEffect::Deny).then(|| "agent_provider".into()),
                };
            }
            if let Some(effect) = Self::resolve_tier(rules, "*", origin) {
                return GrantDecision {
                    allowed: effect == GrantEffect::Allow,
                    effect,
                    reason: match effect {
                        GrantEffect::Allow => "explicit_wildcard_allow".into(),
                        GrantEffect::Deny => "explicit_wildcard_deny".into(),
                    },
                    matched_target: Some("*".to_string()),
                    is_override: true,
                    would_deny: false,
                    global_enabled: true,
                    blocked_by: (effect == GrantEffect::Deny).then(|| "agent_wildcard".into()),
                };
            }
        }
        self.evaluate_for(agent_id, origin, provider_id, tool_id)
    }
}

/// Immutable point-in-time snapshot of [`GrantStore`] for consistent multi-provider diagnostics.
#[derive(Debug, Clone)]
pub struct GrantPolicySnapshot {
    inner: GrantsIndex,
}

impl GrantPolicySnapshot {
    pub fn revision(&self) -> u64 {
        self.inner.doc.revision
    }

    pub fn default_policy(&self) -> DefaultGrantPolicy {
        self.inner.doc.default_policy
    }

    pub fn migration_version(&self) -> u32 {
        self.inner.doc.migration_version
    }

    pub fn enforce_deny_all(&self) -> bool {
        self.inner.doc.enforce_deny_all
    }

    pub fn enforce_deny_all_providers(&self) -> Vec<String> {
        self.inner.doc.enforce_deny_all_providers.clone()
    }

    pub fn disabled_providers(&self) -> Vec<String> {
        self.inner.doc.disabled_providers.clone()
    }

    pub fn disabled_tools(&self) -> Vec<String> {
        self.inner.doc.disabled_tools.clone()
    }

    pub fn is_provider_globally_disabled(&self, provider_id: &str) -> bool {
        self.inner.disabled_providers.contains(provider_id)
    }

    pub fn is_tool_globally_disabled(&self, provider_id: &str, tool_id: &str) -> bool {
        self.inner.disabled_providers.contains(provider_id)
            || self
                .inner
                .disabled_tools
                .contains(&format!("{provider_id}/{tool_id}"))
    }

    pub fn overrides_for(&self, agent_id: &str) -> Vec<GrantEntry> {
        self.inner
            .doc
            .grants
            .iter()
            .filter(|g| g.agent_id == agent_id)
            .cloned()
            .collect()
    }

    pub fn evaluate_provider(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
    ) -> GrantDecision {
        self.inner.evaluate_for(agent_id, origin, provider_id, None)
    }

    pub fn evaluate_tool(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
        tool_id: &str,
    ) -> GrantDecision {
        self.inner
            .evaluate_for(agent_id, origin, provider_id, Some(tool_id))
    }
}

#[derive(Debug, Default)]
struct WouldDenyTracker {
    total_count: u64,
    by_key: BTreeMap<(String, String, Option<String>, String), WouldDenyObservation>,
}

/// Thread-safe, atomically persisted Nexus MCP grant store.
pub struct GrantStore {
    state: RwLock<GrantsIndex>,
    persist_path: Option<PathBuf>,
    persist_lock: Mutex<()>,
    would_deny_tracker: Mutex<WouldDenyTracker>,
}

impl Default for GrantStore {
    fn default() -> Self {
        Self::in_memory()
    }
}

impl GrantStore {
    pub fn in_memory() -> Self {
        Self {
            state: RwLock::new(GrantsIndex::default()),
            persist_path: None,
            persist_lock: Mutex::new(()),
            would_deny_tracker: Mutex::new(WouldDenyTracker::default()),
        }
    }

    pub fn in_memory_with_default(default_policy: DefaultGrantPolicy) -> Self {
        let mut doc = GrantsDocument::default();
        doc.default_policy = default_policy;
        let idx = GrantsIndex::from_document(doc).expect("valid default grants document");
        Self {
            state: RwLock::new(idx),
            persist_path: None,
            persist_lock: Mutex::new(()),
            would_deny_tracker: Mutex::new(WouldDenyTracker::default()),
        }
    }

    /// Load persisted grants from `path`, failing closed on any broken/dangling/uninspectable
    /// path, read failure, malformed JSON, or invalid subjects/targets.
    ///
    /// Uses `symlink_metadata` so ONLY positively established `ErrorKind::NotFound` enters the
    /// intentional first-boot default; a dangling symlink or permission error never falls back
    /// to `AllowLocal`.
    pub fn from_file(path: PathBuf) -> Result<Self, HubError> {
        let idx = match std::fs::symlink_metadata(&path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => GrantsIndex::default(),
            Err(err) => {
                return Err(HubError::Internal(format!(
                    "failed to inspect persisted MCP grants '{}': {err}",
                    path.display()
                )));
            }
            Ok(_meta) => {
                let raw = std::fs::read_to_string(&path).map_err(|err| {
                    HubError::Internal(format!(
                        "failed to read persisted MCP grants '{}': {err}",
                        path.display()
                    ))
                })?;
                let doc: GrantsDocument = serde_json::from_str(&raw).map_err(|err| {
                    HubError::Internal(format!(
                        "corrupt persisted MCP grants '{}': {err}",
                        path.display()
                    ))
                })?;
                GrantsIndex::from_document(doc)?
            }
        };
        Ok(Self {
            state: RwLock::new(idx),
            persist_path: Some(path),
            persist_lock: Mutex::new(()),
            would_deny_tracker: Mutex::new(WouldDenyTracker::default()),
        })
    }

    /// Capture one immutable policy snapshot for coherent multi-provider explanations.
    pub fn snapshot(&self) -> GrantPolicySnapshot {
        GrantPolicySnapshot {
            inner: self.state.read().expect("grants lock poisoned").clone(),
        }
    }

    pub fn revision(&self) -> u64 {
        self.state.read().expect("grants lock poisoned").doc.revision
    }

    pub fn default_policy(&self) -> DefaultGrantPolicy {
        self.state
            .read()
            .expect("grants lock poisoned")
            .doc
            .default_policy
    }

    /// Return a filtered snapshot of explicit grant rules.
    pub fn list(&self, agent_id: Option<&str>, provider: Option<&str>) -> GrantsSnapshot {
        let guard = self.state.read().expect("grants lock poisoned");
        let agent_filter = agent_id.map(str::trim).filter(|s| !s.is_empty());
        let provider_filter = provider.map(str::trim).filter(|s| !s.is_empty());
        let grants = guard
            .doc
            .grants
            .iter()
            .filter(|g| agent_filter.is_none_or(|a| g.agent_id == a))
            .filter(|g| {
                provider_filter.is_none_or(|p| {
                    g.target == "*"
                        || g.target == p
                        || g.target
                            .split_once('/')
                            .is_some_and(|(gp, _)| gp == p)
                })
            })
            .cloned()
            .collect();
        GrantsSnapshot {
            revision: guard.doc.revision,
            default_policy: guard.doc.default_policy,
            migration_version: guard.doc.migration_version,
            enforce_deny_all: guard.doc.enforce_deny_all,
            enforce_deny_all_providers: guard.doc.enforce_deny_all_providers.clone(),
            disabled_providers: guard.doc.disabled_providers.clone(),
            disabled_tools: guard.doc.disabled_tools.clone(),
            updated_at: guard.doc.updated_at,
            grants,
        }
    }

    /// Enable or disable a provider (`<provider>`) or single tool (`<provider>/<tool>`) globally
    /// across all projects and running sessions. Disabling takes effect immediately and cannot be
    /// overridden by any per-agent grant, role, or skill.
    pub fn set_global(&self, req: SetGlobalGrantRequest) -> Result<SetGlobalGrantResult, HubError> {
        let parsed = GrantTarget::parse(&req.target)?;
        if matches!(parsed, GrantTarget::All) {
            return Err(HubError::InvalidArguments(
                "global grant target must be '<provider>' or '<provider>/<tool>', not '*'".into(),
            ));
        }
        let canonical = parsed.canonical();
        let actor = validate_actor(&req.actor)?;
        let note = validate_note(req.note)?;

        let _plock = self
            .persist_lock
            .lock()
            .expect("grants persist lock poisoned");
        let mut next_doc = self.state.read().expect("grants lock poisoned").doc.clone();
        if let Some(expected) = req.expected_revision {
            if next_doc.revision != expected {
                return Err(HubError::Conflict(format!(
                    "expected grants revision {expected}, current revision is {}",
                    next_doc.revision
                )));
            }
        }

        let changed = match &parsed {
            GrantTarget::Provider(p) => {
                if req.enabled {
                    let before = next_doc.disabled_providers.len();
                    next_doc.disabled_providers.retain(|item| item != p);
                    next_doc.disabled_providers.len() != before
                } else if next_doc.disabled_providers.iter().any(|item| item == p) {
                    false
                } else {
                    next_doc.disabled_providers.push(p.clone());
                    next_doc.disabled_providers.sort();
                    true
                }
            }
            GrantTarget::Tool { .. } => {
                if req.enabled {
                    let before = next_doc.disabled_tools.len();
                    next_doc.disabled_tools.retain(|item| item != &canonical);
                    next_doc.disabled_tools.len() != before
                } else if next_doc.disabled_tools.iter().any(|item| item == &canonical) {
                    false
                } else {
                    next_doc.disabled_tools.push(canonical.clone());
                    next_doc.disabled_tools.sort();
                    true
                }
            }
            GrantTarget::All => unreachable!(),
        };

        if changed {
            let ts = now_ms();
            next_doc.revision = next_doc.revision.saturating_add(1);
            next_doc.updated_at = Some(ts);
            next_doc.audit.push(GrantAuditEntry {
                revision: next_doc.revision,
                at: ts,
                actor,
                op: GrantAuditOp::SetGlobal,
                agent_id: "*".to_string(),
                target: Some(canonical.clone()),
                effect: Some(if req.enabled {
                    GrantEffect::Allow
                } else {
                    GrantEffect::Deny
                }),
                removed_count: None,
                note,
            });
            if next_doc.audit.len() > MAX_GRANT_AUDIT_ENTRIES {
                let excess = next_doc.audit.len() - MAX_GRANT_AUDIT_ENTRIES;
                next_doc.audit.drain(0..excess);
            }
            let next_idx = GrantsIndex::from_document(next_doc)?;
            self.persist_if_configured(&next_idx.doc)?;
            let rev = next_idx.doc.revision;
            *self.state.write().expect("grants lock poisoned") = next_idx;
            Ok(SetGlobalGrantResult {
                revision: rev,
                target: canonical,
                enabled: req.enabled,
                changed: true,
                notified_sessions: 0,
            })
        } else {
            Ok(SetGlobalGrantResult {
                revision: next_doc.revision,
                target: canonical,
                enabled: req.enabled,
                changed: false,
                notified_sessions: 0,
            })
        }
    }

    /// Migration parity helper (Hub-as-sole-grant-authority):
    /// 1. Snapshots every agent's pre-migration callable tools under legacy semantics (including
    ///    any role / `launchConfig.hubGrants` overrides passed in `imports`).
    /// 2. Writes non-denied external grants into Hub `grants.json` idempotently WITHOUT ever
    ///    overwriting an explicit Hub `Deny`.
    /// 3. Records every explicit Hub deny that roles, `launchConfig`, or narrower per-agent
    ///    Allow rules had previously overridden into `overridden_denies` for operator review.
    /// 4. Verifies post-migration callable tools under strict deny-wins semantics match
    ///    `pre_callable \ overridden_denies` identically (`parity_ok == true`).
    pub fn migrate_role_and_launch_grants(
        &self,
        imports: &[ExternalAgentGrantImport],
        catalog: &[(String, Vec<String>)],
        actor: &str,
    ) -> Result<MigrateAuthorityParityReport, HubError> {
        let actor = validate_actor(actor)?;
        let _plock = self
            .persist_lock
            .lock()
            .expect("grants persist lock poisoned");
        let current_idx = self.state.read().expect("grants lock poisoned").clone();
        let mut next_doc = current_idx.doc.clone();

        // Build legacy pre-migration snapshot (existing Hub grants + external role/launchConfig
        // overwrites applied on top, as the old `sync_launch_config_hub_grants` used to do).
        let mut legacy_doc = current_idx.doc.clone();
        let mut agents: BTreeSet<String> = BTreeSet::new();
        for g in &current_idx.doc.grants {
            agents.insert(g.agent_id.clone());
        }
        let mut normalized_imports = Vec::with_capacity(imports.len());
        for raw in imports {
            let agent_id = validate_agent_id(&raw.agent_id)?;
            let target = GrantTarget::parse(&raw.target)?.canonical();
            let source = if raw.source.trim().is_empty() {
                "launch_config".to_string()
            } else {
                raw.source.trim().to_string()
            };
            agents.insert(agent_id.clone());
            normalized_imports.push(ExternalAgentGrantImport {
                agent_id,
                target,
                effect: raw.effect,
                source,
            });
        }
        let ts = now_ms();
        for imp in &normalized_imports {
            legacy_doc.grants.retain(|g| {
                !(g.agent_id == imp.agent_id && g.target == imp.target && g.origin_scope.is_none())
            });
            legacy_doc.grants.push(GrantEntry {
                agent_id: imp.agent_id.clone(),
                target: imp.target.clone(),
                effect: imp.effect,
                origin_scope: None,
                updated_at: ts,
                updated_by: imp.source.clone(),
                note: None,
            });
        }
        let legacy_idx = GrantsIndex::from_document(legacy_doc)?;

        let mut overridden_denies = Vec::new();
        let mut migrated_grants = Vec::new();

        // Detect existing narrower-Allow-over-broader-Deny overrides already in Hub grants.json.
        for agent_id in &agents {
            for (provider_id, tools) in catalog {
                for tool_id in tools {
                    let legacy_pre = legacy_idx.evaluate_legacy_specificity(
                        agent_id,
                        CallerOrigin::Local,
                        provider_id,
                        Some(tool_id),
                    );
                    let hub_strict = current_idx.evaluate_for(
                        agent_id,
                        CallerOrigin::Local,
                        provider_id,
                        Some(tool_id),
                    );
                    if legacy_pre.allowed && !hub_strict.allowed && hub_strict.blocked_by.is_some()
                    {
                        let tool_target = format!("{provider_id}/{tool_id}");
                        let matched_import = normalized_imports.iter().find(|imp| {
                            imp.agent_id == *agent_id
                                && imp.effect == GrantEffect::Allow
                                && (imp.target == tool_target
                                    || imp.target == *provider_id
                                    || imp.target == "*")
                        });
                        let (src, ov_target) = match matched_import {
                            Some(imp) => (imp.source.clone(), imp.target.clone()),
                            None => (
                                "hub_narrower_allow".to_string(),
                                legacy_pre
                                    .matched_target
                                    .clone()
                                    .unwrap_or_else(|| tool_target.clone()),
                            ),
                        };
                        overridden_denies.push(OverriddenDenyRecord {
                            agent_id: agent_id.clone(),
                            target: tool_target,
                            denied_by: hub_strict
                                .blocked_by
                                .clone()
                                .unwrap_or(hub_strict.reason.clone()),
                            overridden_by_source: src,
                            overridden_target: ov_target,
                        });
                    }
                }
            }
        }

        // Import every non-denied external grant into Hub `grants.json` idempotently.
        for imp in &normalized_imports {
            let parsed = GrantTarget::parse(&imp.target)?;
            // Never overwrite an explicit Hub Deny (global or per-agent).
            let blocked_by_hub_deny = match &parsed {
                GrantTarget::All => current_idx
                    .by_agent
                    .get(&imp.agent_id)
                    .and_then(|r| GrantsIndex::resolve_tier(r, "*", CallerOrigin::Local))
                    == Some(GrantEffect::Deny),
                GrantTarget::Provider(p) => {
                    let dec = current_idx.evaluate_for(&imp.agent_id, CallerOrigin::Local, p, None);
                    !dec.allowed && dec.blocked_by.is_some()
                }
                GrantTarget::Tool { provider, tool } => {
                    let dec = current_idx.evaluate_for(
                        &imp.agent_id,
                        CallerOrigin::Local,
                        provider,
                        Some(tool),
                    );
                    !dec.allowed && dec.blocked_by.is_some()
                }
            };
            if imp.effect == GrantEffect::Allow && blocked_by_hub_deny {
                if !overridden_denies
                    .iter()
                    .any(|o| o.agent_id == imp.agent_id && o.overridden_target == imp.target)
                {
                    overridden_denies.push(OverriddenDenyRecord {
                        agent_id: imp.agent_id.clone(),
                        target: imp.target.clone(),
                        denied_by: "hub_explicit_deny".to_string(),
                        overridden_by_source: imp.source.clone(),
                        overridden_target: imp.target.clone(),
                    });
                }
                continue;
            }
            let already_same = next_doc.grants.iter().any(|g| {
                g.agent_id == imp.agent_id
                    && g.target == imp.target
                    && g.effect == imp.effect
                    && rule_matches_origin(g.origin_scope, CallerOrigin::Local)
            });
            if already_same {
                continue;
            }
            let entry = GrantEntry {
                agent_id: imp.agent_id.clone(),
                target: imp.target.clone(),
                effect: imp.effect,
                origin_scope: Some(CallerOrigin::Local),
                updated_at: ts,
                updated_by: actor.clone(),
                note: Some(format!("authority migration parity from {}", imp.source)),
            };
            next_doc.grants.retain(|g| {
                !(g.agent_id == imp.agent_id
                    && g.target == imp.target
                    && g.origin_scope == Some(CallerOrigin::Local))
            });
            next_doc.grants.push(entry.clone());
            migrated_grants.push(entry);
        }

        let next_idx = if !migrated_grants.is_empty() {
            next_doc.grants.sort_by(|a, b| {
                a.agent_id
                    .cmp(&b.agent_id)
                    .then_with(|| a.target.cmp(&b.target))
                    .then_with(|| scope_sort_key(a.origin_scope).cmp(&scope_sort_key(b.origin_scope)))
            });
            next_doc.revision = next_doc.revision.saturating_add(1);
            next_doc.updated_at = Some(ts);
            next_doc.audit.push(GrantAuditEntry {
                revision: next_doc.revision,
                at: ts,
                actor,
                op: GrantAuditOp::MigrateAuthority,
                agent_id: "*".to_string(),
                target: None,
                effect: None,
                removed_count: None,
                note: Some(format!(
                    "imported {} grants; {} explicit denies preserved",
                    migrated_grants.len(),
                    overridden_denies.len()
                )),
            });
            if next_doc.audit.len() > MAX_GRANT_AUDIT_ENTRIES {
                let excess = next_doc.audit.len() - MAX_GRANT_AUDIT_ENTRIES;
                next_doc.audit.drain(0..excess);
            }
            let idx = GrantsIndex::from_document(next_doc)?;
            self.persist_if_configured(&idx.doc)?;
            *self.state.write().expect("grants lock poisoned") = idx.clone();
            idx
        } else {
            current_idx
        };

        // Parity check: every agent's post-migration callable tools must match pre-migration
        // callable tools EXCEPT for documented `overridden_denies`.
        let mut unexpected_diffs = Vec::new();
        for agent_id in &agents {
            for (provider_id, tools) in catalog {
                for tool_id in tools {
                    let tool_target = format!("{provider_id}/{tool_id}");
                    let pre = legacy_idx
                        .evaluate_legacy_specificity(
                            agent_id,
                            CallerOrigin::Local,
                            provider_id,
                            Some(tool_id),
                        )
                        .allowed;
                    let post = next_idx
                        .evaluate_for(agent_id, CallerOrigin::Local, provider_id, Some(tool_id))
                        .allowed;
                    if pre != post {
                        let explained = pre
                            && !post
                            && overridden_denies.iter().any(|o| {
                                o.agent_id == *agent_id
                                    && (o.target == tool_target || o.target == *provider_id)
                            });
                        if !explained {
                            unexpected_diffs.push(format!(
                                "{agent_id}:{tool_target} pre={pre} post={post}"
                            ));
                        }
                    }
                }
            }
        }

        Ok(MigrateAuthorityParityReport {
            revision: next_idx.doc.revision,
            parity_ok: unexpected_diffs.is_empty(),
            imported_count: migrated_grants.len(),
            migrated_grants,
            overridden_denies,
            unexpected_diffs,
        })
    }

    /// Return up to `limit` newest audit entries.
    pub fn audit(&self, limit: usize) -> (u64, Vec<GrantAuditEntry>) {
        let guard = self.state.read().expect("grants lock poisoned");
        let cap = limit.clamp(1, MAX_GRANT_AUDIT_ENTRIES);
        let entries: Vec<GrantAuditEntry> = guard
            .doc
            .audit
            .iter()
            .rev()
            .take(cap)
            .cloned()
            .collect();
        (guard.doc.revision, entries)
    }

    /// Set (upsert) an explicit `Allow` or `Deny` rule for `(agent_id, target)`.
    /// Persists atomically before committing in memory.
    pub fn set_grant(&self, req: SetGrantRequest) -> Result<SetGrantResult, HubError> {
        let agent_id = validate_agent_id(&req.agent_id)?;
        let canonical_target = GrantTarget::parse(&req.target)?.canonical();
        let actor = validate_actor(&req.actor)?;
        let note = validate_note(req.note)?;

        let _plock = self
            .persist_lock
            .lock()
            .expect("grants persist lock poisoned");
        let mut next_doc = self.state.read().expect("grants lock poisoned").doc.clone();
        if let Some(expected) = req.expected_revision {
            if next_doc.revision != expected {
                return Err(HubError::Conflict(format!(
                    "expected grants revision {expected}, current revision is {}",
                    next_doc.revision
                )));
            }
        }

        let ts = now_ms();
        let existing_idx = next_doc.grants.iter().position(|g| {
            g.agent_id == agent_id
                && g.target == canonical_target
                && g.origin_scope == req.origin_scope
        });
        let changed = match existing_idx {
            Some(idx) => {
                let prev = &next_doc.grants[idx];
                prev.effect != req.effect || prev.note != note
            }
            None => true,
        };

        let entry = GrantEntry {
            agent_id: agent_id.clone(),
            target: canonical_target.clone(),
            effect: req.effect,
            origin_scope: req.origin_scope,
            updated_at: ts,
            updated_by: actor.clone(),
            note: note.clone(),
        };

        if changed {
            // Remove duplicates for the exact `(agent_id, target, origin_scope)` key (or any
            // narrower scoped rules when an explicit unscoped rule replaces `(agent_id, target)`).
            next_doc.grants.retain(|g| {
                !(g.agent_id == agent_id
                    && g.target == canonical_target
                    && (g.origin_scope == req.origin_scope || req.origin_scope.is_none()))
            });
            next_doc.grants.push(entry.clone());
            next_doc.grants.sort_by(|a, b| {
                a.agent_id
                    .cmp(&b.agent_id)
                    .then_with(|| a.target.cmp(&b.target))
                    .then_with(|| scope_sort_key(a.origin_scope).cmp(&scope_sort_key(b.origin_scope)))
            });
            next_doc.revision = next_doc.revision.saturating_add(1);
            next_doc.updated_at = Some(ts);
            next_doc.audit.push(GrantAuditEntry {
                revision: next_doc.revision,
                at: ts,
                actor,
                op: match req.effect {
                    GrantEffect::Allow => GrantAuditOp::Grant,
                    GrantEffect::Deny => GrantAuditOp::Revoke,
                },
                agent_id,
                target: Some(canonical_target),
                effect: Some(req.effect),
                removed_count: None,
                note,
            });
            if next_doc.audit.len() > MAX_GRANT_AUDIT_ENTRIES {
                let excess = next_doc.audit.len() - MAX_GRANT_AUDIT_ENTRIES;
                next_doc.audit.drain(0..excess);
            }
            let next_idx = GrantsIndex::from_document(next_doc)?;
            self.persist_if_configured(&next_idx.doc)?;
            let rev = next_idx.doc.revision;
            *self.state.write().expect("grants lock poisoned") = next_idx;
            Ok(SetGrantResult {
                revision: rev,
                entry,
                changed: true,
            })
        } else {
            let existing = next_doc.grants[existing_idx.unwrap()].clone();
            Ok(SetGrantResult {
                revision: next_doc.revision,
                entry: existing,
                changed: false,
            })
        }
    }

    /// Remove explicit per-agent override(s) (either one target or all rules for `agent_id`),
    /// returning the agent to the default policy for those targets.
    pub fn reset_grants(&self, req: ResetGrantsRequest) -> Result<ResetGrantsResult, HubError> {
        let agent_id = validate_agent_id(&req.agent_id)?;
        let target_filter = match req.target.as_deref() {
            Some(raw) if !raw.trim().is_empty() => Some(GrantTarget::parse(raw)?.canonical()),
            _ => None,
        };
        let actor = validate_actor(&req.actor)?;

        let _plock = self
            .persist_lock
            .lock()
            .expect("grants persist lock poisoned");
        let mut next_doc = self.state.read().expect("grants lock poisoned").doc.clone();
        if let Some(expected) = req.expected_revision {
            if next_doc.revision != expected {
                return Err(HubError::Conflict(format!(
                    "expected grants revision {expected}, current revision is {}",
                    next_doc.revision
                )));
            }
        }

        let before = next_doc.grants.len();
        next_doc.grants.retain(|g| {
            if g.agent_id != agent_id {
                return true;
            }
            match target_filter.as_deref() {
                Some(t) => g.target != t,
                None => false,
            }
        });
        let removed_count = before.saturating_sub(next_doc.grants.len());
        if removed_count > 0 {
            let ts = now_ms();
            next_doc.revision = next_doc.revision.saturating_add(1);
            next_doc.updated_at = Some(ts);
            next_doc.audit.push(GrantAuditEntry {
                revision: next_doc.revision,
                at: ts,
                actor,
                op: GrantAuditOp::Reset,
                agent_id,
                target: target_filter,
                effect: None,
                removed_count: Some(removed_count),
                note: None,
            });
            if next_doc.audit.len() > MAX_GRANT_AUDIT_ENTRIES {
                let excess = next_doc.audit.len() - MAX_GRANT_AUDIT_ENTRIES;
                next_doc.audit.drain(0..excess);
            }
            let next_idx = GrantsIndex::from_document(next_doc)?;
            self.persist_if_configured(&next_idx.doc)?;
            let rev = next_idx.doc.revision;
            *self.state.write().expect("grants lock poisoned") = next_idx;
            Ok(ResetGrantsResult {
                revision: rev,
                removed_count,
            })
        } else {
            Ok(ResetGrantsResult {
                revision: next_doc.revision,
                removed_count: 0,
            })
        }
    }

    /// Evaluate access for a verified caller invoking or listing `(provider_id, tool_id)`.
    pub fn evaluate(
        &self,
        caller: &VerifiedCaller,
        provider_id: &str,
        tool_id: &str,
    ) -> GrantDecision {
        self.evaluate_for(&caller.agent_id, caller.origin, provider_id, Some(tool_id))
    }

    /// Evaluate provider-level access (without a specific tool ID).
    pub fn evaluate_provider(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
    ) -> GrantDecision {
        self.evaluate_for(agent_id, origin, provider_id, None)
    }

    /// Evaluate access for `(agent_id, origin, provider_id, tool_id)`.
    pub fn evaluate_for(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
        tool_id: Option<&str>,
    ) -> GrantDecision {
        self.state
            .read()
            .expect("grants lock poisoned")
            .evaluate_for(agent_id, origin, provider_id, tool_id)
    }

    /// Record one `would_deny` observation during Log-Only `DenyAll` rollout.
    pub fn record_would_deny(
        &self,
        agent_id: &str,
        agent_name: &str,
        provider_id: &str,
        tool_id: Option<&str>,
        action: &str,
        reason: &str,
    ) {
        let mut tracker = self
            .would_deny_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        tracker.total_count = tracker.total_count.saturating_add(1);
        let key = (
            agent_id.to_string(),
            provider_id.to_string(),
            tool_id.map(str::to_string),
            action.to_string(),
        );
        let ts = now_ms();
        if let Some(existing) = tracker.by_key.get_mut(&key) {
            existing.at = ts;
            existing.count = existing.count.saturating_add(1);
            return;
        }
        if tracker.by_key.len() >= MAX_WOULD_DENY_ENTRIES {
            if let Some(oldest_key) = tracker
                .by_key
                .iter()
                .min_by_key(|(_, obs)| obs.at)
                .map(|(k, _)| k.clone())
            {
                tracker.by_key.remove(&oldest_key);
            }
        }
        tracker.by_key.insert(
            key,
            WouldDenyObservation {
                at: ts,
                agent_id: agent_id.to_string(),
                agent_name: agent_name.to_string(),
                provider_id: provider_id.to_string(),
                tool_id: tool_id.map(str::to_string),
                action: action.to_string(),
                reason: reason.to_string(),
                count: 1,
            },
        );
    }

    /// Return bounded `would_deny` observation summary so operators can confirm zero `would_deny`
    /// hits across the live fleet before enabling `DenyAll` enforcement.
    pub fn would_deny_summary(&self) -> WouldDenySummary {
        let guard = self.state.read().expect("grants lock poisoned");
        let tracker = self
            .would_deny_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut entries: Vec<WouldDenyObservation> = tracker.by_key.values().cloned().collect();
        entries.sort_by(|a, b| b.at.cmp(&a.at));
        WouldDenySummary {
            total_count: tracker.total_count,
            unique_count: entries.len(),
            default_policy: guard.doc.default_policy,
            migration_version: guard.doc.migration_version,
            enforce_deny_all: guard.doc.enforce_deny_all,
            enforce_deny_all_providers: guard.doc.enforce_deny_all_providers.clone(),
            entries,
        }
    }

    /// Update the two-mode `DenyAll` per-gap enforcement switch (`enforce_deny_all` global flag
    /// and/or `enforce_deny_all_providers` per-provider allowlist). Persists atomically to
    /// `grants.json`. Defaults remain OFF (Log-Only) until explicitly switched on.
    pub fn set_enforcement(
        &self,
        enforce_deny_all: bool,
        enforce_deny_all_providers: Vec<String>,
        actor: &str,
        expected_revision: Option<u64>,
    ) -> Result<EnforcementConfigResult, HubError> {
        let actor = validate_actor(actor)?;
        let mut clean_providers = Vec::new();
        for raw_p in enforce_deny_all_providers {
            let trimmed = raw_p.trim();
            if trimmed.is_empty() {
                continue;
            }
            validate_grant_provider(trimmed)?;
            if !clean_providers.iter().any(|p| p == trimmed) {
                clean_providers.push(trimmed.to_string());
            }
        }
        clean_providers.sort();

        let _plock = self
            .persist_lock
            .lock()
            .expect("grants persist lock poisoned");
        let mut next_doc = self.state.read().expect("grants lock poisoned").doc.clone();
        if let Some(expected) = expected_revision {
            if next_doc.revision != expected {
                return Err(HubError::Conflict(format!(
                    "expected grants revision {expected}, current revision is {}",
                    next_doc.revision
                )));
            }
        }
        let changed = next_doc.enforce_deny_all != enforce_deny_all
            || next_doc.enforce_deny_all_providers != clean_providers;
        if changed {
            let ts = now_ms();
            next_doc.enforce_deny_all = enforce_deny_all;
            next_doc.enforce_deny_all_providers = clean_providers.clone();
            next_doc.revision = next_doc.revision.saturating_add(1);
            next_doc.updated_at = Some(ts);
            next_doc.audit.push(GrantAuditEntry {
                revision: next_doc.revision,
                at: ts,
                actor,
                op: GrantAuditOp::ConfigureEnforcement,
                agent_id: "*".to_string(),
                target: None,
                effect: None,
                removed_count: None,
                note: Some(format!(
                    "enforce_deny_all={enforce_deny_all}, providers={}",
                    clean_providers.join(",")
                )),
            });
            if next_doc.audit.len() > MAX_GRANT_AUDIT_ENTRIES {
                let excess = next_doc.audit.len() - MAX_GRANT_AUDIT_ENTRIES;
                next_doc.audit.drain(0..excess);
            }
            let next_idx = GrantsIndex::from_document(next_doc)?;
            self.persist_if_configured(&next_idx.doc)?;
            let rev = next_idx.doc.revision;
            let dp = next_idx.doc.default_policy;
            *self.state.write().expect("grants lock poisoned") = next_idx;
            Ok(EnforcementConfigResult {
                revision: rev,
                default_policy: dp,
                enforce_deny_all,
                enforce_deny_all_providers: clean_providers,
                changed: true,
            })
        } else {
            Ok(EnforcementConfigResult {
                revision: next_doc.revision,
                default_policy: next_doc.default_policy,
                enforce_deny_all: next_doc.enforce_deny_all,
                enforce_deny_all_providers: next_doc.enforce_deny_all_providers,
                changed: false,
            })
        }
    }

    /// One-time idempotent migration from `AllowLocal` to explicit per-identity local `*` Allow
    /// grants + `DefaultGrantPolicy::DenyAll` in **Log-Only** mode (`enforce_deny_all = false`,
    /// per the security-batch rule).
    ///
    /// Invariants:
    /// - Idempotent: once `migration_version >= 1`, subsequent invocations are clean no-ops.
    /// - Zero regression for live identities: every identity in `identity_ids ∪ existing grants`
    ///   lacking an explicit `*` rule matching `Local` receives `(agent_id, "*", Allow,
    ///   origin_scope: Some(CallerOrigin::Local))`. Existing explicit `Deny` rules remain intact
    ///   and still beat `*` by specificity precedence.
    /// - Zero remote escalation: migrated `*` rules carry `origin_scope: Some(CallerOrigin::Local)`
    ///   so `CallerOrigin::Remote` callers remain fail-closed (`remote_default_deny`).
    /// - Enforcement stays OFF (`enforce_deny_all = false`): ungranted post-migration calls are
    ///   logged as `would_deny` while still allowed until explicitly switched on later.
    pub fn migrate_allow_local_to_explicit_deny_all(
        &self,
        identity_ids: &[String],
        actor: &str,
    ) -> Result<MigrateDenyAllResult, HubError> {
        let actor = validate_actor(actor)?;
        let _plock = self
            .persist_lock
            .lock()
            .expect("grants persist lock poisoned");
        let mut next_doc = self.state.read().expect("grants lock poisoned").doc.clone();
        if next_doc.migration_version >= CURRENT_GRANTS_MIGRATION_VERSION {
            return Ok(MigrateDenyAllResult {
                migrated: false,
                revision: next_doc.revision,
                migration_version: next_doc.migration_version,
                default_policy: next_doc.default_policy,
                enforce_deny_all: next_doc.enforce_deny_all,
                granted_agent_ids: Vec::new(),
            });
        }

        let mut all_ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for g in &next_doc.grants {
            if let Ok(valid) = validate_agent_id(&g.agent_id) {
                all_ids.insert(valid);
            }
        }
        for raw in identity_ids {
            if let Ok(valid) = validate_agent_id(raw) {
                all_ids.insert(valid);
            }
        }

        let ts = now_ms();
        let mut granted_agent_ids = Vec::new();
        if next_doc.default_policy == DefaultGrantPolicy::AllowLocal {
            for agent_id in all_ids {
                let already_has_local_wildcard = next_doc.grants.iter().any(|g| {
                    g.agent_id == agent_id
                        && g.target == "*"
                        && rule_matches_origin(g.origin_scope, CallerOrigin::Local)
                });
                if !already_has_local_wildcard {
                    next_doc.grants.push(GrantEntry {
                        agent_id: agent_id.clone(),
                        target: "*".to_string(),
                        effect: GrantEffect::Allow,
                        origin_scope: Some(CallerOrigin::Local),
                        updated_at: ts,
                        updated_by: actor.clone(),
                        note: Some("T-1923 Slice 3 one-time migration from AllowLocal".to_string()),
                    });
                    granted_agent_ids.push(agent_id);
                }
            }
        }

        next_doc.grants.sort_by(|a, b| {
            a.agent_id
                .cmp(&b.agent_id)
                .then_with(|| a.target.cmp(&b.target))
                .then_with(|| scope_sort_key(a.origin_scope).cmp(&scope_sort_key(b.origin_scope)))
        });
        next_doc.default_policy = DefaultGrantPolicy::DenyAll;
        next_doc.migration_version = CURRENT_GRANTS_MIGRATION_VERSION;
        next_doc.revision = next_doc.revision.saturating_add(1);
        next_doc.updated_at = Some(ts);
        next_doc.audit.push(GrantAuditEntry {
            revision: next_doc.revision,
            at: ts,
            actor,
            op: GrantAuditOp::Migrate,
            agent_id: "*".to_string(),
            target: Some("*".to_string()),
            effect: Some(GrantEffect::Allow),
            removed_count: None,
            note: Some(format!(
                "migrated {} identities to explicit local * Allow; defaultPolicy=deny_all (log-only, enforceDenyAll={})",
                granted_agent_ids.len(),
                next_doc.enforce_deny_all
            )),
        });
        if next_doc.audit.len() > MAX_GRANT_AUDIT_ENTRIES {
            let excess = next_doc.audit.len() - MAX_GRANT_AUDIT_ENTRIES;
            next_doc.audit.drain(0..excess);
        }

        let next_idx = GrantsIndex::from_document(next_doc)?;
        self.persist_if_configured(&next_idx.doc)?;
        let rev = next_idx.doc.revision;
        let enforce = next_idx.doc.enforce_deny_all;
        *self.state.write().expect("grants lock poisoned") = next_idx;
        Ok(MigrateDenyAllResult {
            migrated: true,
            revision: rev,
            migration_version: CURRENT_GRANTS_MIGRATION_VERSION,
            default_policy: DefaultGrantPolicy::DenyAll,
            enforce_deny_all: enforce,
            granted_agent_ids,
        })
    }

    /// Return whether `provider_id` may contribute at least one tool to `tools/list` for `caller`
    /// (checked before calling `provider.list_tools()` so revoked lazy providers never spawn).
    ///
    /// Under strict deny-wins semantics, if the provider is globally disabled OR denied for this
    /// agent at `*` or `<provider>` level, NO tool under the provider is callable or listable.
    pub fn is_provider_listable(&self, caller: &VerifiedCaller, provider_id: &str) -> bool {
        let base = self.evaluate_for(&caller.agent_id, caller.origin, provider_id, None);
        if base.allowed {
            return true;
        }
        if !base.global_enabled || base.blocked_by.is_some() {
            return false;
        }
        // Only when provider is NOT explicitly denied (e.g. DenyAll or Remote default), an
        // explicit tool-level Allow under this provider surfaces that specific tool.
        let guard = self.state.read().expect("grants lock poisoned");
        let prefix = format!("{provider_id}/");
        guard.by_agent.get(&caller.agent_id).is_some_and(|rules| {
            rules.iter().any(|(target, entries)| {
                target.starts_with(&prefix)
                    && !guard.disabled_tools.contains(target)
                    && GrantsIndex::resolve_tier(rules, target, caller.origin)
                        == Some(GrantEffect::Allow)
                    && !entries.is_empty()
            })
        })
    }

    /// Whether the caller has an explicit provider- or tool-level `Allow` grant covering
    /// `provider_id` (NOT a broad `*` wildcard), allowing it to surface in `tools/list` even when
    /// the provider is disabled in `FocusDefaults::disabled_providers` (e.g. `chrome_devtools`).
    /// Always returns `false` when the provider is globally disabled or explicitly denied.
    pub fn has_explicit_provider_allow(&self, caller: &VerifiedCaller, provider_id: &str) -> bool {
        let base = self.evaluate_for(&caller.agent_id, caller.origin, provider_id, None);
        if !base.global_enabled || base.blocked_by.is_some() {
            return false;
        }
        if base.allowed && base.is_override && base.matched_target.as_deref() != Some("*") {
            return true;
        }
        let guard = self.state.read().expect("grants lock poisoned");
        let prefix = format!("{provider_id}/");
        guard.by_agent.get(&caller.agent_id).is_some_and(|rules| {
            rules.iter().any(|(target, entries)| {
                target.starts_with(&prefix)
                    && !guard.disabled_tools.contains(target)
                    && GrantsIndex::resolve_tier(rules, target, caller.origin)
                        == Some(GrantEffect::Allow)
                    && !entries.is_empty()
            })
        })
    }

    fn persist_if_configured(&self, doc: &GrantsDocument) -> Result<(), HubError> {
        let Some(path) = &self.persist_path else {
            return Ok(());
        };
        let bytes = serde_json::to_vec_pretty(doc)
            .map_err(|err| HubError::Internal(format!("serialize grants store: {err}")))?;
        write_private_atomic(path, &bytes)
            .map_err(|err| HubError::Internal(format!("persist grants store: {err}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local_caller(agent_id: &str, name: &str) -> VerifiedCaller {
        VerifiedCaller {
            agent_id: agent_id.into(),
            session_id: "s_1".into(),
            incarnation_id: "inc_1".into(),
            name: name.into(),
            project: "proj".into(),
            role: "agent".into(),
            origin: CallerOrigin::Local,
            node: "local".into(),
            client_key: None,
            sender_kind: "agent".into(),
            tier: "agent".into(),
            tier_version: 0,
            key_id: None,
        }
    }

    fn remote_caller(agent_id: &str, name: &str) -> VerifiedCaller {
        let mut c = local_caller(agent_id, name);
        c.origin = CallerOrigin::Remote;
        c.node = "remote-box".into();
        c
    }

    #[test]
    fn target_parsing_normalizes_slash_and_dunder_and_rejects_invalid() {
        assert_eq!(GrantTarget::parse("*").unwrap(), GrantTarget::All);
        assert_eq!(
            GrantTarget::parse("playwright").unwrap(),
            GrantTarget::Provider("playwright".into())
        );
        assert_eq!(
            GrantTarget::parse("playwright/browser_click")
                .unwrap()
                .canonical(),
            "playwright/browser_click"
        );
        assert_eq!(
            GrantTarget::parse("playwright__browser_click")
                .unwrap()
                .canonical(),
            "playwright/browser_click"
        );
        assert!(GrantTarget::parse("").is_err());
        assert!(GrantTarget::parse("a/b/c").is_err());
        assert!(GrantTarget::parse("a__b__c").is_err());
        assert!(GrantTarget::parse("UPPER/tool").is_err());
        assert!(GrantTarget::parse("bad__prov/tool").is_err());
    }

    #[test]
    fn deny_wins_everywhere_across_global_provider_tool_wildcard_and_matches_by_agent_id_only() {
        let store = GrantStore::in_memory_with_default(DefaultGrantPolicy::DenyAll);
        store
            .set_enforcement(true, Vec::new(), "operator:proj:owner", Some(0))
            .unwrap();
        let alice = local_caller("a_alice", "alice");
        let renamed_alice = local_caller("a_alice", "bravo");
        let impostor_named_alice = local_caller("a_other", "alice");

        // Under enforced DenyAll, default denies local callers until explicitly granted.
        assert!(!store.evaluate(&alice, "playwright", "browser_click").allowed);

        // Grant playwright, deny browser_evaluate -> click allowed, evaluate denied, chrome denied.
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright".into(),
                effect: GrantEffect::Allow,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: Some(1),
            })
            .unwrap();
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright/browser_evaluate".into(),
                effect: GrantEffect::Deny,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: Some(2),
            })
            .unwrap();

        assert!(!store.evaluate(&alice, "chrome_devtools", "open").allowed);
        assert!(store.evaluate(&alice, "playwright", "browser_click").allowed);
        assert!(!store.evaluate(&alice, "playwright", "browser_evaluate").allowed);

        // Rename-proof: same immutable agent_id keeps exact rules even if display name changes.
        assert!(!store
            .evaluate(&renamed_alice, "playwright", "browser_evaluate")
            .allowed);
        assert!(store
            .evaluate(&renamed_alice, "playwright", "browser_click")
            .allowed);

        // Another agent_id named "alice" does NOT inherit a_alice's rules.
        assert!(!store
            .evaluate(&impostor_named_alice, "playwright", "browser_click")
            .allowed);

        // Deny wins over narrower Allow: provider Deny beats tool Allow!
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright/browser_click".into(),
                effect: GrantEffect::Allow,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: Some(3),
            })
            .unwrap();
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright".into(),
                effect: GrantEffect::Deny,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: Some(4),
            })
            .unwrap();
        let dec = store.evaluate(&alice, "playwright", "browser_click");
        assert!(!dec.allowed);
        assert_eq!(dec.blocked_by.as_deref(), Some("agent_provider"));
        assert!(!store.is_provider_listable(&alice, "playwright"));

        // Global tool/provider disable wins over explicit per-agent Allow!
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_other".into(),
                target: "playwright/browser_click".into(),
                effect: GrantEffect::Allow,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: Some(5),
            })
            .unwrap();
        assert!(store
            .evaluate(&impostor_named_alice, "playwright", "browser_click")
            .allowed);
        store
            .set_global(SetGlobalGrantRequest {
                target: "playwright/browser_click".into(),
                enabled: false,
                actor: "operator:proj:owner".into(),
                note: Some("global tool disable".into()),
                expected_revision: Some(6),
            })
            .unwrap();
        let gtool = store.evaluate(&impostor_named_alice, "playwright", "browser_click");
        assert!(!gtool.allowed);
        assert!(!gtool.global_enabled);
        assert_eq!(gtool.blocked_by.as_deref(), Some("global_tool"));

        // Global provider disable wins over everything and makes provider unlistable.
        store
            .set_global(SetGlobalGrantRequest {
                target: "playwright".into(),
                enabled: false,
                actor: "operator:proj:owner".into(),
                note: Some("global provider disable".into()),
                expected_revision: Some(7),
            })
            .unwrap();
        let gprov = store.evaluate(&impostor_named_alice, "playwright", "browser_snapshot");
        assert!(!gprov.allowed);
        assert!(!gprov.global_enabled);
        assert_eq!(gprov.blocked_by.as_deref(), Some("global_provider"));
        assert!(!store.is_provider_listable(&impostor_named_alice, "playwright"));

        // Stale expected_revision is rejected with Conflict.
        let err = store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright".into(),
                effect: GrantEffect::Deny,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: Some(1),
            })
            .unwrap_err();
        assert!(matches!(err, HubError::Conflict(_)));
    }

    #[test]
    fn remote_callers_default_deny_until_explicit_allow() {
        let store = GrantStore::in_memory();
        let remote = remote_caller("a_remote_1", "remote-agent");
        let dec = store.evaluate(&remote, "playwright", "browser_snapshot");
        assert!(!dec.allowed);
        assert_eq!(dec.reason, "remote_default_deny");
        assert!(!store.is_provider_listable(&remote, "playwright"));

        store
            .set_grant(SetGrantRequest {
                agent_id: "a_remote_1".into(),
                target: "playwright/browser_snapshot".into(),
                effect: GrantEffect::Allow,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: None,
                expected_revision: None,
            })
            .unwrap();
        assert!(store.is_provider_listable(&remote, "playwright"));
        assert!(store
            .evaluate(&remote, "playwright", "browser_snapshot")
            .allowed);
        assert!(!store
            .evaluate(&remote, "playwright", "browser_click")
            .allowed);
    }

    #[test]
    fn persistence_roundtrip_and_corrupt_file_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("grants.json");

        let store = GrantStore::from_file(path.clone()).unwrap();
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright".into(),
                effect: GrantEffect::Deny,
                actor: "operator:proj:owner".into(),
                origin_scope: None,
                note: Some("no browser".into()),
                expected_revision: Some(0),
            })
            .unwrap();
        drop(store);

        let reloaded = GrantStore::from_file(path.clone()).unwrap();
        assert_eq!(reloaded.revision(), 1);
        assert!(!reloaded
            .evaluate(&local_caller("a_alice", "alice"), "playwright", "click")
            .allowed);
        let reset = reloaded
            .reset_grants(ResetGrantsRequest {
                agent_id: "a_alice".into(),
                target: None,
                actor: "operator:proj:owner".into(),
                expected_revision: Some(1),
            })
            .unwrap();
        assert_eq!(reset.removed_count, 1);
        assert_eq!(reset.revision, 2);
        assert!(reloaded
            .evaluate(&local_caller("a_alice", "alice"), "playwright", "click")
            .allowed);

        // Corrupt grants.json must fail closed on startup instead of silently opening access.
        std::fs::write(&path, "{ not valid json").unwrap();
        assert!(GrantStore::from_file(path).is_err());
    }

    /// R1 control: ONLY genuinely absent `grants.json` loads default AllowLocal.
    /// A dangling symlink, directory, or unreadable path MUST fail closed instead of
    /// silently substituting revision-0 AllowLocal (even when `tokens.json` is intact).
    #[cfg(unix)]
    #[test]
    fn dangling_symlink_and_unreadable_policy_path_fail_closed() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let grants_path = dir.path().join("grants.json");

        // 1. Genuine first-boot absence loads default AllowLocal.
        let fresh = GrantStore::from_file(grants_path.clone()).unwrap();
        assert_eq!(fresh.revision(), 0);
        assert!(fresh
            .evaluate(&local_caller("a_alice", "alice"), "demo", "echo")
            .allowed);

        // 2. Dangling symlink at grants.json MUST fail closed (NOT fall back to AllowLocal)
        //    AND McpHub::from_config_with_broker must refuse startup even with valid tokens.json!
        let missing_target = dir.path().join("nonexistent-policy-target.json");
        symlink(&missing_target, &grants_path).unwrap();
        assert!(
            GrantStore::from_file(grants_path.clone()).is_err(),
            "dangling grants.json symlink must fail closed"
        );

        let tokens = crate::tokens::TokenRegistry::from_file(
            "local",
            dir.path().join("tokens.json"),
        )
        .unwrap();
        tokens
            .issue(crate::tokens::IssueTokenRequest {
                agent_id: "a_alice".into(),
                session_id: "s_alice".into(),
                incarnation_id: "inc_1".into(),
                name: "alice".into(),
                project: "proj".into(),
                role: "agent".into(),
                harness: None,
                client_key: None,
                tier: None,
                tier_version: None,
            })
            .unwrap();
        let cfg = crate::HubConfig {
            node_name: "local".into(),
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            state_dir: Some(dir.path().to_path_buf()),
            admin_token: Some("adm_test".into()),
            playwright: None,
            chrome_devtools: None,
        };
        assert!(
            crate::McpHub::from_config_with_broker(
                &cfg,
                std::sync::Arc::new(crate::broker::StubBrokerClient::new()),
            )
            .is_err(),
            "McpHub startup must fail closed when grants.json is a dangling symlink even with valid tokens.json"
        );

        // 3. Directory at grants.json (read error) must fail closed.
        std::fs::remove_file(&grants_path).unwrap();
        std::fs::create_dir(&grants_path).unwrap();
        assert!(
            GrantStore::from_file(grants_path.clone()).is_err(),
            "directory at grants.json must fail closed"
        );
        std::fs::remove_dir(&grants_path).unwrap();

        // 4. Parent path component is a regular file (ENOTDIR lookup failure) must fail closed.
        let file_as_parent = dir.path().join("not_a_dir");
        std::fs::write(&file_as_parent, "block").unwrap();
        assert!(
            GrantStore::from_file(file_as_parent.join("grants.json")).is_err(),
            "ENOTDIR lookup error on grants.json must fail closed"
        );
    }

    /// R2 control: hand-edited aliases (`demo__danger`), whitespace-padded agent IDs, and
    /// conflicting duplicates in both `[Allow, Deny]` and `[Deny, Allow]` orders must
    /// canonicalize cleanly with Deny-wins safety so load, list, evaluate, upsert, reset,
    /// audit, and persisted JSON always agree on one canonical identity.
    #[test]
    fn canonical_aliases_and_conflicting_duplicates_are_coherent_across_load_and_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("grants.json");

        // Hand-edited document with:
        // - `[Allow, Deny]` duplicate pair for `a_alice` on `demo/danger` (using `demo__danger` alias & spaces)
        // - `[Deny, Allow]` duplicate pair for `a_bravo` on `demo/echo`
        // - Unrelated rule for `a_carol` on `playwright`
        let hand_edited = serde_json::json!({
            "version": 1,
            "revision": 3,
            "defaultPolicy": "allow_local",
            "updatedAt": 1000,
            "grants": [
                {
                    "agentId": " a_alice ",
                    "target": "demo/danger",
                    "effect": "allow",
                    "updatedAt": 900,
                    "updatedBy": "operator:p:owner",
                    "note": "same note"
                },
                {
                    "agentId": "a_alice",
                    "target": "demo__danger",
                    "effect": "deny",
                    "updatedAt": 950,
                    "updatedBy": "operator:p:owner",
                    "note": "same note"
                },
                {
                    "agentId": "a_bravo",
                    "target": "demo__echo",
                    "effect": "deny",
                    "updatedAt": 910,
                    "updatedBy": "operator:p:owner"
                },
                {
                    "agentId": " a_bravo ",
                    "target": "demo/echo",
                    "effect": "allow",
                    "updatedAt": 920,
                    "updatedBy": "operator:p:owner"
                },
                {
                    "agentId": "a_carol",
                    "target": "playwright",
                    "effect": "deny",
                    "updatedAt": 930,
                    "updatedBy": "operator:p:owner"
                }
            ],
            "audit": []
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&hand_edited).unwrap()).unwrap();

        let store = GrantStore::from_file(path.clone()).unwrap();
        let alice = local_caller("a_alice", "alice");
        let peer_caller = local_caller("a_bravo", "peer_caller");
        let carol = local_caller("a_carol", "carol");

        // Deny wins on BOTH `[Allow, Deny]` and `[Deny, Allow]` duplicates!
        assert!(!store.evaluate(&alice, "demo", "danger").allowed);
        assert!(!store.evaluate(&peer_caller, "demo", "echo").allowed);
        assert!(!store.evaluate(&carol, "playwright", "click").allowed);

        // Filtered list sees canonical `a_alice` + `demo/danger` (single deduplicated Deny entry).
        let listed = store.list(Some("a_alice"), Some("demo"));
        assert_eq!(listed.grants.len(), 1);
        assert_eq!(listed.grants[0].agent_id, "a_alice");
        assert_eq!(listed.grants[0].target, "demo/danger");
        assert_eq!(listed.grants[0].effect, GrantEffect::Deny);

        // Granting Allow on `demo/danger` with the SAME note MUST see current effective Deny ->
        // `changed == true`, revision increments 3 -> 4, persisted file has single Allow entry!
        let granted = store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "demo/danger".into(),
                effect: GrantEffect::Allow,
                actor: "operator:p:owner".into(),
                origin_scope: None,
                note: Some("same note".into()),
                expected_revision: Some(3),
            })
            .unwrap();
        assert!(granted.changed);
        assert_eq!(granted.revision, 4);
        assert_eq!(granted.entry.effect, GrantEffect::Allow);
        assert!(store.evaluate(&alice, "demo", "danger").allowed);

        // Repeat identical Allow on single canonical rule -> no-op (`changed == false`, rev 4).
        let noop = store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "demo__danger".into(),
                effect: GrantEffect::Allow,
                actor: "operator:p:owner".into(),
                origin_scope: None,
                note: Some("same note".into()),
                expected_revision: Some(4),
            })
            .unwrap();
        assert!(!noop.changed);
        assert_eq!(noop.revision, 4);

        // Reset `a_bravo`'s aliased `demo/echo` removes exactly 1 entry and restores access.
        let reset = store
            .reset_grants(ResetGrantsRequest {
                agent_id: "a_bravo".into(),
                target: Some("demo/echo".into()),
                actor: "operator:p:owner".into(),
                expected_revision: Some(4),
            })
            .unwrap();
        assert_eq!(reset.removed_count, 1);
        assert_eq!(reset.revision, 5);
        assert!(store.evaluate(&peer_caller, "demo", "echo").allowed);

        // Unrelated `a_carol` deny is completely untouched; reload from disk agrees 100%.
        drop(store);
        let reloaded = GrantStore::from_file(path).unwrap();
        assert_eq!(reloaded.revision(), 5);
        assert!(reloaded.evaluate(&alice, "demo", "danger").allowed);
        assert!(reloaded.evaluate(&peer_caller, "demo", "echo").allowed);
        assert!(!reloaded.evaluate(&carol, "playwright", "click").allowed);
        let (_, audit) = reloaded.audit(10);
        assert_eq!(audit.len(), 2); // rev 5 reset + rev 4 grant
        assert_eq!(audit[0].revision, 5);
        assert_eq!(audit[1].revision, 4);
    }
}
