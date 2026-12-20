//! Nexus-owned per-agent MCP access grants (T-921).
//!
//! Stored atomically (`0600`) in `$NEXUS_HOME/mcp-hub/grants.json` and enforced directly inside
//! `nexus-mcp-hub` on both `tools/list` and `tools/call` so no local or remote MCP caller can
//! bypass a revoked provider or tool.
//!
//! Decision rule for `(caller, provider_id, tool_id)`:
//! 1. Match ONLY by immutable `caller.agent_id` (never mutable display `name`).
//! 2. Precedence by resource specificity:
//!    - Exact tool rule: `<provider>/<tool>`
//!    - Provider rule:   `<provider>`
//!    - Agent wildcard:  `*`
//!    Inside any tier, deny wins over allow (fail-closed).
//! 3. Fallback default policy when no rule matches:
//!    - `CallerOrigin::Remote`: ALWAYS DENY (explicit allow grant required).
//!    - `CallerOrigin::Local`: governed by `default_policy` (`AllowLocal` by default; optional
//!      `DenyAll` strict allowlist mode).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::tokens::write_private_atomic;
use crate::types::{
    validate_provider_id, validate_tool_id, CallerOrigin, HubError, VerifiedCaller,
};

/// Persisted schema version for `grants.json`.
pub const GRANTS_SCHEMA_VERSION: u32 = 1;

/// Maximum number of retained audit entries in `grants.json`.
pub const MAX_GRANT_AUDIT_ENTRIES: usize = 200;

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
            updated_at: None,
            grants: Vec::new(),
            audit: Vec::new(),
        }
    }
}

/// Read-only snapshot returned by `GET /grants`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantsSnapshot {
    pub revision: u64,
    pub default_policy: DefaultGrantPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    pub grants: Vec<GrantEntry>,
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
}

/// Request body for `POST /grants/set`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetGrantRequest {
    pub agent_id: String,
    pub target: String,
    pub effect: GrantEffect,
    pub actor: String,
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
}

/// Effective decision summary for one registered provider.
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
    pub tools: Vec<EffectiveToolGrant>,
}

/// Full effective access explanation returned by `GET /grants/effective`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveGrantsReport {
    pub revision: u64,
    pub agent_id: String,
    pub origin: CallerOrigin,
    pub default_policy: DefaultGrantPolicy,
    pub overrides: Vec<GrantEntry>,
    pub providers: Vec<EffectiveProviderGrant>,
}

/// Indexed in-memory representation paired with the persisted document.
#[derive(Debug, Clone, Default)]
struct GrantsIndex {
    doc: GrantsDocument,
    /// `agent_id` -> `(canonical_target -> GrantEffect)` where duplicate entries in a file
    /// resolve fail-closed (Deny wins over Allow).
    by_agent: BTreeMap<String, BTreeMap<String, GrantEffect>>,
}

impl GrantsIndex {
    /// Validate, canonicalize, and deduplicate a persisted/mutated grants document so
    /// `doc.grants` and `by_agent` ALWAYS share one canonical `(agent_id, target)` identity.
    ///
    /// If a hand-edited file contains aliases (e.g. `demo__danger` vs `demo/danger`, padded
    /// `agent_id`) or duplicate rules for the same canonical pair, Deny wins over Allow
    /// (fail-closed) until an explicit operator mutation commits a replacement.
    fn from_document(mut doc: GrantsDocument) -> Result<Self, HubError> {
        if doc.version != GRANTS_SCHEMA_VERSION {
            return Err(HubError::Internal(format!(
                "unsupported grants.json schema version {} (expected {})",
                doc.version, GRANTS_SCHEMA_VERSION
            )));
        }
        let mut deduped: BTreeMap<(String, String), GrantEntry> = BTreeMap::new();
        for mut entry in doc.grants.drain(..) {
            let agent_id = validate_agent_id(&entry.agent_id)?;
            let canonical = GrantTarget::parse(&entry.target)?.canonical();
            entry.agent_id = agent_id.clone();
            entry.target = canonical.clone();
            let key = (agent_id, canonical);
            match deduped.get(&key) {
                Some(existing) if existing.effect == GrantEffect::Deny && entry.effect != GrantEffect::Deny => {
                    // Fail-closed: Deny beats Allow on conflicting duplicate rules.
                }
                _ => {
                    deduped.insert(key, entry);
                }
            }
        }
        let mut by_agent: BTreeMap<String, BTreeMap<String, GrantEffect>> = BTreeMap::new();
        doc.grants = Vec::with_capacity(deduped.len());
        for ((agent_id, canonical), entry) in deduped {
            by_agent
                .entry(agent_id)
                .or_default()
                .insert(canonical, entry.effect);
            doc.grants.push(entry);
        }
        Ok(Self { doc, by_agent })
    }

    fn evaluate_for(
        &self,
        agent_id: &str,
        origin: CallerOrigin,
        provider_id: &str,
        tool_id: Option<&str>,
    ) -> GrantDecision {
        if let Some(rules) = self.by_agent.get(agent_id) {
            if let Some(tid) = tool_id {
                let tool_target = format!("{provider_id}/{tid}");
                if let Some(&effect) = rules.get(&tool_target) {
                    return GrantDecision {
                        allowed: effect == GrantEffect::Allow,
                        effect,
                        reason: match effect {
                            GrantEffect::Allow => "explicit_tool_allow".into(),
                            GrantEffect::Deny => "explicit_tool_deny".into(),
                        },
                        matched_target: Some(tool_target),
                        is_override: true,
                    };
                }
            }
            if let Some(&effect) = rules.get(provider_id) {
                return GrantDecision {
                    allowed: effect == GrantEffect::Allow,
                    effect,
                    reason: match effect {
                        GrantEffect::Allow => "explicit_provider_allow".into(),
                        GrantEffect::Deny => "explicit_provider_deny".into(),
                    },
                    matched_target: Some(provider_id.to_string()),
                    is_override: true,
                };
            }
            if let Some(&effect) = rules.get("*") {
                return GrantDecision {
                    allowed: effect == GrantEffect::Allow,
                    effect,
                    reason: match effect {
                        GrantEffect::Allow => "explicit_wildcard_allow".into(),
                        GrantEffect::Deny => "explicit_wildcard_deny".into(),
                    },
                    matched_target: Some("*".to_string()),
                    is_override: true,
                };
            }
        }

        // Fail-closed for remote callers: never inherit AllowLocal.
        if origin == CallerOrigin::Remote {
            return GrantDecision {
                allowed: false,
                effect: GrantEffect::Deny,
                reason: "remote_default_deny".into(),
                matched_target: None,
                is_override: false,
            };
        }

        match self.doc.default_policy {
            DefaultGrantPolicy::AllowLocal => GrantDecision {
                allowed: true,
                effect: GrantEffect::Allow,
                reason: "default_allow_local".into(),
                matched_target: None,
                is_override: false,
            },
            DefaultGrantPolicy::DenyAll => GrantDecision {
                allowed: false,
                effect: GrantEffect::Deny,
                reason: "default_deny_all".into(),
                matched_target: None,
                is_override: false,
            },
        }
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

/// Thread-safe, atomically persisted Nexus MCP grant store.
pub struct GrantStore {
    state: RwLock<GrantsIndex>,
    persist_path: Option<PathBuf>,
    persist_lock: Mutex<()>,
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
            updated_at: guard.doc.updated_at,
            grants,
        }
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
        let existing_idx = next_doc
            .grants
            .iter()
            .position(|g| g.agent_id == agent_id && g.target == canonical_target);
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
            updated_at: ts,
            updated_by: actor.clone(),
            note: note.clone(),
        };

        if changed {
            // Remove any duplicates for the exact `(agent_id, target)` pair so each pair has
            // one authoritative effect.
            next_doc
                .grants
                .retain(|g| !(g.agent_id == agent_id && g.target == canonical_target));
            next_doc.grants.push(entry.clone());
            next_doc
                .grants
                .sort_by(|a, b| a.agent_id.cmp(&b.agent_id).then_with(|| a.target.cmp(&b.target)));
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

    /// Return whether `provider_id` may contribute at least one tool to `tools/list` for `caller`
    /// (checked before calling `provider.list_tools()` so revoked lazy providers never spawn).
    pub fn is_provider_listable(&self, caller: &VerifiedCaller, provider_id: &str) -> bool {
        let base = self.evaluate_for(&caller.agent_id, caller.origin, provider_id, None);
        if base.allowed {
            return true;
        }
        // Even if the provider or wildcard is denied, an explicit tool-level Allow under this
        // provider still needs the provider listed so that one tool is exposed.
        let guard = self.state.read().expect("grants lock poisoned");
        let prefix = format!("{provider_id}/");
        guard
            .by_agent
            .get(&caller.agent_id)
            .is_some_and(|rules| {
                rules
                    .iter()
                    .any(|(target, effect)| *effect == GrantEffect::Allow && target.starts_with(&prefix))
            })
    }

    /// Whether the caller has an explicit `Allow` grant covering `provider_id` (either provider
    /// or any tool within it), allowing it to surface in `tools/list` even when the provider is
    /// disabled in `FocusDefaults::disabled_providers` (e.g. `chrome_devtools`).
    pub fn has_explicit_provider_allow(&self, caller: &VerifiedCaller, provider_id: &str) -> bool {
        let base = self.evaluate_for(&caller.agent_id, caller.origin, provider_id, None);
        if base.allowed && base.is_override {
            return true;
        }
        let guard = self.state.read().expect("grants lock poisoned");
        let prefix = format!("{provider_id}/");
        guard
            .by_agent
            .get(&caller.agent_id)
            .is_some_and(|rules| {
                rules
                    .iter()
                    .any(|(target, effect)| *effect == GrantEffect::Allow && target.starts_with(&prefix))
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
    fn precedence_tool_beats_provider_beats_wildcard_beats_default_and_matches_by_agent_id_only() {
        let store = GrantStore::in_memory();
        let alice = local_caller("a_alice", "alice");
        let renamed_alice = local_caller("a_alice", "bravo");
        let impostor_named_alice = local_caller("a_other", "alice");

        // Default allows local callers.
        assert!(store.evaluate(&alice, "playwright", "browser_click").allowed);

        // Revoke all providers for a_alice, then grant playwright, then deny browser_evaluate.
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "*".into(),
                effect: GrantEffect::Deny,
                actor: "operator:proj:owner".into(),
                note: Some("lockdown".into()),
                expected_revision: Some(0),
            })
            .unwrap();
        store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright".into(),
                effect: GrantEffect::Allow,
                actor: "operator:proj:owner".into(),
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
        assert!(!store
            .evaluate(&renamed_alice, "chrome_devtools", "open")
            .allowed);

        // Another agent_id named "alice" does NOT inherit a_alice's rules.
        assert!(store
            .evaluate(&impostor_named_alice, "playwright", "browser_evaluate")
            .allowed);

        // Stale expected_revision is rejected with Conflict.
        let err = store
            .set_grant(SetGrantRequest {
                agent_id: "a_alice".into(),
                target: "playwright".into(),
                effect: GrantEffect::Deny,
                actor: "operator:proj:owner".into(),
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
        let peer_caller = local_caller("a_bravo", "bravo");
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
