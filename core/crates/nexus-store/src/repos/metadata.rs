//! Freeform entity metadata bags.
//!
//! Metadata is deliberately opaque to Nexus: authenticated callers may attach any JSON value to
//! core entities for integrations and launch tooling. Stable entity identity is global; `project`
//! remains presentation metadata and never gates lookup or mutation.
//!
//! Two agent-metadata keys are the exception: `role` (operator-only, it drives the Gateway MCP
//! ACL `role:` subjects) and `nexusAclAudit` (daemon-owned). External writes go through
//! [`Metadata::write_agent_metadata_as`], which guards both inside the write transaction.

use base64::Engine as _;
use libsql::params;

use nexus_common::NexusError;
use nexus_contracts::{ApprovalMode, AutoReplyMode};

use crate::error::{store_err, store_msg};
use crate::repos::sessions::{get_opt_int, get_opt_text, get_text};
use crate::state::Store;

/// Core entities that carry a generic metadata JSON bag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataEntity {
    Message,
    Session,
    Thread,
    Agent,
}

impl MetadataEntity {
    pub fn from_token(token: &str) -> Option<Self> {
        match token {
            "message" | "messages" => Some(Self::Message),
            "session" | "sessions" => Some(Self::Session),
            "thread" | "threads" => Some(Self::Thread),
            "agent" | "agents" => Some(Self::Agent),
            _ => None,
        }
    }

    pub fn token(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Session => "session",
            Self::Thread => "thread",
            Self::Agent => "agent",
        }
    }
}

/// Metadata response returned by the store and daemon command.
#[derive(Debug, Clone, PartialEq)]
pub struct EntityMetadataRow {
    pub entity: MetadataEntity,
    pub id: String,
    pub agent_id: Option<String>,
    pub metadata: serde_json::Value,
    pub revision: i64,
}

/// Agent-metadata key carrying optional display avatar metadata (`D-118a`, `T-1615`):
/// either an identicon variant (`{ "kind": "identicon", "seed": "...", "palette"?: "..." }`)
/// or a bounded raster image (`{ "kind": "image", "mime": "image/png|jpeg|webp", "data": "<base64>" }`).
/// Kept strictly minimal and static on Nexus identity; Lens-side metadata stays in Lens.
pub const AGENT_AVATAR_METADATA_KEY: &str = "avatar";

/// Maximum decoded byte size of a custom uploaded avatar image (`64 KiB`).
pub const AGENT_AVATAR_MAX_IMAGE_BYTES: usize = 65_536;

/// Maximum UTF-8 character length of a custom identicon seed.
pub const AGENT_AVATAR_MAX_SEED_CHARS: usize = 128;

/// Agent-metadata key carrying the agent's role. The Gateway MCP access-control list resolves
/// `role:` subjects from it, so only a local human operator may set, change or clear it through
/// an external `metadata.set`.
pub const AGENT_ROLE_METADATA_KEY: &str = "role";

/// Agent-metadata key carrying the daemon-owned ACL audit trail (`{ last, events }`). Only the
/// daemon's internal writers change it; external `metadata.set` callers (operators included)
/// can neither write nor remove it.
pub const AGENT_ACL_AUDIT_METADATA_KEY: &str = "nexusAclAudit";

/// Most recent ACL audit events kept on one agent.
pub const AGENT_ACL_AUDIT_MAX_EVENTS: usize = 20;

/// Agent-metadata key carrying the daemon-owned system-identity record (`{ key, state,
/// fingerprint, activity }`) for an SDK program's own identity (T-898). Like
/// [`AGENT_ACL_AUDIT_METADATA_KEY`], only the daemon's internal writers change it: external
/// `metadata.set` callers (operators included) can neither write nor remove it, so a revoked
/// identity cannot be flipped back to active outside `local.system.restore`.
pub const AGENT_SYSTEM_IDENTITY_METADATA_KEY: &str = "nexusSystem";

/// The agent-metadata `role` value that marks a system identity.
pub const AGENT_SYSTEM_ROLE: &str = "system";

/// `true` when serialized agent `metadata_json` marks a system identity: role `system` (an
/// operator-only key) plus the daemon-owned [`AGENT_SYSTEM_IDENTITY_METADATA_KEY`] record.
pub fn agent_metadata_is_system_identity(metadata_json: Option<&str>) -> bool {
    let Some(raw) = metadata_json else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    value
        .get(AGENT_ROLE_METADATA_KEY)
        .and_then(serde_json::Value::as_str)
        == Some(AGENT_SYSTEM_ROLE)
        && value
            .get(AGENT_SYSTEM_IDENTITY_METADATA_KEY)
            .is_some_and(serde_json::Value::is_object)
}

/// Canonical agent-metadata key configuring the daemon auto-reply policy (`off` | `humans` | `all`).
pub const AGENT_AUTO_REPLY_METADATA_KEY: &str = "auto_reply";
const AGENT_AUTO_REPLY_CAMEL_KEY: &str = "autoReply";

/// Canonical agent-metadata key holding the per-agent default approval mode (`T-1234`):
/// `auto` | `accept-edits` | `ask` | `skip-all`. Operator-only to set, change or clear.
pub const AGENT_DEFAULT_MODE_METADATA_KEY: &str = "default_mode";
const AGENT_DEFAULT_MODE_CAMEL_KEY: &str = "defaultMode";

/// Canonical agent-metadata key holding the live per-agent auto-approve toggle (`bool`).
/// Defaults to `true` (auto-accept ON) when unset. Human-operator-only; self-toggle is refused.
pub const AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY: &str = "autoApprovePermissions";
const AGENT_AUTO_APPROVE_PERMISSIONS_SNAKE_KEY: &str = "auto_approve_permissions";

/// Canonical agent-metadata key holding the durable per-agent model-proxy toggle (`bool`).
/// Defaults to `true` (proxy ON) when unset. Human-operator-only; self-toggle is refused.
pub const AGENT_PROXY_ENABLED_METADATA_KEY: &str = "proxyEnabled";
const AGENT_PROXY_ENABLED_SNAKE_KEY: &str = "proxy_enabled";

/// Canonical agent-metadata key choosing which side-by-side proxy package routes one agent
/// (`"generic"` = pass-through native proxy, default; `"legacy"` = built-in Node proxy rollback).
/// Human-operator-only; takes effect on the agent's next start.
pub const AGENT_PROXY_CHOICE_METADATA_KEY: &str = "proxyChoice";
const AGENT_PROXY_CHOICE_SNAKE_KEY: &str = "proxy_choice";

/// Normalize an explicit proxy choice string to its canonical token (`"legacy"` or `"generic"`).
/// `"default"` and `"current"` resolve to `"generic"`, while `"legacy"` stays rollback-only.
pub fn normalize_proxy_choice_token(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "legacy" => Some("legacy"),
        "generic" | "native" | "new" | "passthrough" | "default" | "current" => Some("generic"),
        _ => None,
    }
}

/// Parse an explicit `proxyChoice` token from serialized agent `metadata_json`.
pub fn parse_agent_proxy_choice(metadata_json: Option<&str>) -> Option<&'static str> {
    let parsed: serde_json::Value = serde_json::from_str(metadata_json?).ok()?;
    let obj = parsed.as_object()?;
    obj.get(AGENT_PROXY_CHOICE_METADATA_KEY)
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            obj.get(AGENT_PROXY_CHOICE_SNAKE_KEY)
                .and_then(serde_json::Value::as_str)
        })
        .and_then(normalize_proxy_choice_token)
}

/// Resolve the effective per-agent proxy choice (defaults to `"generic"`).
pub fn resolve_agent_proxy_choice(metadata_json: Option<&str>) -> &'static str {
    parse_agent_proxy_choice(metadata_json).unwrap_or("generic")
}

/// Parse an explicit `proxyEnabled` boolean from serialized agent `metadata_json`.
pub fn parse_agent_proxy_enabled(metadata_json: Option<&str>) -> Option<bool> {
    let parsed: serde_json::Value = serde_json::from_str(metadata_json?).ok()?;
    let obj = parsed.as_object()?;
    obj.get(AGENT_PROXY_ENABLED_METADATA_KEY)
        .and_then(serde_json::Value::as_bool)
        .or_else(|| {
            obj.get(AGENT_PROXY_ENABLED_SNAKE_KEY)
                .and_then(serde_json::Value::as_bool)
        })
}

/// Resolve the effective per-agent proxy toggle (default ON = `true`).
pub fn resolve_agent_proxy_enabled(metadata_json: Option<&str>) -> bool {
    parse_agent_proxy_enabled(metadata_json).unwrap_or(true)
}

/// Parse an explicit `autoApprovePermissions` boolean from serialized agent `metadata_json`.
pub fn parse_agent_auto_approve_permissions(metadata_json: Option<&str>) -> Option<bool> {
    let parsed: serde_json::Value = serde_json::from_str(metadata_json?).ok()?;
    let obj = parsed.as_object()?;
    obj.get(AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY)
        .or_else(|| obj.get(AGENT_AUTO_APPROVE_PERMISSIONS_SNAKE_KEY))
        .and_then(serde_json::Value::as_bool)
}

/// Resolve the effective `autoApprovePermissions` toggle for an agent (default ON = `true`).
pub fn resolve_agent_auto_approve_permissions(metadata_json: Option<&str>) -> bool {
    parse_agent_auto_approve_permissions(metadata_json).unwrap_or(true)
}

/// The agent's stored default approval mode, if any, from serialized agent `metadata_json`.
pub fn parse_agent_default_mode(metadata_json: Option<&str>) -> Option<ApprovalMode> {
    let parsed: serde_json::Value = serde_json::from_str(metadata_json?).ok()?;
    let obj = parsed.as_object()?;
    obj.get(AGENT_DEFAULT_MODE_METADATA_KEY)
        .or_else(|| obj.get(AGENT_DEFAULT_MODE_CAMEL_KEY))
        .and_then(serde_json::Value::as_str)
        .and_then(ApprovalMode::parse)
}

/// Canonical message-metadata key marking daemon-emitted automatic replies (`T-954`).
pub const MESSAGE_AUTO_REPLY_METADATA_KEY: &str = "auto_reply";
const MESSAGE_AUTO_REPLY_CAMEL_KEY: &str = "autoReply";

/// Canonical message-metadata key carrying relay provenance (`T-1734`).
pub const MESSAGE_RELAY_METADATA_KEY: &str = "relay";

/// Parse an explicit `auto_reply` mode from serialized agent `metadata_json`, accepting both
/// canonical `auto_reply` and camelCase `autoReply`.
pub fn parse_agent_auto_reply(metadata_json: Option<&str>) -> Option<AutoReplyMode> {
    let raw = metadata_json?;
    let parsed: serde_json::Value = serde_json::from_str(raw).ok()?;
    let obj = parsed.as_object()?;
    let token = obj
        .get(AGENT_AUTO_REPLY_METADATA_KEY)
        .or_else(|| obj.get(AGENT_AUTO_REPLY_CAMEL_KEY))
        .and_then(serde_json::Value::as_str)?;
    AutoReplyMode::parse(token)
}

/// Resolve the effective `auto_reply` policy for an agent given its stored metadata and current
/// runtime transport (`"acp"` => headless ACP default `humans`, anything else => `off`).
pub fn resolve_agent_auto_reply(
    metadata_json: Option<&str>,
    transport: Option<&str>,
) -> AutoReplyMode {
    if let Some(explicit) = parse_agent_auto_reply(metadata_json) {
        return explicit;
    }
    AutoReplyMode::default_for_headless(matches!(transport, Some("acp")))
}

/// Strictly resolve the effective `auto_reply` policy for an agent, distinguishing a
/// legitimately absent optional field from corrupt or unreadable persisted policy metadata.
pub fn try_resolve_agent_auto_reply(
    metadata_json: Option<&str>,
    transport: Option<&str>,
) -> Result<AutoReplyMode, NexusError> {
    let default = || AutoReplyMode::default_for_headless(matches!(transport, Some("acp")));
    let Some(raw) = metadata_json.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(default());
    };
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .map_err(|error| NexusError::Invalid(format!("invalid agent metadata JSON: {error}")))?;
    if parsed.is_null() {
        return Ok(default());
    }
    let obj = parsed
        .as_object()
        .ok_or_else(|| NexusError::Invalid("agent metadata JSON must be an object".to_string()))?;
    let parse_field = |key: &str| -> Result<Option<AutoReplyMode>, NexusError> {
        let Some(value) = obj.get(key) else {
            return Ok(None);
        };
        if value.is_null() {
            return Ok(None);
        }
        let token = value.as_str().ok_or_else(|| {
            NexusError::Invalid(format!("{key} metadata must be a string (off|humans|all)"))
        })?;
        let mode = AutoReplyMode::parse(token)
            .ok_or_else(|| NexusError::Invalid(format!("invalid {key} policy value '{token}'")))?;
        Ok(Some(mode))
    };
    let snake = parse_field(AGENT_AUTO_REPLY_METADATA_KEY)?;
    let camel = parse_field(AGENT_AUTO_REPLY_CAMEL_KEY)?;
    match (snake, camel) {
        (Some(a), Some(b)) if a != b => Err(NexusError::Invalid(
            "conflicting auto_reply and autoReply agent metadata values".to_string(),
        )),
        (Some(mode), _) | (_, Some(mode)) => Ok(mode),
        (None, None) => Ok(default()),
    }
}

/// Return `true` when serialized message `metadata_json` marks an auto-reply (`auto_reply: true`
/// or `autoReply: true`).
pub fn message_metadata_is_auto_reply(metadata_json: Option<&str>) -> bool {
    let Some(raw) = metadata_json else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) else {
        return false;
    };
    parsed.as_object().is_some_and(|obj| {
        obj.get(MESSAGE_AUTO_REPLY_METADATA_KEY)
            .or_else(|| obj.get(MESSAGE_AUTO_REPLY_CAMEL_KEY))
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    })
}

/// Parse optional relay provenance (`metadata.relay = { source, thread, author }`) from
/// serialized message `metadata_json` (`T-1734`).
pub fn message_metadata_relay(
    metadata_json: Option<&str>,
) -> Option<nexus_contracts::MessageRelay> {
    let raw = metadata_json?;
    let parsed = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    let relay = parsed
        .as_object()?
        .get(MESSAGE_RELAY_METADATA_KEY)?
        .as_object()?;
    let source = relay.get("source")?.as_str()?.trim();
    let thread = relay.get("thread")?.as_str()?.trim();
    let author = relay.get("author")?.as_str()?.trim();
    if source.is_empty() || thread.is_empty() || author.is_empty() {
        return None;
    }
    Some(nexus_contracts::MessageRelay {
        source: source.to_string(),
        thread: thread.to_string(),
        author: author.to_string(),
    })
}

/// The `nexusAclAudit` value that results from appending `event` to the trail in `metadata`
/// (bounded to the newest [`AGENT_ACL_AUDIT_MAX_EVENTS`]).
pub fn agent_acl_audit_with_event(
    metadata: &serde_json::Value,
    event: serde_json::Value,
) -> serde_json::Value {
    let mut events = metadata
        .get(AGENT_ACL_AUDIT_METADATA_KEY)
        .and_then(|audit| audit.get("events"))
        .and_then(|events| events.as_array())
        .cloned()
        .unwrap_or_default();
    events.push(event.clone());
    if events.len() > AGENT_ACL_AUDIT_MAX_EVENTS {
        events = events.split_off(events.len() - AGENT_ACL_AUDIT_MAX_EVENTS);
    }
    serde_json::json!({
        "last": event,
        "events": events,
    })
}

/// Who requested an external (`metadata.set`) agent-metadata write. The protected keys are
/// checked against this inside the write transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentMetadataWriter {
    /// Operator authority: a local human operator (local, human, Admin tier) or, since T-1296, a
    /// privileged agent (local admin-tier agent with its own credential). Gates `role`.
    pub operator: bool,
    /// T-1296: true only for the local human operator. Gates `default_mode`: removing approvals
    /// (skip-all) is the human's oversight, kept from privileged agents like tier grants.
    pub human_operator: bool,
    /// Display name of the caller, recorded in the role-change audit event.
    pub actor: String,
    /// Stable caller identity (`agent:<id>`, `principal:<id>` or `session:<id>`).
    pub actor_id: String,
    /// Project label of the caller.
    pub actor_project: String,
    /// Audit timestamp (epoch milliseconds).
    pub at: i64,
}

/// Apply an RFC 7396 JSON Merge Patch to `target` in place.
///
/// Object patches merge recursively (with `null` values deleting keys); non-object patches replace
/// `target` wholesale.
pub fn json_merge_patch(target: &mut serde_json::Value, patch: &serde_json::Value) {
    match patch {
        serde_json::Value::Object(patch_map) => {
            if !target.is_object() {
                *target = serde_json::Value::Object(serde_json::Map::new());
            }
            let target_map = target.as_object_mut().expect("target coerced to object");
            for (key, value) in patch_map {
                if value.is_null() {
                    target_map.remove(key);
                } else if let Some(existing) = target_map.get_mut(key) {
                    json_merge_patch(existing, value);
                } else {
                    let mut inserted = serde_json::Value::Null;
                    json_merge_patch(&mut inserted, value);
                    target_map.insert(key.clone(), inserted);
                }
            }
        }
        other => {
            *target = other.clone();
        }
    }
}

/// Explicit thread selector so callers preserve whether they addressed a thread by stable id,
/// by public name, or via an untyped legacy string (which refuses ambiguous collisions).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadSelector<'a> {
    Id(&'a str),
    Name(&'a str),
    IdOrName(&'a str),
}

/// Repository for reading, merging, and replacing core entity metadata.
pub struct Metadata<'a> {
    store: &'a Store,
}

impl<'a> Metadata<'a> {
    /// Bind a repo to the shared store connection.
    pub fn new(store: &'a Store) -> Self {
        Self { store }
    }

    /// Fetch the current metadata bag. Missing/NULL metadata reads as `{}`.
    pub async fn get(
        &self,
        _project: &str,
        entity: MetadataEntity,
        id: &str,
    ) -> Result<EntityMetadataRow, NexusError> {
        if entity == MetadataEntity::Agent {
            let Some((agent_id, raw, revision)) = self.select_agent_metadata(id).await? else {
                return Err(NexusError::NotFound(format!("agent:{id}")));
            };
            let metadata = match raw {
                Some(raw) => serde_json::from_str(&raw).map_err(store_msg)?,
                None => serde_json::json!({}),
            };
            return Ok(EntityMetadataRow {
                entity,
                id: id.to_string(),
                agent_id: Some(agent_id),
                metadata,
                revision,
            });
        }
        let Some(raw) = self.select_metadata(entity, id).await? else {
            return Err(NexusError::NotFound(format!("{}:{id}", entity.token())));
        };
        let metadata = match raw {
            Some(raw) => serde_json::from_str(&raw).map_err(store_msg)?,
            None => serde_json::json!({}),
        };
        Ok(EntityMetadataRow {
            entity,
            id: id.to_string(),
            agent_id: None,
            metadata,
            revision: 0,
        })
    }

    /// Fetch the metadata bag for a thread addressed by an explicit [`ThreadSelector`].
    pub async fn get_thread_by_selector(
        &self,
        _project: &str,
        selector: ThreadSelector<'_>,
    ) -> Result<EntityMetadataRow, NexusError> {
        let raw_selector = match selector {
            ThreadSelector::Id(s) | ThreadSelector::Name(s) | ThreadSelector::IdOrName(s) => s,
        };
        let Some(thread_id) = self.resolve_thread_selector(selector).await? else {
            return Err(NexusError::NotFound(format!("thread:{raw_selector}")));
        };
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT metadata_json FROM threads WHERE thread_id = ?1",
                params![thread_id.as_str()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Err(NexusError::NotFound(format!("thread:{raw_selector}")));
        };
        let metadata = match get_opt_text(&row, 0)? {
            Some(raw) => serde_json::from_str(&raw).map_err(store_msg)?,
            None => serde_json::json!({}),
        };
        Ok(EntityMetadataRow {
            entity: MetadataEntity::Thread,
            id: raw_selector.to_string(),
            agent_id: None,
            metadata,
            revision: 0,
        })
    }

    /// Apply an RFC 7396 JSON Merge Patch with optional optimistic concurrency check.
    pub async fn merge_patch(
        &self,
        project: &str,
        entity: MetadataEntity,
        id: &str,
        patch: &serde_json::Value,
        expected_revision: Option<i64>,
    ) -> Result<EntityMetadataRow, NexusError> {
        if entity == MetadataEntity::Agent {
            return self
                .write_agent_metadata(id, patch, expected_revision, true, None)
                .await;
        }
        if expected_revision.is_some() {
            return Err(NexusError::Invalid(
                "expectedRevision is only supported for agent metadata".into(),
            ));
        }
        let current = self.get(project, entity, id).await?;
        let mut merged = current.metadata;
        json_merge_patch(&mut merged, patch);
        self.set(project, entity, id, &merged).await
    }

    /// Replace the metadata JSON bag for one globally stable entity.
    pub async fn set(
        &self,
        project: &str,
        entity: MetadataEntity,
        id: &str,
        metadata: &serde_json::Value,
    ) -> Result<EntityMetadataRow, NexusError> {
        if entity == MetadataEntity::Agent {
            return self
                .write_agent_metadata(id, metadata, None, false, None)
                .await;
        }
        let raw = serde_json::to_string(metadata).map_err(store_msg)?;
        let changed = match entity {
            MetadataEntity::Message => {
                self.store
                    .conn
                    .execute(
                        "UPDATE messages SET metadata_json = ?2 WHERE message_id = ?1",
                        params![id, raw],
                    )
                    .await
            }
            MetadataEntity::Session => {
                self.store
                    .conn
                    .execute(
                        "UPDATE sessions SET metadata_json = ?2 WHERE session_id = ?1",
                        params![id, raw],
                    )
                    .await
            }
            MetadataEntity::Thread => {
                return self
                    .set_thread_by_selector(project, ThreadSelector::IdOrName(id), metadata)
                    .await;
            }
            MetadataEntity::Agent => unreachable!("agent metadata handled atomically above"),
        }
        .map_err(store_err)?;
        if changed == 0 {
            return Err(NexusError::NotFound(format!("{}:{id}", entity.token())));
        }
        self.get(project, entity, id).await
    }

    /// Replace the metadata JSON bag for a thread addressed by an explicit [`ThreadSelector`].
    pub async fn set_thread_by_selector(
        &self,
        _project: &str,
        selector: ThreadSelector<'_>,
        metadata: &serde_json::Value,
    ) -> Result<EntityMetadataRow, NexusError> {
        let raw_selector = match selector {
            ThreadSelector::Id(s) | ThreadSelector::Name(s) | ThreadSelector::IdOrName(s) => s,
        };
        let Some(thread_id) = self.resolve_thread_selector(selector).await? else {
            return Err(NexusError::NotFound(format!("thread:{raw_selector}")));
        };
        let raw = serde_json::to_string(metadata).map_err(store_msg)?;
        let changed = self
            .store
            .conn
            .execute(
                "UPDATE threads SET metadata_json = ?2 WHERE thread_id = ?1",
                params![thread_id.as_str(), raw],
            )
            .await
            .map_err(store_err)?;
        if changed == 0 {
            return Err(NexusError::NotFound(format!("thread:{raw_selector}")));
        }
        let mut rows = self
            .store
            .conn
            .query(
                "SELECT metadata_json FROM threads WHERE thread_id = ?1",
                params![thread_id.as_str()],
            )
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Err(NexusError::NotFound(format!("thread:{thread_id}")));
        };
        let parsed = match get_opt_text(&row, 0)? {
            Some(text) => serde_json::from_str(&text).map_err(store_msg)?,
            None => serde_json::json!({}),
        };
        Ok(EntityMetadataRow {
            entity: MetadataEntity::Thread,
            id: raw_selector.to_string(),
            agent_id: None,
            metadata: parsed,
            revision: 0,
        })
    }

    /// Replace the metadata JSON bag for one durable agent with optional optimistic concurrency.
    pub async fn set_agent_with_expected_revision(
        &self,
        id: &str,
        metadata: &serde_json::Value,
        expected_revision: Option<i64>,
    ) -> Result<EntityMetadataRow, NexusError> {
        self.write_agent_metadata(id, metadata, expected_revision, false, None)
            .await
    }

    /// Persist `auto_reply` (`off` | `humans` | `all`) into one agent's metadata bag cleanly
    /// via merge patch (daemon/CLI internal configuration path).
    pub async fn set_agent_auto_reply(
        &self,
        id: &str,
        mode: AutoReplyMode,
    ) -> Result<EntityMetadataRow, NexusError> {
        self.merge_patch(
            "",
            MetadataEntity::Agent,
            id,
            &serde_json::json!({ AGENT_AUTO_REPLY_METADATA_KEY: mode.as_str() }),
            None,
        )
        .await
    }

    /// Persist `proxyEnabled` (`true` | `false`) into one agent's metadata bag cleanly via merge
    /// patch (daemon internal configuration path).
    pub async fn set_agent_proxy_enabled(
        &self,
        id: &str,
        enabled: bool,
    ) -> Result<EntityMetadataRow, NexusError> {
        self.merge_patch(
            "",
            MetadataEntity::Agent,
            id,
            &serde_json::json!({ AGENT_PROXY_ENABLED_METADATA_KEY: enabled }),
            None,
        )
        .await
    }

    /// Persist `proxyChoice` (`"legacy"` | `"generic"`) into one agent's metadata bag cleanly via
    /// merge patch (daemon internal configuration path).
    pub async fn set_agent_proxy_choice(
        &self,
        id: &str,
        choice: &str,
    ) -> Result<EntityMetadataRow, NexusError> {
        let Some(canonical) = normalize_proxy_choice_token(choice) else {
            return Err(NexusError::Invalid(format!(
                "invalid `{AGENT_PROXY_CHOICE_METADATA_KEY}` value {choice:?} (expected legacy|generic)"
            )));
        };
        self.merge_patch(
            "",
            MetadataEntity::Agent,
            id,
            &serde_json::json!({ AGENT_PROXY_CHOICE_METADATA_KEY: canonical }),
            None,
        )
        .await
    }

    /// Merge-patch (`replace == false`) or replace one durable agent's metadata on behalf of an
    /// external caller.
    ///
    /// Inside the same write transaction the resulting document is compared with the stored one:
    /// a change to [`AGENT_ACL_AUDIT_METADATA_KEY`] is always refused, and a change to
    /// [`AGENT_ROLE_METADATA_KEY`] (set, change, `null` deletion, or a replacement that drops or
    /// alters it) is refused unless `writer.operator`. Both refusals are
    /// [`NexusError::Forbidden`] and write nothing. An allowed role change appends a `role` event
    /// to the agent's ACL audit trail in the same revision.
    pub async fn write_agent_metadata_as(
        &self,
        id: &str,
        value: &serde_json::Value,
        expected_revision: Option<i64>,
        replace: bool,
        writer: &AgentMetadataWriter,
    ) -> Result<EntityMetadataRow, NexusError> {
        self.write_agent_metadata(id, value, expected_revision, !replace, Some(writer))
            .await
    }

    async fn write_agent_metadata(
        &self,
        id: &str,
        value: &serde_json::Value,
        expected_revision: Option<i64>,
        merge: bool,
        writer: Option<&AgentMetadataWriter>,
    ) -> Result<EntityMetadataRow, NexusError> {
        if !value.is_object() {
            return Err(NexusError::Invalid(
                "agent metadata must be a JSON object".into(),
            ));
        }
        if expected_revision.is_some_and(|exp| exp < 0) {
            return Err(NexusError::Invalid(
                "expectedRevision must be non-negative".into(),
            ));
        }
        let label = if merge {
            "agent.metadata.merge_patch"
        } else {
            "agent.metadata.set"
        };
        let txn = self.store.begin_identity_write_txn(label).await?;
        let result = async {
            let Some((agent_id, raw_opt, current_revision)) =
                resolve_agent_metadata_in_txn(&txn, id).await?
            else {
                return Err(NexusError::NotFound(format!("agent:{id}")));
            };
            if let Some(exp) = expected_revision {
                if exp != current_revision {
                    return Err(NexusError::PreconditionFailed {
                        message: format!(
                            "Agent metadata revision mismatch: expected {exp}, current {current_revision}"
                        ),
                        current_revision: Some(current_revision),
                    });
                }
            }
            let current = if merge || writer.is_some() {
                let parsed = match raw_opt {
                    Some(raw) => serde_json::from_str::<serde_json::Value>(&raw).map_err(store_msg)?,
                    None => serde_json::json!({}),
                };
                if parsed.is_object() {
                    parsed
                } else {
                    serde_json::json!({})
                }
            } else {
                serde_json::json!({})
            };
            let mut next_metadata = if merge {
                let mut merged = current.clone();
                json_merge_patch(&mut merged, value);
                // Treat `avatar` as a whole tagged value rather than recursively merging
                // `identicon` and `image` fields across RFC 7396 merge patches (T-1615).
                if let (Some(patch_obj), Some(merged_obj)) =
                    (value.as_object(), merged.as_object_mut())
                {
                    if let Some(incoming_avatar) = patch_obj.get(AGENT_AVATAR_METADATA_KEY) {
                        if incoming_avatar.is_null() {
                            merged_obj.remove(AGENT_AVATAR_METADATA_KEY);
                        } else {
                            merged_obj.insert(
                                AGENT_AVATAR_METADATA_KEY.to_string(),
                                incoming_avatar.clone(),
                            );
                        }
                    }
                }
                merged
            } else {
                value.clone()
            };
            normalize_and_validate_agent_auto_reply(&mut next_metadata)?;
            normalize_and_validate_agent_default_mode(&mut next_metadata)?;
            normalize_and_validate_agent_proxy_enabled(&mut next_metadata)?;
            normalize_and_validate_agent_proxy_choice(&mut next_metadata)?;
            normalize_and_validate_agent_avatar(&mut next_metadata)?;
            let next_revision = current_revision
                .checked_add(1)
                .ok_or_else(|| NexusError::Store("agent metadata revision exhausted".into()))?;
            if let Some(writer) = writer {
                guard_protected_agent_metadata(&current, &mut next_metadata, writer, next_revision)?;
            }
            let encoded = serde_json::to_string(&next_metadata).map_err(store_msg)?;
            let updated = txn
                .execute(
                    "UPDATE agents SET metadata_json = ?2, metadata_revision = ?3 \
                     WHERE agent_id = ?1 AND metadata_revision = ?4",
                    params![agent_id.clone(), encoded, next_revision, current_revision],
                )
                .await?;
            if updated != 1 {
                return Err(NexusError::Store(format!(
                    "agent metadata update affected {updated} rows for {agent_id}"
                )));
            }
            Ok(EntityMetadataRow {
                entity: MetadataEntity::Agent,
                id: id.to_string(),
                agent_id: Some(agent_id),
                metadata: next_metadata,
                revision: next_revision,
            })
        }
        .await;
        match result {
            Ok(row) => {
                txn.commit().await?;
                Ok(row)
            }
            Err(error) => {
                txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    /// Recursively merge one Gateway-owned hook result into a canonical message metadata bag.
    ///
    /// Message ids are globally unique transport identities, so this internal Gateway path does
    /// not use `project` as an authorization partition. Replaying the same invocation is safe:
    /// object/scalar patches are naturally idempotent and signed `executedBy` entries are keyed by
    /// their stable invocation id.
    pub async fn merge_message_hook_metadata(
        &self,
        id: &str,
        invocation_id: &str,
        patch: &serde_json::Value,
    ) -> Result<serde_json::Value, NexusError> {
        if invocation_id.trim().is_empty() {
            return Err(NexusError::Invalid(
                "hook metadata merge requires invocationId".into(),
            ));
        }
        if !patch.is_object() {
            return Err(NexusError::Invalid(
                "hook metadata merge requires an object metadata patch".into(),
            ));
        }

        let split_authority = self.store.has_split_authority();
        // Serialize split-authority hook metadata merges with `thread_history::drain_batch`
        // (outermost lock, acquired before `write_lock` / `identity_write_lock`) so a concurrent
        // outbox drain can never insert a pre-merge snapshot and retire the updated outbox row.
        let _history_guard = if split_authority {
            Some(self.store.history_drain_lock().lock_owned().await)
        } else {
            None
        };
        let txn = self.store.begin_write_txn("hook.metadata.merge").await?;
        let result: Result<Option<(serde_json::Value, String)>, NexusError> = async {
            let mut rows = txn
                .query(
                    "SELECT metadata_json FROM messages WHERE message_id = ?1 LIMIT 1",
                    params![id],
                )
                .await?;
            if let Some(row) = rows.next().await.map_err(store_err)? {
                let mut metadata = get_opt_text(&row, 0)?
                    .map(|raw| serde_json::from_str::<serde_json::Value>(&raw))
                    .transpose()
                    .map_err(store_msg)?
                    .unwrap_or_else(|| serde_json::json!({}));
                drop(rows);
                merge_hook_value(&mut metadata, patch, &mut Vec::new());
                let raw = serde_json::to_string(&metadata).map_err(store_msg)?;
                txn.execute(
                    "UPDATE messages SET metadata_json = ?2 WHERE message_id = ?1",
                    params![id, raw.as_str()],
                )
                .await?;
                if split_authority {
                    update_history_outbox_metadata(&txn, id, &raw).await?;
                }
                return Ok(Some((metadata, raw)));
            }
            drop(rows);

            if split_authority {
                let mut settled_rows = txn
                    .query(
                        "SELECT metadata_json FROM settled_message_hook_metadata \
                         WHERE message_id = ?1 LIMIT 1",
                        params![id],
                    )
                    .await?;
                if let Some(row) = settled_rows.next().await.map_err(store_err)? {
                    let mut metadata = get_opt_text(&row, 0)?
                        .map(|raw| serde_json::from_str::<serde_json::Value>(&raw))
                        .transpose()
                        .map_err(store_msg)?
                        .unwrap_or_else(|| serde_json::json!({}));
                    drop(settled_rows);
                    merge_hook_value(&mut metadata, patch, &mut Vec::new());
                    let raw = serde_json::to_string(&metadata).map_err(store_msg)?;
                    txn.execute(
                        "UPDATE settled_message_hook_metadata \
                         SET metadata_json = ?2, merged_at = ?3 \
                         WHERE message_id = ?1",
                        params![id, raw.as_str(), nexus_common::now()],
                    )
                    .await?;
                    update_history_outbox_metadata(&txn, id, &raw).await?;
                    return Ok(Some((metadata, raw)));
                }
                return Ok(None);
            }

            Err(NexusError::NotFound(format!("message:{id}")))
        }
        .await;
        let transport_updated = match result {
            Ok(updated) => {
                txn.commit().await?;
                updated
            }
            Err(error) => {
                txn.rollback(&error).await?;
                return Err(error);
            }
        };

        if !split_authority {
            return transport_updated
                .map(|(metadata, _)| metadata)
                .ok_or_else(|| NexusError::NotFound(format!("message:{id}")));
        }

        // Propagate merged hook metadata into durable `core_thread_messages` and
        // `core_non_thread_messages`. Also handles messages that have already aged out of
        // transport.db (`messages` / `settled_message_hook_metadata`) so durable readback stays
        // authoritative across every message kind.
        let id_txn = self
            .store
            .begin_identity_write_txn("hook.metadata.merge.history")
            .await?;
        let history_result: Result<serde_json::Value, NexusError> = async {
            if let Some((metadata, _raw)) = transport_updated {
                for table in ["core_thread_messages", "core_non_thread_messages"] {
                    let select_sql =
                        format!("SELECT metadata_json FROM {table} WHERE message_id = ?1 LIMIT 1");
                    let mut rows = id_txn.query(&select_sql, params![id]).await?;
                    if let Some(row) = rows.next().await.map_err(store_err)? {
                        let mut durable_meta = get_opt_text(&row, 0)?
                            .map(|raw| serde_json::from_str::<serde_json::Value>(&raw))
                            .transpose()
                            .map_err(store_msg)?
                            .unwrap_or_else(|| serde_json::json!({}));
                        drop(rows);
                        merge_hook_value(&mut durable_meta, &metadata, &mut Vec::new());
                        let merged_raw =
                            serde_json::to_string(&durable_meta).map_err(store_msg)?;
                        let update_sql =
                            format!("UPDATE {table} SET metadata_json = ?2 WHERE message_id = ?1");
                        id_txn
                            .execute(&update_sql, params![id, merged_raw.as_str()])
                            .await?;
                        break;
                    }
                }
                return Ok(metadata);
            }
            for table in ["core_thread_messages", "core_non_thread_messages"] {
                let select_sql =
                    format!("SELECT metadata_json FROM {table} WHERE message_id = ?1 LIMIT 1");
                let mut rows = id_txn.query(&select_sql, params![id]).await?;
                if let Some(row) = rows.next().await.map_err(store_err)? {
                    let mut metadata = get_opt_text(&row, 0)?
                        .map(|raw| serde_json::from_str::<serde_json::Value>(&raw))
                        .transpose()
                        .map_err(store_msg)?
                        .unwrap_or_else(|| serde_json::json!({}));
                    drop(rows);
                    merge_hook_value(&mut metadata, patch, &mut Vec::new());
                    let raw = serde_json::to_string(&metadata).map_err(store_msg)?;
                    let update_sql =
                        format!("UPDATE {table} SET metadata_json = ?2 WHERE message_id = ?1");
                    id_txn
                        .execute(&update_sql, params![id, raw.as_str()])
                        .await?;
                    return Ok(metadata);
                }
            }
            Err(NexusError::NotFound(format!("message:{id}")))
        }
        .await;
        match history_result {
            Ok(metadata) => {
                id_txn.commit().await?;
                Ok(metadata)
            }
            Err(error) => {
                id_txn.rollback(&error).await?;
                Err(error)
            }
        }
    }

    async fn select_agent_metadata(
        &self,
        id: &str,
    ) -> Result<Option<(String, Option<String>, i64)>, NexusError> {
        let conn = self.store.identity_conn();
        let mut rows = conn
            .query(
                "SELECT agent_id, metadata_json, metadata_revision FROM agents WHERE agent_id = ?1 LIMIT 1",
                params![id],
            )
            .await
            .map_err(store_err)?;
        if let Some(row) = rows.next().await.map_err(store_err)? {
            return Ok(Some((
                get_text(&row, 0)?,
                get_opt_text(&row, 1)?,
                get_opt_int(&row, 2)?.unwrap_or(0),
            )));
        }
        drop(rows);
        let mut by_name = conn
            .query(
                "SELECT agent_id, metadata_json, metadata_revision FROM agents WHERE name = ?1 ORDER BY created_at",
                params![id],
            )
            .await
            .map_err(store_err)?;
        let mut matches = Vec::new();
        while let Some(row) = by_name.next().await.map_err(store_err)? {
            matches.push((
                get_text(&row, 0)?,
                get_opt_text(&row, 1)?,
                get_opt_int(&row, 2)?.unwrap_or(0),
            ));
        }
        match matches.len() {
            0 => Ok(None),
            1 => Ok(Some(matches.remove(0))),
            count => Err(NexusError::Ambiguous(format!(
                "agent name {id:?} matches {count} identities; address it by stable agent id"
            ))),
        }
    }

    pub async fn resolve_thread_selector(
        &self,
        selector: ThreadSelector<'_>,
    ) -> Result<Option<String>, NexusError> {
        match selector {
            ThreadSelector::Id(id) => {
                let mut by_id = self
                    .store
                    .conn
                    .query(
                        "SELECT thread_id FROM threads WHERE thread_id = ?1 LIMIT 1",
                        params![id],
                    )
                    .await
                    .map_err(store_err)?;
                match by_id.next().await.map_err(store_err)? {
                    Some(row) => Ok(Some(get_text(&row, 0)?)),
                    None => Ok(None),
                }
            }
            ThreadSelector::Name(name) => {
                let mut by_name = self
                    .store
                    .conn
                    .query(
                        "SELECT thread_id FROM threads WHERE name = ?1 LIMIT 2",
                        params![name],
                    )
                    .await
                    .map_err(store_err)?;
                let Some(first) = by_name.next().await.map_err(store_err)? else {
                    return Ok(None);
                };
                let first_id = get_text(&first, 0)?;
                if by_name.next().await.map_err(store_err)?.is_some() {
                    return Err(NexusError::Ambiguous(format!(
                        "thread name {name:?} matches multiple threads; address it by stable thread id"
                    )));
                }
                Ok(Some(first_id))
            }
            ThreadSelector::IdOrName(raw) => {
                let mut matched_ids: Vec<String> = Vec::new();
                let mut by_id = self
                    .store
                    .conn
                    .query(
                        "SELECT thread_id FROM threads WHERE thread_id = ?1 LIMIT 1",
                        params![raw],
                    )
                    .await
                    .map_err(store_err)?;
                if let Some(row) = by_id.next().await.map_err(store_err)? {
                    matched_ids.push(get_text(&row, 0)?);
                }
                drop(by_id);

                let mut by_name = self
                    .store
                    .conn
                    .query(
                        "SELECT thread_id FROM threads WHERE name = ?1 LIMIT 2",
                        params![raw],
                    )
                    .await
                    .map_err(store_err)?;
                while let Some(row) = by_name.next().await.map_err(store_err)? {
                    let tid = get_text(&row, 0)?;
                    if !matched_ids.contains(&tid) {
                        matched_ids.push(tid);
                    }
                }
                match matched_ids.len() {
                    0 => Ok(None),
                    1 => Ok(Some(matched_ids.remove(0))),
                    _ => Err(NexusError::Ambiguous(format!(
                        "thread selector {raw:?} is ambiguous; pass threadId or name explicitly"
                    ))),
                }
            }
        }
    }

    async fn resolve_thread_id(&self, id: &str) -> Result<Option<String>, NexusError> {
        self.resolve_thread_selector(ThreadSelector::IdOrName(id))
            .await
    }

    async fn select_metadata(
        &self,
        entity: MetadataEntity,
        id: &str,
    ) -> Result<Option<Option<String>>, NexusError> {
        if entity == MetadataEntity::Thread {
            let Some(thread_id) = self.resolve_thread_id(id).await? else {
                return Ok(None);
            };
            let mut rows = self
                .store
                .conn
                .query(
                    "SELECT metadata_json FROM threads WHERE thread_id = ?1",
                    params![thread_id],
                )
                .await
                .map_err(store_err)?;
            let Some(row) = rows.next().await.map_err(store_err)? else {
                return Ok(None);
            };
            return Ok(Some(get_opt_text(&row, 0)?));
        }
        let sql = match entity {
            MetadataEntity::Message => {
                "SELECT message_id, metadata_json FROM messages WHERE message_id = ?1"
            }
            MetadataEntity::Session => {
                "SELECT session_id, metadata_json FROM sessions WHERE session_id = ?1"
            }
            MetadataEntity::Thread => unreachable!("thread metadata resolved by thread_id above"),
            MetadataEntity::Agent => unreachable!("agent metadata uses select_agent_metadata"),
        };
        let mut rows = self
            .store
            .conn
            .query(sql, params![id])
            .await
            .map_err(store_err)?;
        let Some(row) = rows.next().await.map_err(store_err)? else {
            return Ok(None);
        };
        let _ = get_text(&row, 0)?;
        Ok(Some(get_opt_text(&row, 1)?))
    }
}

fn normalize_and_validate_agent_auto_reply(
    metadata: &mut serde_json::Value,
) -> Result<(), NexusError> {
    let Some(map) = metadata.as_object_mut() else {
        return Ok(());
    };
    if let Some(camel_val) = map.remove(AGENT_AUTO_REPLY_CAMEL_KEY) {
        if !camel_val.is_null() && !map.contains_key(AGENT_AUTO_REPLY_METADATA_KEY) {
            map.insert(AGENT_AUTO_REPLY_METADATA_KEY.to_string(), camel_val);
        }
    }
    let Some(raw) = map.get(AGENT_AUTO_REPLY_METADATA_KEY) else {
        return Ok(());
    };
    if raw.is_null() {
        map.remove(AGENT_AUTO_REPLY_METADATA_KEY);
        return Ok(());
    }
    let Some(token) = raw.as_str() else {
        return Err(NexusError::Invalid(format!(
            "agent metadata `{AGENT_AUTO_REPLY_METADATA_KEY}` must be one of off, humans, all"
        )));
    };
    let Some(mode) = AutoReplyMode::parse(token) else {
        return Err(NexusError::Invalid(format!(
            "invalid `{AGENT_AUTO_REPLY_METADATA_KEY}` value {token:?} (expected off|humans|all)"
        )));
    };
    map.insert(
        AGENT_AUTO_REPLY_METADATA_KEY.to_string(),
        serde_json::Value::String(mode.as_str().to_string()),
    );
    Ok(())
}

fn normalize_and_validate_agent_default_mode(
    metadata: &mut serde_json::Value,
) -> Result<(), NexusError> {
    let Some(map) = metadata.as_object_mut() else {
        return Ok(());
    };
    if let Some(camel_val) = map.remove(AGENT_DEFAULT_MODE_CAMEL_KEY) {
        if !camel_val.is_null() && !map.contains_key(AGENT_DEFAULT_MODE_METADATA_KEY) {
            map.insert(AGENT_DEFAULT_MODE_METADATA_KEY.to_string(), camel_val);
        }
    }
    let Some(raw) = map.get(AGENT_DEFAULT_MODE_METADATA_KEY) else {
        return Ok(());
    };
    if raw.is_null() {
        map.remove(AGENT_DEFAULT_MODE_METADATA_KEY);
        return Ok(());
    }
    let Some(mode) = raw.as_str().and_then(ApprovalMode::parse) else {
        return Err(NexusError::Invalid(format!(
            "invalid `{AGENT_DEFAULT_MODE_METADATA_KEY}` value {raw} \
             (expected auto|accept-edits|ask|skip-all)"
        )));
    };
    map.insert(
        AGENT_DEFAULT_MODE_METADATA_KEY.to_string(),
        serde_json::Value::String(mode.as_str().to_string()),
    );
    Ok(())
}

fn normalize_and_validate_agent_proxy_enabled(
    metadata: &mut serde_json::Value,
) -> Result<(), NexusError> {
    let Some(map) = metadata.as_object_mut() else {
        return Ok(());
    };
    let camel = map.remove(AGENT_PROXY_ENABLED_METADATA_KEY);
    let snake = map.remove(AGENT_PROXY_ENABLED_SNAKE_KEY);
    let parse_bool_field =
        |key: &str, val: Option<serde_json::Value>| -> Result<Option<bool>, NexusError> {
            let Some(v) = val else {
                return Ok(None);
            };
            if v.is_null() {
                return Ok(None);
            }
            v.as_bool().map(Some).ok_or_else(|| {
                NexusError::Invalid(format!(
                    "invalid `{key}` value {v} (expected boolean true|false)"
                ))
            })
        };
    let c = parse_bool_field(AGENT_PROXY_ENABLED_METADATA_KEY, camel)?;
    let s = parse_bool_field(AGENT_PROXY_ENABLED_SNAKE_KEY, snake)?;
    match (c, s) {
        (Some(a), Some(b)) if a != b => Err(NexusError::Invalid(format!(
            "conflicting `{AGENT_PROXY_ENABLED_METADATA_KEY}` and `{AGENT_PROXY_ENABLED_SNAKE_KEY}` values"
        ))),
        (Some(enabled), _) | (_, Some(enabled)) => {
            map.insert(
                AGENT_PROXY_ENABLED_METADATA_KEY.to_string(),
                serde_json::Value::Bool(enabled),
            );
            Ok(())
        }
        (None, None) => Ok(()),
    }
}

fn normalize_and_validate_agent_proxy_choice(
    metadata: &mut serde_json::Value,
) -> Result<(), NexusError> {
    let Some(map) = metadata.as_object_mut() else {
        return Ok(());
    };
    let camel = map.remove(AGENT_PROXY_CHOICE_METADATA_KEY);
    let snake = map.remove(AGENT_PROXY_CHOICE_SNAKE_KEY);
    let parse_choice_field =
        |key: &str, val: Option<serde_json::Value>| -> Result<Option<&'static str>, NexusError> {
            match val {
                None | Some(serde_json::Value::Null) => Ok(None),
                Some(serde_json::Value::String(raw)) => normalize_proxy_choice_token(&raw)
                    .map(Some)
                    .ok_or_else(|| {
                        NexusError::Invalid(format!(
                            "invalid `{key}` value {raw:?} (expected legacy|generic)"
                        ))
                    }),
                Some(_) => Err(NexusError::Invalid(format!(
                    "agent metadata `{key}` must be 'legacy' or 'generic'"
                ))),
            }
        };
    let c = parse_choice_field(AGENT_PROXY_CHOICE_METADATA_KEY, camel)?;
    let s = parse_choice_field(AGENT_PROXY_CHOICE_SNAKE_KEY, snake)?;
    match (c, s) {
        (Some(a), Some(b)) if a != b => Err(NexusError::Invalid(format!(
            "conflicting `{AGENT_PROXY_CHOICE_METADATA_KEY}` and `{AGENT_PROXY_CHOICE_SNAKE_KEY}` values"
        ))),
        (Some(choice), _) | (_, Some(choice)) => {
            map.insert(
                AGENT_PROXY_CHOICE_METADATA_KEY.to_string(),
                serde_json::Value::String(choice.to_string()),
            );
            Ok(())
        }
        (None, None) => Ok(()),
    }
}

fn image_magic_matches_mime(mime: &str, bytes: &[u8]) -> bool {
    match mime {
        "image/png" => bytes.starts_with(&[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]),
        "image/jpeg" => bytes.starts_with(&[0xFF, 0xD8, 0xFF]),
        "image/webp" => bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        _ => false,
    }
}

fn normalize_and_validate_agent_avatar(
    metadata: &mut serde_json::Value,
) -> Result<(), NexusError> {
    let Some(map) = metadata.as_object_mut() else {
        return Ok(());
    };
    let Some(raw) = map.get(AGENT_AVATAR_METADATA_KEY) else {
        return Ok(());
    };
    if raw.is_null() {
        map.remove(AGENT_AVATAR_METADATA_KEY);
        return Ok(());
    }
    let Some(obj) = raw.as_object() else {
        return Err(NexusError::Invalid(format!(
            "agent metadata `{AGENT_AVATAR_METADATA_KEY}` must be an object or null"
        )));
    };
    let Some(kind) = obj.get("kind").and_then(serde_json::Value::as_str) else {
        return Err(NexusError::Invalid(format!(
            "agent metadata `{AGENT_AVATAR_METADATA_KEY}.kind` must be 'identicon' or 'image'"
        )));
    };

    let normalized = match kind {
        "identicon" => {
            for key in obj.keys() {
                if !matches!(key.as_str(), "kind" | "seed" | "palette") {
                    return Err(NexusError::Invalid(format!(
                        "unexpected key `{key}` in `{AGENT_AVATAR_METADATA_KEY}` identicon"
                    )));
                }
            }
            let Some(seed_raw) = obj.get("seed").and_then(serde_json::Value::as_str) else {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.seed` must be a non-empty string"
                )));
            };
            let seed = seed_raw.trim();
            if seed.is_empty()
                || seed.chars().count() > AGENT_AVATAR_MAX_SEED_CHARS
                || seed.chars().any(|c| c.is_control())
            {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.seed` must be 1..={AGENT_AVATAR_MAX_SEED_CHARS} printable characters"
                )));
            }
            let mut clean = serde_json::Map::new();
            clean.insert(
                "kind".to_string(),
                serde_json::Value::String("identicon".to_string()),
            );
            clean.insert(
                "seed".to_string(),
                serde_json::Value::String(seed.to_string()),
            );
            if let Some(palette_val) = obj.get("palette") {
                if !palette_val.is_null() {
                    let Some(palette_raw) = palette_val.as_str() else {
                        return Err(NexusError::Invalid(format!(
                            "`{AGENT_AVATAR_METADATA_KEY}.palette` must be a string"
                        )));
                    };
                    let palette = palette_raw.trim().to_ascii_lowercase();
                    if palette.is_empty()
                        || palette.len() > 32
                        || !palette
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
                    {
                        return Err(NexusError::Invalid(format!(
                            "`{AGENT_AVATAR_METADATA_KEY}.palette` must match [a-z0-9_-]{{1,32}}"
                        )));
                    }
                    clean.insert(
                        "palette".to_string(),
                        serde_json::Value::String(palette),
                    );
                }
            }
            serde_json::Value::Object(clean)
        }
        "image" => {
            for key in obj.keys() {
                if !matches!(key.as_str(), "kind" | "mime" | "data") {
                    return Err(NexusError::Invalid(format!(
                        "unexpected key `{key}` in `{AGENT_AVATAR_METADATA_KEY}` image"
                    )));
                }
            }
            let Some(mime_raw) = obj.get("mime").and_then(serde_json::Value::as_str) else {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.mime` must be image/png, image/jpeg, or image/webp"
                )));
            };
            let mime = mime_raw.trim().to_ascii_lowercase();
            if !matches!(mime.as_str(), "image/png" | "image/jpeg" | "image/webp") {
                return Err(NexusError::Invalid(format!(
                    "unsupported `{AGENT_AVATAR_METADATA_KEY}.mime` {mime_raw:?} (expected image/png, image/jpeg, or image/webp)"
                )));
            }
            let Some(data_raw) = obj.get("data").and_then(serde_json::Value::as_str) else {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.data` must be a base64 string"
                )));
            };
            let data = data_raw.trim();
            // Reject obviously oversized strings before allocating a decode buffer.
            let max_b64_len = (AGENT_AVATAR_MAX_IMAGE_BYTES / 3 + 2) * 4;
            if data.is_empty() || data.len() > max_b64_len {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.data` exceeds maximum image size of {AGENT_AVATAR_MAX_IMAGE_BYTES} bytes"
                )));
            }
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(data)
                .map_err(|_| {
                    NexusError::Invalid(format!(
                        "`{AGENT_AVATAR_METADATA_KEY}.data` must be valid base64"
                    ))
                })?;
            if decoded.is_empty() || decoded.len() > AGENT_AVATAR_MAX_IMAGE_BYTES {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.data` decoded size must be 1..={AGENT_AVATAR_MAX_IMAGE_BYTES} bytes"
                )));
            }
            if !image_magic_matches_mime(&mime, &decoded) {
                return Err(NexusError::Invalid(format!(
                    "`{AGENT_AVATAR_METADATA_KEY}.data` magic bytes do not match declared mime {mime}"
                )));
            }
            let mut clean = serde_json::Map::new();
            clean.insert(
                "kind".to_string(),
                serde_json::Value::String("image".to_string()),
            );
            clean.insert("mime".to_string(), serde_json::Value::String(mime));
            clean.insert(
                "data".to_string(),
                serde_json::Value::String(data.to_string()),
            );
            serde_json::Value::Object(clean)
        }
        other => {
            return Err(NexusError::Invalid(format!(
                "invalid `{AGENT_AVATAR_METADATA_KEY}.kind` {other:?} (expected identicon|image)"
            )));
        }
    };

    map.insert(AGENT_AVATAR_METADATA_KEY.to_string(), normalized);
    Ok(())
}

/// Compare the protected agent-metadata keys before and after an external write (see
/// [`Metadata::write_agent_metadata_as`]). Runs inside the write transaction, so the comparison
/// and the write see the same stored document.
fn guard_protected_agent_metadata(
    current: &serde_json::Value,
    next: &mut serde_json::Value,
    writer: &AgentMetadataWriter,
    next_revision: i64,
) -> Result<(), NexusError> {
    if next.get(AGENT_ACL_AUDIT_METADATA_KEY) != current.get(AGENT_ACL_AUDIT_METADATA_KEY) {
        return Err(NexusError::Forbidden(format!(
            "agent metadata key `{AGENT_ACL_AUDIT_METADATA_KEY}` is daemon-owned and cannot be \
             written or removed through metadata.set"
        )));
    }
    if next.get(AGENT_SYSTEM_IDENTITY_METADATA_KEY)
        != current.get(AGENT_SYSTEM_IDENTITY_METADATA_KEY)
    {
        return Err(NexusError::Forbidden(format!(
            "agent metadata key `{AGENT_SYSTEM_IDENTITY_METADATA_KEY}` is daemon-owned and cannot \
             be written or removed through metadata.set"
        )));
    }
    // Operator-only keys: an agent's role, and its default approval mode (skip-all escalates).
    for (key, what, allowed) in [
        (AGENT_ROLE_METADATA_KEY, "role", writer.operator),
        (
            AGENT_DEFAULT_MODE_METADATA_KEY,
            "default approval mode",
            writer.human_operator,
        ),
        (
            AGENT_AUTO_APPROVE_PERMISSIONS_METADATA_KEY,
            "auto-approve permissions",
            writer.human_operator,
        ),
        (
            AGENT_AUTO_APPROVE_PERMISSIONS_SNAKE_KEY,
            "auto-approve permissions",
            writer.human_operator,
        ),
        (
            AGENT_PROXY_ENABLED_METADATA_KEY,
            "proxy routing setting",
            writer.human_operator,
        ),
        (
            AGENT_PROXY_ENABLED_SNAKE_KEY,
            "proxy routing setting",
            writer.human_operator,
        ),
        (
            AGENT_PROXY_CHOICE_METADATA_KEY,
            "proxy package selection",
            writer.human_operator,
        ),
        (
            AGENT_PROXY_CHOICE_SNAKE_KEY,
            "proxy package selection",
            writer.human_operator,
        ),
    ] {
        guard_operator_only_agent_key(current, next, writer, allowed, next_revision, key, what)?;
    }
    Ok(())
}

fn guard_operator_only_agent_key(
    current: &serde_json::Value,
    next: &mut serde_json::Value,
    writer: &AgentMetadataWriter,
    allowed: bool,
    next_revision: i64,
    key: &str,
    what: &str,
) -> Result<(), NexusError> {
    let before = current.get(key).cloned();
    let after = next.get(key).cloned();
    if before == after {
        return Ok(());
    }
    if !allowed {
        return Err(NexusError::Forbidden(format!(
            "agent metadata key `{key}` is operator-only: only a local operator can set, change \
             or clear an agent's {what}"
        )));
    }
    let event = serde_json::json!({
        "op": key,
        "kind": key,
        "from": before.unwrap_or(serde_json::Value::Null),
        "to": after.unwrap_or(serde_json::Value::Null),
        "actor": writer.actor,
        "actorId": writer.actor_id,
        "actorProject": writer.actor_project,
        "at": writer.at,
        "revision": next_revision,
    });
    let audit = agent_acl_audit_with_event(next, event);
    let mut patch = serde_json::Map::new();
    patch.insert(AGENT_ACL_AUDIT_METADATA_KEY.to_string(), audit);
    json_merge_patch(next, &serde_json::Value::Object(patch));
    Ok(())
}

async fn resolve_agent_metadata_in_txn(
    txn: &crate::state::WriteTxn,
    id: &str,
) -> Result<Option<(String, Option<String>, i64)>, NexusError> {
    {
        let mut rows = txn
            .query(
                "SELECT agent_id, metadata_json, metadata_revision FROM agents WHERE agent_id = ?1 LIMIT 1",
                params![id],
            )
            .await?;
        if let Some(row) = rows.next().await.map_err(store_err)? {
            return Ok(Some((
                get_text(&row, 0)?,
                get_opt_text(&row, 1)?,
                get_opt_int(&row, 2)?.unwrap_or(0),
            )));
        }
    }
    let mut by_name = txn
        .query(
            "SELECT agent_id, metadata_json, metadata_revision FROM agents WHERE name = ?1 ORDER BY created_at",
            params![id],
        )
        .await?;
    let mut matches = Vec::new();
    while let Some(row) = by_name.next().await.map_err(store_err)? {
        matches.push((
            get_text(&row, 0)?,
            get_opt_text(&row, 1)?,
            get_opt_int(&row, 2)?.unwrap_or(0),
        ));
    }
    match matches.len() {
        0 => Ok(None),
        1 => Ok(Some(matches.remove(0))),
        count => Err(NexusError::Ambiguous(format!(
            "agent name {id:?} matches {count} identities; address it by stable agent id"
        ))),
    }
}

pub(crate) fn merge_hook_value(
    base: &mut serde_json::Value,
    patch: &serde_json::Value,
    path: &mut Vec<String>,
) {
    if path == &["_nexus", "hooks", "executedBy"] {
        if let (Some(current), Some(incoming)) = (base.as_array_mut(), patch.as_array()) {
            for entry in incoming {
                let invocation_id = entry
                    .get("invocationId")
                    .and_then(serde_json::Value::as_str);
                let duplicate = invocation_id.is_some_and(|id| {
                    current.iter().any(|existing| {
                        existing
                            .get("invocationId")
                            .and_then(serde_json::Value::as_str)
                            == Some(id)
                    })
                });
                if !duplicate {
                    current.push(entry.clone());
                }
            }
            return;
        }
    }
    if let (Some(base), Some(patch)) = (base.as_object_mut(), patch.as_object()) {
        for (key, value) in patch {
            path.push(key.clone());
            match base.get_mut(key) {
                Some(current) => merge_hook_value(current, value, path),
                None => {
                    base.insert(key.clone(), value.clone());
                }
            }
            path.pop();
        }
        return;
    }
    *base = patch.clone();
}

async fn update_history_outbox_metadata(
    txn: &crate::state::WriteTxn,
    message_id: &str,
    raw_metadata: &str,
) -> Result<(), NexusError> {
    let mut outbox_rows = txn
        .query(
            "SELECT seq, payload FROM history_outbox WHERE message_id = ?1 AND payload IS NOT NULL",
            params![message_id],
        )
        .await?;
    let mut updates = Vec::new();
    while let Some(row) = outbox_rows.next().await.map_err(store_err)? {
        let seq = row.get::<i64>(0).map_err(store_err)?;
        let Some(payload) = get_opt_text(&row, 1)? else {
            continue;
        };
        let mut values: [serde_json::Value; 17] = serde_json::from_str(&payload)
            .map_err(|_| NexusError::Store("invalid thread outbox".into()))?;
        values[12] = serde_json::Value::String(raw_metadata.to_string());
        let updated_payload = serde_json::to_string(&values).map_err(store_msg)?;
        updates.push((seq, updated_payload));
    }
    drop(outbox_rows);
    for (seq, updated_payload) in updates {
        txn.execute(
            "UPDATE history_outbox SET payload = ?2 WHERE seq = ?1",
            params![seq, updated_payload.as_str()],
        )
        .await?;
    }
    Ok(())
}
