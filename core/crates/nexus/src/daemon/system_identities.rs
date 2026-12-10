//! T-898 slice 1: system identities for SDK programs.
//!
//! A system identity is the durable identity of a program (script, subscription, service, hook)
//! that a local user created through the SDK. It reuses existing rows rather than a parallel
//! table:
//!
//! - **Identity**: an `agents` row owned by the local operator (`owner_session_id =
//!   local-operator`, the same owner model as `agent:transferOwner`), tier `agent` (never admin),
//!   metadata `role = system`. Its stable key is `(owner, name)`; agent names are globally unique,
//!   so the name addresses it directly.
//! - **Record**: the daemon-owned agent-metadata key [`AGENT_SYSTEM_IDENTITY_METADATA_KEY`]
//!   carries state (`active` | `revoked`), the current fingerprint (path + sha256, never part of
//!   the key) and a bounded activity ledger. External `metadata.set` cannot write it.
//! - **Credential**: an `agent_credentials` runtime credential, hashed, minted for the identity
//!   itself. Its scopes are the identity's OWN permission set. In slice 1 that set is every
//!   permission (`*`) capped by the owner's authority, plus `runtime:register`; there are no
//!   per-scope grants. The owner's token is never stored, forwarded or presented: the program
//!   registers as kind `app` with this credential and every later request is authorized as that
//!   registered session (tier `agent`), not as the owner.
//!
//! The only control is revoke/restore of the whole identity. A revoked identity keeps its row and
//! ledger, loses all credentials, and is never recreated by `ensure`; only restore brings it back.

use std::path::Path;
use std::sync::OnceLock;

use nexus_common::{hash_runtime_credential, now, NexusError};
use nexus_contracts::{codes, ContractError, SessionId};
use nexus_store::repos::{
    agent_metadata_is_system_identity, AgentCredentials, AgentOwner, Agents, Metadata,
    MetadataEntity, NewAgent, NewAgentCredential, Sessions, AGENT_ROLE_METADATA_KEY,
    AGENT_SYSTEM_IDENTITY_METADATA_KEY, AGENT_SYSTEM_ROLE,
};
use nexus_store::types::AgentRow;
use nexus_store::Store;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::local_operator::{
    display_name as local_operator_display_name, LOCAL_OPERATOR_SESSION_ID,
};

/// Daemon IPC methods served by this module (operator proof is checked by the caller).
pub(crate) const METHOD_PREFIX: &str = "local.system.";

/// The identity's own permission set in slice 1: every permission, capped by the owner's
/// authority (`*`), plus the registration scope the identity service checks.
pub(crate) const SYSTEM_IDENTITY_SCOPES: [&str; 2] = ["runtime:register", "*"];

const MAX_NAME_CHARS: usize = 128;
const MAX_PATH_BYTES: usize = 4096;
/// Most recent activity entries kept per identity.
pub(crate) const ACTIVITY_CAP: usize = 50;
const STATE_ACTIVE: &str = "active";
const STATE_REVOKED: &str = "revoked";

/// Serializes registry mutations so ensure/revoke/restore read-modify-write the record atomically
/// with respect to each other.
fn registry_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Fingerprint {
    path: String,
    sha256: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EnsureParams {
    name: String,
    fingerprint: Fingerprint,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NameParams {
    name: String,
}

/// The daemon-owned record stored under [`AGENT_SYSTEM_IDENTITY_METADATA_KEY`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SystemRecord {
    /// Stable owner key (the local operator marker, never a display name).
    owner: String,
    /// Owner display name at creation (presentation only).
    owner_name: String,
    name: String,
    state: String,
    fingerprint: Fingerprint,
    #[serde(default)]
    activity: Vec<Value>,
}

impl SystemRecord {
    fn record(&mut self, event: &str, extra: Value) {
        let mut entry = json!({"event": event, "at": now()});
        if let (Some(entry), Some(extra)) = (entry.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                entry.insert(key.clone(), value.clone());
            }
        }
        self.activity.push(entry);
        if self.activity.len() > ACTIVITY_CAP {
            let excess = self.activity.len() - ACTIVITY_CAP;
            self.activity.drain(..excess);
        }
    }

    fn revoked(&self) -> bool {
        self.state == STATE_REVOKED
    }
}

/// Entry point for every `local.system.*` query. The caller has already proven local operator
/// authority; `project` is that operator's project label (presentation only).
pub(crate) async fn handle(
    store: &Store,
    method: &str,
    params: Value,
    project: &str,
) -> Result<Value, ContractError> {
    let result = match method {
        "local.system.ensure" => {
            let params: EnsureParams = parse(params)?;
            validate_name(&params.name)?;
            validate_fingerprint(&params.fingerprint)?;
            ensure(store, params, project).await
        }
        "local.system.list" => {
            if !(params.is_null() || params.as_object().is_some_and(|map| map.is_empty())) {
                return Err(invalid("local.system.list takes no params"));
            }
            list(store).await
        }
        "local.system.show" => {
            let params: NameParams = parse(params)?;
            validate_name(&params.name)?;
            show(store, &params.name).await
        }
        "local.system.revoke" => {
            let params: NameParams = parse(params)?;
            validate_name(&params.name)?;
            revoke(store, &params.name).await
        }
        "local.system.restore" => {
            let params: NameParams = parse(params)?;
            validate_name(&params.name)?;
            restore(store, &params.name).await
        }
        other => {
            return Err(ContractError {
                code: codes::METHOD_NOT_FOUND,
                message: format!("unknown system identity method {other}"),
            })
        }
    };
    result.map_err(|error| error.to_contract_error())
}

fn parse<T: for<'de> Deserialize<'de>>(params: Value) -> Result<T, ContractError> {
    serde_json::from_value(params).map_err(|error| invalid(format!("invalid params: {error}")))
}

fn invalid(message: impl Into<String>) -> ContractError {
    ContractError {
        code: codes::INVALID_PARAMS,
        message: message.into(),
    }
}

fn validate_name(name: &str) -> Result<(), ContractError> {
    if name.trim().is_empty() {
        return Err(invalid("system identity name must not be empty"));
    }
    if name.trim() != name {
        return Err(invalid(
            "system identity name must not start or end with whitespace",
        ));
    }
    if name.chars().count() > MAX_NAME_CHARS {
        return Err(invalid(format!(
            "system identity name exceeds {MAX_NAME_CHARS} characters"
        )));
    }
    if name.chars().any(char::is_control) {
        return Err(invalid(
            "system identity name must not contain control characters",
        ));
    }
    Ok(())
}

fn validate_fingerprint(fingerprint: &Fingerprint) -> Result<(), ContractError> {
    let path = &fingerprint.path;
    if path.is_empty() || path.len() > MAX_PATH_BYTES {
        return Err(invalid(format!(
            "fingerprint.path must be 1..={MAX_PATH_BYTES} bytes"
        )));
    }
    if path.chars().any(char::is_control) {
        return Err(invalid(
            "fingerprint.path must not contain control characters",
        ));
    }
    if !Path::new(path).is_absolute() {
        return Err(invalid("fingerprint.path must be an absolute path"));
    }
    let sha = &fingerprint.sha256;
    if sha.len() != 64 || !sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(invalid(
            "fingerprint.sha256 must be 64 lowercase hex characters",
        ));
    }
    Ok(())
}

/// Read the system record of `row`, or `None` when the row is not one of the local operator's
/// system identities.
fn owned_record(row: &AgentRow) -> Result<Option<SystemRecord>, NexusError> {
    if !agent_metadata_is_system_identity(row.metadata_json.as_deref()) {
        return Ok(None);
    }
    let metadata: Value = serde_json::from_str(row.metadata_json.as_deref().unwrap_or("{}"))
        .map_err(|error| NexusError::Store(format!("corrupt agent metadata: {error}")))?;
    let record: SystemRecord = serde_json::from_value(
        metadata[AGENT_SYSTEM_IDENTITY_METADATA_KEY].clone(),
    )
    .map_err(|error| NexusError::Store(format!("corrupt system identity record: {error}")))?;
    Ok((record.owner == LOCAL_OPERATOR_SESSION_ID).then_some(record))
}

/// Our own system row whose record was never written: role `system`, owned by the local
/// operator, and no system record in its metadata. Anything else is never adopted.
fn half_created(row: &AgentRow) -> bool {
    row.role.as_deref() == Some(AGENT_SYSTEM_ROLE)
        && row.owner_session_id.as_deref() == Some(LOCAL_OPERATOR_SESSION_ID)
        && !agent_metadata_is_system_identity(row.metadata_json.as_deref())
}

async fn find_owned(store: &Store, name: &str) -> Result<(AgentRow, SystemRecord), NexusError> {
    let not_found = || NexusError::NotFound(format!("system identity {name:?}"));
    let row = Agents::new(store)
        .find_by_name(name)
        .await?
        .ok_or_else(not_found)?;
    let record = owned_record(&row)?.ok_or_else(not_found)?;
    Ok((row, record))
}

async fn write_record(
    store: &Store,
    agent_id: &str,
    record: &SystemRecord,
) -> Result<(), NexusError> {
    let encoded = serde_json::to_value(record)
        .map_err(|error| NexusError::Internal(format!("encode system identity record: {error}")))?;
    Metadata::new(store)
        .merge_patch(
            "",
            MetadataEntity::Agent,
            agent_id,
            &json!({
                AGENT_ROLE_METADATA_KEY: AGENT_SYSTEM_ROLE,
                AGENT_SYSTEM_IDENTITY_METADATA_KEY: encoded,
            }),
            None,
        )
        .await?;
    Ok(())
}

/// Mint the identity's own credential and return the plaintext secret (shown once).
async fn mint_credential(
    store: &Store,
    agent_id: &str,
    record: &mut SystemRecord,
) -> Result<String, NexusError> {
    let credential_id = format!("cred_{}", Uuid::new_v4().simple());
    let secret = format!("nexus_rt_{}", Uuid::new_v4().simple());
    let scopes_json = serde_json::to_string(&SYSTEM_IDENTITY_SCOPES)
        .map_err(|error| NexusError::Internal(format!("encode credential scopes: {error}")))?;
    AgentCredentials::new(store)
        .create_hash(NewAgentCredential {
            credential_id: credential_id.clone(),
            agent_id: agent_id.to_string(),
            secret_hash: hash_runtime_credential(&secret),
            purpose: Some("system-identity".into()),
            label: Some(format!("system:{}", record.name)),
            scopes_json,
            metadata_json: Some(
                json!({"grant": "all", "cap": "owner", "owner": record.owner}).to_string(),
            ),
        })
        .await?;
    record.record("credential_minted", json!({"credentialId": credential_id}));
    Ok(secret)
}

async fn ensure(store: &Store, params: EnsureParams, project: &str) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let agents = Agents::new(store);
    let name = params.name;
    let (agent_id, mut record, mut changed) = match agents.find_by_name(&name).await? {
        Some(row) => match owned_record(&row)? {
            Some(record) => (row.agent_id, record, false),
            // The row is written before its system record. A crash between the two leaves our own
            // system row without a record: finish creating it instead of blocking the name.
            None if half_created(&row) => {
                let mut record = SystemRecord {
                    owner: LOCAL_OPERATOR_SESSION_ID.into(),
                    owner_name: row.owner_name.clone().unwrap_or_else(local_operator_display_name),
                    name: name.clone(),
                    state: STATE_ACTIVE.into(),
                    fingerprint: params.fingerprint.clone(),
                    activity: Vec::new(),
                };
                record.record("created", json!({"fingerprint": params.fingerprint, "completed": true}));
                (row.agent_id, record, true)
            }
            None => {
                return Err(NexusError::Conflict(format!(
                    "name {name:?} already belongs to an identity that is not your system identity"
                )));
            }
        },
        None => {
            let agent_id = format!("a_{}", Uuid::new_v4().simple());
            let owner_name = local_operator_display_name();
            agents
                .create(NewAgent {
                    agent_id: agent_id.clone(),
                    project: project.to_string(),
                    name: Some(name.clone()),
                    default_harness: None,
                    role: Some(AGENT_SYSTEM_ROLE.into()),
                    tier: Some("agent".into()),
                    owner: Some(AgentOwner {
                        name: owner_name.clone(),
                        project: project.to_string(),
                        session_id: Some(LOCAL_OPERATOR_SESSION_ID.into()),
                        agent_id: None,
                    }),
                })
                .await?;
            let mut record = SystemRecord {
                owner: LOCAL_OPERATOR_SESSION_ID.into(),
                owner_name,
                name: name.clone(),
                state: STATE_ACTIVE.into(),
                fingerprint: params.fingerprint.clone(),
                activity: Vec::new(),
            };
            record.record("created", json!({"fingerprint": params.fingerprint}));
            (agent_id, record, true)
        }
    };
    if record.revoked() {
        return Err(NexusError::Forbidden(format!(
            "system identity {name:?} is revoked; only local.system.restore brings it back"
        )));
    }
    if record.fingerprint != params.fingerprint {
        let from = std::mem::replace(&mut record.fingerprint, params.fingerprint.clone());
        record.record(
            "fingerprint_changed",
            json!({"from": from, "to": params.fingerprint}),
        );
        changed = true;
    }
    let credential = if AgentCredentials::new(store)
        .find_active(&agent_id)
        .await?
        .is_empty()
    {
        changed = true;
        Some(mint_credential(store, &agent_id, &mut record).await?)
    } else {
        None
    };
    if changed {
        write_record(store, &agent_id, &record).await?;
    }
    let mut response = json!({"agentId": agent_id, "name": record.name});
    if let Some(secret) = credential {
        response["credential"] = Value::String(secret);
    }
    Ok(response)
}

async fn summary(
    store: &Store,
    row: &AgentRow,
    record: &SystemRecord,
) -> Result<Value, NexusError> {
    let last_seen_at = AgentCredentials::new(store)
        .find_active(&row.agent_id)
        .await?
        .iter()
        .filter_map(|credential| credential.last_used_at)
        .max();
    Ok(json!({
        "agentId": row.agent_id,
        "name": record.name,
        "owner": record.owner_name,
        "state": record.state,
        "fingerprint": record.fingerprint,
        "lastSeenAt": last_seen_at,
        "createdAt": row.created_at,
    }))
}

async fn list(store: &Store) -> Result<Value, NexusError> {
    let mut out = Vec::new();
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            out.push(summary(store, &row, &record).await?);
        }
    }
    Ok(Value::Array(out))
}

async fn show(store: &Store, name: &str) -> Result<Value, NexusError> {
    let (row, record) = find_owned(store, name).await?;
    let mut value = summary(store, &row, &record).await?;
    value["activity"] = Value::Array(record.activity);
    Ok(value)
}

async fn revoke(store: &Store, name: &str) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let (row, mut record) = find_owned(store, name).await?;
    let credentials = AgentCredentials::new(store);
    let active = credentials.find_active(&row.agent_id).await?;
    for credential in &active {
        credentials.revoke(&credential.credential_id).await?;
    }
    // A live registered session keeps no authority: its next caller verification must fail.
    let sessions = Sessions::new(store);
    for session in sessions.list_all().await? {
        if session.agent_id.as_deref() == Some(row.agent_id.as_str())
            && session.client_key.is_some()
        {
            sessions
                .clear_client_key(&SessionId(session.session_id.0.clone()))
                .await?;
        }
    }
    if !record.revoked() || !active.is_empty() {
        record.state = STATE_REVOKED.into();
        record.record("revoked", json!({"revokedCredentials": active.len()}));
        write_record(store, &row.agent_id, &record).await?;
    }
    Ok(json!({
        "agentId": row.agent_id,
        "name": record.name,
        "state": record.state,
        "revokedCredentials": active.len(),
    }))
}

async fn restore(store: &Store, name: &str) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let (row, mut record) = find_owned(store, name).await?;
    if record.revoked() {
        record.state = STATE_ACTIVE.into();
        record.record("restored", json!({}));
        write_record(store, &row.agent_id, &record).await?;
    }
    Ok(json!({"agentId": row.agent_id, "name": record.name, "state": record.state}))
}
