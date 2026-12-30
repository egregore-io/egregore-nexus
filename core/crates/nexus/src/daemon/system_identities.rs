//! T-898 slice 1: system identities for SDK programs.
//!
//! A system identity is the durable identity of a program (script, subscription, service, hook)
//! that a local user created through the SDK. It reuses existing rows rather than a parallel
//! table:
//!
//! - **Identity**: an `agents` row owned by the local operator (`owner_session_id =
//!   local-operator`, the same owner model as `agent:transferOwner`), tier `system` (its own tier:
//!   every messaging path and the user's abilities, never the admin commands),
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
//!   registered session (tier `system`), not as the owner.
//!
//! The only control is revoke/restore of the whole identity. A revoked identity keeps its row and
//! ledger, loses all credentials, and is never recreated by `ensure`; only restore brings it back.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use nexus_common::{hash_runtime_credential, now, NexusError};
use nexus_contracts::{
    codes, AgentUpdateKind, ContractError, EventSink, SessionId, Tier, WsEvent,
};
use nexus_store::repos::{
    agent_metadata_is_system_identity, AgentCredentials, AgentOwner, Agents, Metadata,
    MetadataEntity, MintContinuityKind, MintReason, NewAgent, NewAgentCredential, NewSession,
    SessionMints, Sessions, AGENT_ROLE_METADATA_KEY, AGENT_SYSTEM_IDENTITY_METADATA_KEY,
    AGENT_SYSTEM_ROLE,
};
use nexus_store::types::{AgentCredentialRow, AgentRow};
use nexus_store::Store;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::daemon::process_identity::{derive_script_identity, SystemFingerprintVerification};
use crate::daemon::session_mint::MintSessionInput;
use crate::daemon::AppState;
use crate::local_operator::{
    display_name as local_operator_display_name, LOCAL_OPERATOR_SESSION_ID,
};
use crate::operator_provenance::{
    classify_systemd_unit_from_cgroup, compute_file_sha256, extract_python_module_from_process,
    extract_script_path_from_process, PeerCredentialsSummary, ProcessProvenanceProbe,
};

/// Daemon IPC methods served by this module (operator proof is checked by the caller).
pub(crate) const METHOD_PREFIX: &str = "local.system.";

/// Default full operator-equivalent delegation scope granted to manually registered programs.
pub(crate) const DELEGATION_SCOPE_FULL_OPERATOR: &str = "full_operator";

/// Server-derived `Caller.access` / `DaemonIpcCaller.access` marker stamped only after verifying
/// an active delegated system mint (stripped from incoming wire requests).
pub(crate) const DELEGATED_FULL_OPERATOR_ACCESS: &str = "system:full_operator";

/// Narrow server-derived `Caller.access` / `DaemonIpcCaller.access` marker stamped for an active
/// manually registered local program (stripped from incoming wire requests). Grants read-only
/// access to `agents.roster` and `local.system.list` ONLY; nothing else is widened.
pub(crate) const DELEGATED_LOCAL_PROGRAM_READ_ACCESS: &str = "system:local_program_read";

/// Returns `true` when `caller` carries the daemon-verified delegated full-operator marker on a
/// local system identity (never an ordinary agent, remote caller, or unverified wire claim).
pub(crate) fn is_delegated_full_operator_caller(caller: &nexus_contracts::Caller) -> bool {
    caller.locality == nexus_contracts::Locality::Local
        && caller.tier == nexus_contracts::Tier::System
        && caller.agent_id.is_some()
        && caller.access.as_deref() == Some(DELEGATED_FULL_OPERATOR_ACCESS)
}

/// Returns `true` when `caller` carries either daemon-verified marker for a manually registered
/// local program (`system:full_operator` or `system:local_program_read`). Used strictly for
/// read-only list endpoints (`agents.roster` and `local.system.list`).
pub(crate) fn is_local_program_read_caller(caller: &nexus_contracts::Caller) -> bool {
    caller.locality == nexus_contracts::Locality::Local
        && caller.tier == nexus_contracts::Tier::System
        && caller.agent_id.is_some()
        && matches!(
            caller.access.as_deref(),
            Some(DELEGATED_FULL_OPERATOR_ACCESS | DELEGATED_LOCAL_PROGRAM_READ_ACCESS)
        )
}

/// Prefix for daemon-minted short-lived Gateway program bootstrap tokens.
pub(crate) const SYSTEM_GATEWAY_TOKEN_PREFIX: &str = "nx_sys_";

const SYSTEM_GATEWAY_TOKEN_DOMAIN: &[u8] = b"nexus-system-gateway-token-v1\0";
const DEFAULT_GATEWAY_TOKEN_TTL_MS: i64 = 15 * 60 * 1_000;
const MAX_GATEWAY_TOKEN_TTL_MS: i64 = 60 * 60 * 1_000;
const DEFAULT_PENDING_FINGERPRINT_TTL_MS: i64 = 5 * 60 * 1_000;
const MAX_PENDING_FINGERPRINT_TTL_MS: i64 = 15 * 60 * 1_000;

/// The identity's own permission set in slice 1: every permission, capped by the owner's
/// authority (`*`), plus the registration scope the identity service checks.
pub(crate) const SYSTEM_IDENTITY_SCOPES: [&str; 2] = ["runtime:register", "*"];

const MAX_NAME_CHARS: usize = 128;
const MAX_PATH_BYTES: usize = 4096;
/// Most recent activity entries kept per identity.
pub(crate) const ACTIVITY_CAP: usize = 50;
const STATE_ACTIVE: &str = "active";
const STATE_REVOKED: &str = "revoked";
const REG_MODE_MANUAL: &str = "manual";
const REG_MODE_AUTO: &str = "auto";
const SYNTHETIC_NO_FILE_SHA256: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

fn default_registration_mode() -> String {
    REG_MODE_MANUAL.to_string()
}

/// Resolution outcome for an OS-detected local script or systemd service calling daemon IPC (T-1225).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DetectedScriptResolution {
    /// Matched an existing active system identity (manual or previously auto-registered).
    Registered {
        agent_id: String,
        name: String,
        manually_registered: bool,
        content_changed: bool,
    },
    /// Newly auto-registered as its own `Tier::System` identity (when `enforce_script_identity` is on).
    AutoRegistered { agent_id: String, name: String },
    /// Unregistered script observed in log-only dry-run mode (zero DB writes).
    Unregistered {
        suggested_name: String,
        path: String,
        sha256: Option<String>,
    },
    /// Matched a revoked system identity — never auto-recreated; denied when enforced.
    Revoked { agent_id: String, name: String },
}

/// Serializes registry mutations so ensure/revoke/restore read-modify-write the record atomically
/// with respect to each other.
fn registry_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// In-memory plaintext client-key cache for active daemon-minted system sessions (`session_id` ->
/// plaintext `nx_ck_...`). `nexus-store` hashes `sessions.client_key` at rest, so `handle_mint`
/// reuse and trusted Gateway-forwarded system calls MUST read plaintext from here and never
/// return the stored SHA-256 hash. Cleared automatically on daemon restart, revoke, or rotation.
fn system_session_client_keys() -> &'static std::sync::Mutex<std::collections::HashMap<String, String>> {
    static KEYS: OnceLock<std::sync::Mutex<std::collections::HashMap<String, String>>> = OnceLock::new();
    KEYS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

pub(crate) fn plaintext_client_key_for_system_session(session_id: &str) -> Option<String> {
    system_session_client_keys()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(session_id)
        .cloned()
}

fn cache_system_session_client_key(session_id: &str, client_key: &str) {
    system_session_client_keys()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(session_id.to_string(), client_key.to_string());
}

fn forget_system_session_client_key(session_id: &str) {
    system_session_client_keys()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(session_id);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Fingerprint {
    path: String,
    sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingFingerprint {
    path: String,
    sha256: String,
    expires_at_ms: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EnsureParams {
    name: String,
    fingerprint: Fingerprint,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RegisterParams {
    #[serde(default)]
    name: Option<String>,
    fingerprint: Fingerprint,
    #[serde(default)]
    systemd_unit: Option<String>,
    #[serde(default)]
    parent_name: Option<String>,
    #[serde(default)]
    delegation_scope: Option<String>,
    #[serde(default)]
    operator_proof: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RefreshParams {
    name: String,
    #[serde(default)]
    fingerprint: Option<Fingerprint>,
    #[serde(default)]
    pending_fingerprint: Option<Fingerprint>,
    #[serde(default)]
    ttl_ms: Option<i64>,
    #[serde(default)]
    clear_delegation: bool,
    #[serde(default)]
    operator_proof: Option<Value>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct MintProgramParams {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub child: Option<String>,
    #[serde(default)]
    pub project: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct GatewayTokenParams {
    #[serde(default)]
    pub origin: Option<String>,
    #[serde(default)]
    pub ttl_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct VerifyGatewayTokenParams {
    pub token: String,
    #[serde(default)]
    pub origin: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NameParams {
    name: String,
    #[serde(default)]
    operator_proof: Option<Value>,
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
    /// Optional systemd user unit binding (e.g. `lens-projects-run.service`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    systemd_unit: Option<String>,
    /// Optional parent program name for a registered child identity (hosted in the same unit
    /// or a standalone child unit such as a Lens loop).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parent_name: Option<String>,
    /// Program name that registered this child on the operator's behalf (`None` when registered
    /// directly by the interactive operator).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    registered_by: Option<String>,
    /// Delegated operator authority scope (`"full_operator"` by default for manually registered
    /// programs; `None` for auto-registered open-broker scripts).
    /// Serialized as null when clear: the record is applied as a merge patch, where null deletes.
    #[serde(default)]
    delegation_scope: Option<String>,
    /// Staged next-release fingerprint written by a managed installer right before atomic switch.
    /// Serialized as null when clear: the record is applied as a merge patch, where null deletes.
    #[serde(default)]
    pending_fingerprint: Option<PendingFingerprint>,
    /// Active desktop operator login epoch under which the current delegated session mint was bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delegated_login_epoch: Option<String>,
    /// `"manual"` (SDK `local.system.ensure` or `nexus admin scripts --register`) or `"auto"`
    /// (daemon auto-registered from OS peer detection, T-1225).
    #[serde(default = "default_registration_mode")]
    registration_mode: String,
    /// Flagged `true` when a registered script runs with a different content hash than registered.
    /// Cleared on explicit re-registration (`nexus admin scripts --register`).
    #[serde(default)]
    content_changed: bool,
    /// Explicit reason why delegated operator authority was dropped (e.g. `"content_changed"`,
    /// `"edited_by_parent"`), surfaced in `local.system.list` / `local.system.show`.
    /// Serialized as null when clear: the record is applied as a merge patch, where null deletes.
    #[serde(default)]
    delegation_drop_reason: Option<String>,
    #[serde(default)]
    activity: Vec<Value>,
    /// Every credential id this record issued. An active credential of the identity that is not
    /// listed here was minted but never recorded (a stranded mint) and is replaced on ensure.
    #[serde(default)]
    credential_ids: Vec<String>,
    /// Latest observed credential use, kept after revoke so history never depends on whether a
    /// credential is still active.
    #[serde(default)]
    last_seen_at: Option<i64>,
    /// Id of a credential mint that began but was not yet finalized into `credential_ids`. It is
    /// written before the hash is stored, so an unfinished system mint is positively identified.
    /// Serialized as null when clear: the record is applied as a merge patch, where null deletes.
    #[serde(default)]
    pending_mint: Option<String>,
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

    /// Whether this record issued `credential_id` (including slice-1 records that only logged it).
    fn knows_credential(&self, credential_id: &str) -> bool {
        self.credential_ids.iter().any(|id| id == credential_id)
            || self.activity.iter().any(|entry| {
                entry["event"] == "credential_minted" && entry["credentialId"] == credential_id
            })
    }

    fn revoked(&self) -> bool {
        self.state == STATE_REVOKED
    }
}

/// Return `(path, sha256)` for an active registered system identity owned by `agent_id`, if any.
/// Used by T-1241 OS-proof verification so registered services/scripts authenticate by verified
/// executable/script SHA-256 instead of bare env keys.
pub(crate) async fn registered_fingerprint_for_agent(
    store: &Store,
    agent_id: &str,
) -> Option<(String, String)> {
    let row = Agents::new(store).find_by_id(agent_id).await.ok().flatten()?;
    let record = owned_record(&row).ok().flatten()?;
    if record.revoked() {
        return None;
    }
    Some((record.fingerprint.path, record.fingerprint.sha256))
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
            let key = storage_name(&params.name)?;
            validate_fingerprint(&params.fingerprint)?;
            ensure(store, params, key, project).await
        }
        "local.system.register" => {
            let params: RegisterParams = parse(params)?;
            validate_fingerprint(&params.fingerprint)?;
            let display_name = params
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&params.fingerprint.path)
                .to_string();
            let key = storage_name(&display_name)?;
            register_manual(
                store,
                display_name,
                key,
                params.fingerprint,
                params.systemd_unit,
                params.parent_name,
                params.delegation_scope,
                None,
                project,
            )
            .await
        }
        "local.system.refresh" => {
            let params: RefreshParams = parse(params)?;
            let key = storage_name(&params.name)?;
            refresh_fingerprint(store, &key, params, None).await
        }
        "local.system.list" => {
            if !(params.is_null() || params.as_object().is_some_and(|map| map.is_empty())) {
                return Err(invalid("local.system.list takes no params"));
            }
            list(store).await
        }
        "local.system.show" => {
            let params: NameParams = parse(params)?;
            let key = storage_name(&params.name)?;
            show(store, &key, &params.name).await
        }
        "local.system.revoke" => {
            let params: NameParams = parse(params)?;
            let key = storage_name(&params.name)?;
            revoke(store, &key, &params.name).await
        }
        "local.system.restore" => {
            let params: NameParams = parse(params)?;
            let key = storage_name(&params.name)?;
            restore(store, &key, &params.name).await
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

/// The registry key (the agent row name) for a requested system identity name. Names within the
/// limit are their own key. A default name is the script's absolute path, which can exceed the
/// limit; it maps to a stable, collision-safe key `<basename>#<first 16 hex of sha256(path)>`:
/// the same path always yields the same key and different paths yield different keys. An explicit
/// over-limit name that is not an absolute path is still rejected.
fn storage_name(name: &str) -> Result<String, ContractError> {
    if name.chars().count() > MAX_NAME_CHARS
        && name.len() <= MAX_PATH_BYTES
        && Path::new(name).is_absolute()
        && name.trim() == name
        && !name.chars().any(char::is_control)
    {
        let digest = Sha256::digest(name.as_bytes());
        let hex: String = digest.iter().take(8).map(|byte| format!("{byte:02x}")).collect();
        let base: String = Path::new(name)
            .file_name()
            .map(|base| base.to_string_lossy().chars().take(64).collect())
            .unwrap_or_default();
        return Ok(format!("{base}#{hex}"));
    }
    validate_name(name)?;
    Ok(name.to_string())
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

/// Resolve a system identity by storage key first, falling back to its registered script path
/// when `raw_name` is an absolute path (for example after an auto-registered script has been
/// upgraded in place to a friendly name).
async fn find_owned_or_path(
    store: &Store,
    key: &str,
    raw_name: &str,
) -> Result<(AgentRow, SystemRecord), NexusError> {
    match find_owned(store, key).await {
        Ok(found) => Ok(found),
        Err(NexusError::NotFound(_)) if Path::new(raw_name).is_absolute() => {
            find_owned_by_script_path(store, raw_name)
                .await?
                .ok_or_else(|| NexusError::NotFound(format!("system identity {raw_name:?}")))
        }
        Err(err) => Err(err),
    }
}

async fn write_record(
    store: &Store,
    agent_id: &str,
    record: &SystemRecord,
) -> Result<(), NexusError> {
    write_record_maybe_at_revision(store, agent_id, record, None).await
}

async fn write_record_at_revision(
    store: &Store,
    agent_id: &str,
    record: &SystemRecord,
    expected_revision: i64,
) -> Result<(), NexusError> {
    write_record_maybe_at_revision(store, agent_id, record, Some(expected_revision)).await
}

async fn write_record_maybe_at_revision(
    store: &Store,
    agent_id: &str,
    record: &SystemRecord,
    expected_revision: Option<i64>,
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
            expected_revision,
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
    // Record the pending mint id durably before the hash exists, so a crash between the hash
    // insert and the final record write leaves a positively identified unfinished mint.
    record.pending_mint = Some(credential_id.clone());
    write_record(store, agent_id, record).await?;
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
                json!({
                    "grant": "all",
                    "cap": "owner",
                    "owner": record.owner,
                    "systemMint": {"agentId": agent_id, "mintId": credential_id},
                })
                .to_string(),
            ),
        })
        .await?;
    record.pending_mint = None;
    record.credential_ids.push(credential_id.clone());
    if record.credential_ids.len() > ACTIVITY_CAP {
        let excess = record.credential_ids.len() - ACTIVITY_CAP;
        record.credential_ids.drain(..excess);
    }
    record.record("credential_minted", json!({"credentialId": credential_id}));
    Ok(secret)
}

async fn ensure(
    store: &Store,
    params: EnsureParams,
    key: String,
    project: &str,
) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let agents = Agents::new(store);
    // `key` addresses the agent row; `name` is the caller's display name (equal unless a long
    // default path was mapped to its stable key).
    let name = params.name;
    let (agent_id, mut record, mut changed) = match agents.find_by_name(&key).await? {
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
                    systemd_unit: None,
                    parent_name: None,
                    registered_by: None,
                    delegation_scope: Some(DELEGATION_SCOPE_FULL_OPERATOR.into()),
                    pending_fingerprint: None,
                    delegated_login_epoch: None,
                    registration_mode: REG_MODE_MANUAL.into(),
                    content_changed: false,
                    delegation_drop_reason: None,
                    activity: Vec::new(),
                    credential_ids: Vec::new(),
                    last_seen_at: None,
                    pending_mint: None,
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
                    name: Some(key.clone()),
                    default_harness: None,
                    role: Some(AGENT_SYSTEM_ROLE.into()),
                    tier: Some(Tier::System.token().into()),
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
                systemd_unit: None,
                parent_name: None,
                registered_by: None,
                delegation_scope: Some(DELEGATION_SCOPE_FULL_OPERATOR.into()),
                pending_fingerprint: None,
                delegated_login_epoch: None,
                registration_mode: REG_MODE_MANUAL.into(),
                content_changed: false,
                delegation_drop_reason: None,
                activity: Vec::new(),
                credential_ids: Vec::new(),
                last_seen_at: None,
                pending_mint: None,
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
    // Identities created before the system tier carry tier `agent`: move them onto their own tier.
    // Their live sessions follow on the next registration.
    if let Some(row) = agents.find_by_id(&agent_id).await? {
        if row.tier != Tier::System.token() {
            agents.set_tier(&agent_id, Tier::System.token()).await?;
            record.record(
                "tier_set",
                json!({"from": row.tier, "to": Tier::System.token()}),
            );
            changed = true;
        }
    }
    if record.fingerprint != params.fingerprint {
        let from = std::mem::replace(&mut record.fingerprint, params.fingerprint.clone());
        record.record(
            "fingerprint_changed",
            json!({"from": from, "to": params.fingerprint}),
        );
        changed = true;
    }
    let credentials = AgentCredentials::new(store);
    let mut usable = false;
    for credential in credentials.find_active(&agent_id).await? {
        if is_unfinished_system_mint(&record, &credential) {
            // A system mint that never finished: its plaintext was never delivered. Revoke only
            // this one and issue a fresh credential.
            credentials.revoke(&credential.credential_id).await?;
            record.record(
                "credential_recovered",
                json!({"revokedCredentialId": credential.credential_id}),
            );
            changed = true;
        } else if nexus_identity::service::scopes_allow_runtime_register(&credential.scopes_json) {
            // Recorded system credentials, independently issued ones and migrated legacy ones
            // are all valid and never replaced here.
            usable = true;
        }
        // An active credential that cannot register (independently scoped) is preserved but does
        // not count as usable, so ensure still mints a registration-capable one.
    }
    if record.pending_mint.take().is_some() {
        changed = true;
    }
    let credential = if !usable {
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

/// Whether `credential` is positively an unfinished system mint: it is the mint id the record
/// durably marked as pending before the hash was stored. The record clears that marker only when
/// the mint is finalized, so a credential that is merely absent from the registry's id list or
/// the bounded activity log (independent, migrated, or rolled-off) is never matched.
fn is_unfinished_system_mint(record: &SystemRecord, credential: &AgentCredentialRow) -> bool {
    record.pending_mint.as_deref() == Some(credential.credential_id.as_str())
}

async fn active_last_seen(store: &Store, agent_id: &str) -> Result<Option<i64>, NexusError> {
    Ok(AgentCredentials::new(store)
        .find_active(agent_id)
        .await?
        .iter()
        .filter_map(|credential| credential.last_used_at)
        .max())
}

async fn summary(
    store: &Store,
    row: &AgentRow,
    record: &SystemRecord,
) -> Result<Value, NexusError> {
    let last_seen_at = active_last_seen(store, &row.agent_id)
        .await?
        .into_iter()
        .chain(record.last_seen_at)
        .max();
    let parent_status = parent_authority_status(store, record).await?;
    let drop_reason: Option<&str> = if record.revoked() {
        Some("revoked")
    } else if matches!(parent_status, ParentAuthorityStatus::Revoked(_)) {
        Some("parent_revoked")
    } else if matches!(parent_status, ParentAuthorityStatus::Degraded) {
        Some("parent_content_changed")
    } else if record.content_changed {
        Some(
            record
                .delegation_drop_reason
                .as_deref()
                .unwrap_or("content_changed"),
        )
    } else if record.delegation_drop_reason.is_some() {
        record.delegation_drop_reason.as_deref()
    } else if record.registration_mode != REG_MODE_MANUAL {
        Some("unregistered")
    } else if record.delegation_scope.is_none() {
        Some("no_delegation_scope")
    } else {
        None
    };
    let is_registered_delegated = !record.revoked()
        && record.registration_mode == REG_MODE_MANUAL
        && !record.content_changed
        && record.delegation_scope.is_some()
        && parent_status == ParentAuthorityStatus::Active;
    let status = if is_registered_delegated {
        "registered"
    } else {
        "plain"
    };
    Ok(json!({
        "agentId": row.agent_id,
        "name": record.name,
        "owner": record.owner_name,
        "state": record.state,
        "status": status,
        "registrationMode": record.registration_mode,
        "delegationScope": if is_registered_delegated { record.delegation_scope.clone() } else { None },
        "delegationDropReason": drop_reason,
        "systemdUnit": record.systemd_unit,
        "parentName": record.parent_name,
        "registeredBy": record.registered_by,
        "delegationChain": delegation_chain_for_record(record, is_registered_delegated),
        "contentChanged": record.content_changed,
        "fingerprint": record.fingerprint,
        "pendingFingerprint": record.pending_fingerprint,
        "delegatedLoginEpoch": record.delegated_login_epoch,
        "lastSeenAt": last_seen_at,
        "createdAt": row.created_at,
    }))
}

fn delegation_chain_for_record(record: &SystemRecord, has_delegation: bool) -> Vec<String> {
    if !has_delegation {
        return Vec::new();
    }
    match record.parent_name.as_deref() {
        Some(parent) => vec![LOCAL_OPERATOR_SESSION_ID.to_string(), parent.to_string()],
        None => vec![LOCAL_OPERATOR_SESSION_ID.to_string()],
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ParentAuthorityStatus {
    Active,
    Revoked(String),
    Degraded,
}

async fn parent_authority_status(
    store: &Store,
    record: &SystemRecord,
) -> Result<ParentAuthorityStatus, NexusError> {
    let Some(parent_name) = record.parent_name.as_deref() else {
        return Ok(ParentAuthorityStatus::Active);
    };
    let parent_key = storage_name(parent_name).map_err(|e| NexusError::Invalid(e.message))?;
    let Ok((_, parent_rec)) = find_owned(store, &parent_key).await else {
        return Ok(ParentAuthorityStatus::Revoked(parent_name.to_string()));
    };
    if parent_rec.revoked() {
        return Ok(ParentAuthorityStatus::Revoked(parent_rec.name));
    }
    if parent_rec.content_changed
        || parent_rec.registration_mode != REG_MODE_MANUAL
        || parent_rec.delegation_scope.is_none()
    {
        return Ok(ParentAuthorityStatus::Degraded);
    }
    Ok(ParentAuthorityStatus::Active)
}

async fn find_owned_by_script_path(
    store: &Store,
    script_path: &str,
) -> Result<Option<(AgentRow, SystemRecord)>, NexusError> {
    let mut child_match: Option<(AgentRow, SystemRecord)> = None;
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            if record.fingerprint.path == script_path {
                if record.parent_name.is_none() {
                    return Ok(Some((row, record)));
                }
                if child_match.is_none() {
                    child_match = Some((row, record));
                }
            }
        }
    }
    Ok(child_match)
}

async fn find_owned_by_script_path_without_unit(
    store: &Store,
    script_path: &str,
) -> Result<Option<(AgentRow, SystemRecord)>, NexusError> {
    let mut child_match: Option<(AgentRow, SystemRecord)> = None;
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            let has_unit = record
                .systemd_unit
                .as_deref()
                .is_some_and(|u| !u.trim().is_empty());
            if !has_unit && record.fingerprint.path == script_path {
                if record.parent_name.is_none() {
                    return Ok(Some((row, record)));
                }
                if child_match.is_none() {
                    child_match = Some((row, record));
                }
            }
        }
    }
    Ok(child_match)
}

async fn find_owned_by_unit_and_path(
    store: &Store,
    systemd_unit: &str,
    observed_path: Option<&str>,
) -> Result<Option<(AgentRow, SystemRecord)>, NexusError> {
    let mut parent_unit_fallback: Option<(AgentRow, SystemRecord)> = None;
    let mut child_exact: Option<(AgentRow, SystemRecord)> = None;
    let mut child_unit_fallback: Option<(AgentRow, SystemRecord)> = None;
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            if record.systemd_unit.as_deref() == Some(systemd_unit) {
                let path_matches = observed_path.is_some_and(|path| {
                    record.fingerprint.path == path
                        || record
                            .pending_fingerprint
                            .as_ref()
                            .is_some_and(|p| p.path == path)
                });
                let unit_only_fallback_ok =
                    observed_path.is_none() || record.fingerprint.path.starts_with("/systemd/");
                if record.parent_name.is_none() {
                    if path_matches {
                        return Ok(Some((row, record)));
                    }
                    if unit_only_fallback_ok && parent_unit_fallback.is_none() {
                        parent_unit_fallback = Some((row, record));
                    }
                } else if path_matches {
                    if child_exact.is_none() {
                        child_exact = Some((row, record));
                    }
                } else if unit_only_fallback_ok && child_unit_fallback.is_none() {
                    child_unit_fallback = Some((row, record));
                }
            }
        }
    }
    Ok(child_exact
        .or(parent_unit_fallback)
        .or(child_unit_fallback))
}

fn validate_delegation_scope(raw: Option<String>) -> Result<Option<String>, NexusError> {
    match raw {
        None => Ok(Some(DELEGATION_SCOPE_FULL_OPERATOR.to_string())),
        Some(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed == "none" {
                Ok(None)
            } else if trimmed == DELEGATION_SCOPE_FULL_OPERATOR {
                Ok(Some(DELEGATION_SCOPE_FULL_OPERATOR.to_string()))
            } else {
                Err(NexusError::Invalid(format!(
                    "unsupported delegationScope {trimmed:?}; expected 'full_operator'"
                )))
            }
        }
    }
}

/// Operator manual script registration (`nexus admin scripts register ...`).
/// Registers (or upgrades an auto-registered entry to) a manually registered system identity with
/// its path + SHA-256 content hash, optional systemd unit and hosted parent, clearing `content_changed`.
#[allow(clippy::too_many_arguments)]
async fn register_manual(
    store: &Store,
    name: String,
    key: String,
    fingerprint: Fingerprint,
    systemd_unit: Option<String>,
    parent_name: Option<String>,
    delegation_scope: Option<String>,
    registered_by: Option<String>,
    project: &str,
) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let agents = Agents::new(store);
    let mut normalized_unit = systemd_unit
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let normalized_parent = parent_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    if let Some(ref reg_by) = registered_by {
        if normalized_parent.as_deref() != Some(reg_by.as_str()) {
            return Err(NexusError::Forbidden(format!(
                "delegated parent {reg_by:?} may only register children under its own parentName"
            )));
        }
    }
    if let Some(parent) = normalized_parent.as_deref() {
        let parent_key = storage_name(parent).map_err(|e| NexusError::Invalid(e.message))?;
        let (_, parent_rec) = find_owned(store, &parent_key).await.map_err(|_| {
            NexusError::NotFound(format!("parent system identity {parent:?} is not registered"))
        })?;
        if parent_rec.revoked()
            || parent_rec.registration_mode != REG_MODE_MANUAL
            || parent_rec.content_changed
        {
            return Err(NexusError::Forbidden(format!(
                "parent system identity {parent:?} must be active, untampered, and manually registered"
            )));
        }
        if parent_rec.parent_name.is_some() {
            return Err(NexusError::Forbidden(format!(
                "parent system identity {parent:?} is itself a child and cannot register sub-children"
            )));
        }
        // Hosted children omit systemdUnit to inherit parent's unit; standalone child units
        // (such as Lens loops) pass their own systemdUnit and match by their own unit + hash.
        if normalized_unit.is_none() {
            normalized_unit = parent_rec.systemd_unit.clone();
        }
    }
    let validated_scope = validate_delegation_scope(delegation_scope)?;
    // Look up by explicit name first. If the name is new, check whether an existing record owns
    // this path (or systemd unit):
    // - If an existing record is MANUALLY registered under a DIFFERENT name (and is not the parent
    //   sharing a hosted-child entrypoint), refuse with Conflict so two programs never silently merge.
    // - If an existing record is AUTO-registered (plain system), upgrade that exact agentId in place!
    let existing = match agents.find_by_name(&key).await? {
        Some(row) => Some((row, false)),
        None => {
            let path_match = find_owned_by_script_path(store, &fingerprint.path).await?;
            let unit_match = if let Some(ref unit) = normalized_unit {
                find_owned_by_unit_and_path(store, unit, Some(&fingerprint.path)).await?
            } else {
                None
            };
            let mut adopt: Option<AgentRow> = None;
            if let Some((row, rec)) = path_match {
                let is_hosted_child_of_parent = normalized_parent.as_deref()
                    == Some(rec.name.as_str())
                    && normalized_unit == rec.systemd_unit;
                if !is_hosted_child_of_parent {
                    if rec.registration_mode == REG_MODE_MANUAL {
                        return Err(NexusError::Conflict(format!(
                            "fingerprint path {:?} is already manually registered under {:?}",
                            fingerprint.path, rec.name
                        )));
                    }
                    adopt = Some(row);
                }
            }
            if adopt.is_none() {
                if let Some((row, rec)) = unit_match {
                    let is_hosted_child_of_parent = normalized_parent.as_deref()
                        == Some(rec.name.as_str())
                        && normalized_unit == rec.systemd_unit;
                    if !is_hosted_child_of_parent && rec.registration_mode == REG_MODE_AUTO {
                        adopt = Some(row);
                    }
                }
            }
            adopt.map(|row| (row, true))
        }
    };
    let (row, mut record) = match existing {
        Some((row, adopted_auto)) => match owned_record(&row)? {
            Some(mut record) => {
                if let Some(ref reg_by) = registered_by {
                    if !adopted_auto && record.parent_name.as_deref() != Some(reg_by.as_str()) {
                        return Err(NexusError::Forbidden(format!(
                            "system identity {:?} is not a child of {:?}",
                            record.name, reg_by
                        )));
                    }
                }
                if record.revoked() {
                    return Err(NexusError::Forbidden(format!(
                        "system identity {:?} is revoked; only local.system.restore brings it back",
                        record.name
                    )));
                }
                let prev_fp = record.fingerprint.clone();
                let upgraded_from_auto = record.registration_mode == REG_MODE_AUTO;
                if adopted_auto && row.name.as_deref() != Some(key.as_str()) {
                    agents.rename(&row.agent_id, &key).await?;
                    record.name = name.clone();
                }
                record.registration_mode = REG_MODE_MANUAL.into();
                record.content_changed = false;
                record.delegation_drop_reason = None;
                record.pending_fingerprint = None;
                record.delegation_scope = validated_scope;
                if normalized_unit.is_some() {
                    record.systemd_unit = normalized_unit;
                }
                if normalized_parent.is_some() {
                    record.parent_name = normalized_parent;
                }
                if registered_by.is_some() {
                    record.registered_by = registered_by.clone();
                }
                if prev_fp != fingerprint {
                    record.fingerprint = fingerprint.clone();
                    record.record(
                        "registered",
                        json!({"from": prev_fp, "to": fingerprint, "upgradedFromAuto": upgraded_from_auto, "registeredBy": record.registered_by}),
                    );
                } else if upgraded_from_auto {
                    record.record(
                        "registered",
                        json!({"fingerprint": fingerprint, "upgradedFromAuto": true, "registeredBy": record.registered_by}),
                    );
                }
                (row, record)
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
                    name: Some(key.clone()),
                    default_harness: None,
                    role: Some(AGENT_SYSTEM_ROLE.into()),
                    tier: Some(Tier::System.token().into()),
                    owner: Some(AgentOwner {
                        name: owner_name.clone(),
                        project: project.to_string(),
                        session_id: Some(LOCAL_OPERATOR_SESSION_ID.into()),
                        agent_id: None,
                    }),
                })
                .await?;
            let row = agents
                .find_by_id(&agent_id)
                .await?
                .ok_or_else(|| NexusError::Internal("newly created system identity disappeared".into()))?;
            let mut record = SystemRecord {
                owner: LOCAL_OPERATOR_SESSION_ID.into(),
                owner_name,
                name: name.clone(),
                state: STATE_ACTIVE.into(),
                fingerprint: fingerprint.clone(),
                systemd_unit: normalized_unit,
                parent_name: normalized_parent,
                registered_by: registered_by.clone(),
                delegation_scope: validated_scope,
                pending_fingerprint: None,
                delegated_login_epoch: None,
                registration_mode: REG_MODE_MANUAL.into(),
                content_changed: false,
                delegation_drop_reason: None,
                activity: Vec::new(),
                credential_ids: Vec::new(),
                last_seen_at: None,
                pending_mint: None,
            };
            record.record(
                "registered",
                json!({"fingerprint": fingerprint, "registeredBy": record.registered_by}),
            );
            (row, record)
        }
    };
    if row.tier != Tier::System.token() {
        agents.set_tier(&row.agent_id, Tier::System.token()).await?;
        record.record(
            "tier_set",
            json!({"from": row.tier, "to": Tier::System.token()}),
        );
    }
    write_record(store, &row.agent_id, &record).await?;
    summary(store, &row, &record).await
}

/// Resolve (or in enforced mode, auto-register) a daemon-verified script or systemd service
/// calling daemon IPC without an explicit agent credential (T-1225).
///
/// When `dry_run == true` (default log-only mode), performs zero store writes.
pub(crate) async fn resolve_detected_script_identity(
    store: &Store,
    project: &str,
    derived_name: &str,
    script_path: &str,
    observed_sha256: Option<&str>,
    systemd_unit: Option<&str>,
    dry_run: bool,
) -> Result<DetectedScriptResolution, NexusError> {
    let _guard = registry_lock().lock().await;
    resolve_detected_script_identity_locked(
        store,
        project,
        derived_name,
        script_path,
        observed_sha256,
        systemd_unit,
        dry_run,
    )
    .await
}

async fn resolve_detected_script_identity_locked(
    store: &Store,
    project: &str,
    derived_name: &str,
    script_path: &str,
    observed_sha256: Option<&str>,
    systemd_unit: Option<&str>,
    dry_run: bool,
) -> Result<DetectedScriptResolution, NexusError> {
    let key = storage_name(derived_name)
        .map_err(|e| NexusError::Invalid(e.message))?;
    let agents = Agents::new(store);

    let matched = if let Some(unit) = systemd_unit {
        // Match an explicit unit registration first; if none exists, fall back to a manual
        // path-only identity (no systemd_unit bound) without collapsing two distinct units.
        match find_owned_by_unit_and_path(store, unit, Some(script_path)).await? {
            Some(found) => Some(found),
            None => find_owned_by_script_path_without_unit(store, script_path).await?,
        }
    } else {
        match find_owned_by_script_path(store, script_path).await? {
            Some(found) => Some(found),
            None => match agents.find_by_name(&key).await? {
                Some(row) => owned_record(&row)?.map(|rec| (row, rec)),
                None => None,
            },
        }
    };

    if let Some((row, mut record)) = matched {
        if record.revoked()
            || matches!(
                parent_authority_status(store, &record).await?,
                ParentAuthorityStatus::Revoked(_)
            )
        {
            return Ok(DetectedScriptResolution::Revoked {
                agent_id: row.agent_id,
                name: record.name,
            });
        }
        let hash_mismatch = observed_sha256.is_some_and(|obs| {
            record.fingerprint.sha256 != SYNTHETIC_NO_FILE_SHA256 && record.fingerprint.sha256 != obs
        });
        let content_changed = record.content_changed || hash_mismatch;
        if !dry_run {
            let mut dirty = false;
            let ts = now();
            if record.last_seen_at.is_none_or(|prev| ts > prev) {
                record.last_seen_at = Some(ts);
                dirty = true;
            }
            if hash_mismatch && !record.content_changed {
                record.content_changed = true;
                record.delegation_drop_reason = Some("content_changed".into());
                record.record(
                    "content_changed_detected",
                    json!({
                        "registeredSha256": record.fingerprint.sha256,
                        "observedSha256": observed_sha256,
                        "path": script_path,
                    }),
                );
                dirty = true;
            }
            if dirty {
                write_record(store, &row.agent_id, &record).await?;
            }
        }
        return Ok(DetectedScriptResolution::Registered {
            agent_id: row.agent_id,
            name: record.name,
            manually_registered: record.registration_mode != REG_MODE_AUTO,
            content_changed,
        });
    }

    if dry_run {
        return Ok(DetectedScriptResolution::Unregistered {
            suggested_name: derived_name.to_string(),
            path: script_path.to_string(),
            sha256: observed_sha256.map(ToString::to_string),
        });
    }

    // Auto-register as a `Tier::System` identity owned by `local-operator` (T-1225).
    let fp_path = if Path::new(script_path).is_absolute() {
        script_path.to_string()
    } else {
        format!("/systemd/{script_path}")
    };
    let fp_sha = observed_sha256
        .filter(|s| s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .unwrap_or(SYNTHETIC_NO_FILE_SHA256)
        .to_string();
    let fingerprint = Fingerprint {
        path: fp_path,
        sha256: fp_sha,
    };

    // Prefer clean systemd unit stem over full home-folder file path for auto-registered units.
    let clean_display_name = if derived_name.contains('/') {
        systemd_unit
            .and_then(|u| u.strip_suffix(".service").or_else(|| u.strip_suffix(".timer")))
            .filter(|stem| !stem.is_empty())
            .unwrap_or(derived_name)
    } else {
        derived_name
    };
    let clean_key = storage_name(clean_display_name)
        .map_err(|e| NexusError::Invalid(e.message))?;

    // Guard against collision with an existing agent name (including two units sharing one script).
    let final_key = if agents.find_by_name(&clean_key).await?.is_some() {
        let mut hasher = Sha256::new();
        hasher.update(systemd_unit.unwrap_or("").as_bytes());
        hasher.update(b"\0");
        hasher.update(script_path.as_bytes());
        let digest = hasher.finalize();
        let hex: String = digest.iter().take(6).map(|b| format!("{b:02x}")).collect();
        format!("script-{hex}")
    } else {
        clean_key
    };
    let agent_id = format!("a_{}", Uuid::new_v4().simple());
    let owner_name = local_operator_display_name();
    agents
        .create(NewAgent {
            agent_id: agent_id.clone(),
            project: project.to_string(),
            name: Some(final_key.clone()),
            default_harness: None,
            role: Some(AGENT_SYSTEM_ROLE.into()),
            tier: Some(Tier::System.token().into()),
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
        name: clean_display_name.to_string(),
        state: STATE_ACTIVE.into(),
        fingerprint: fingerprint.clone(),
        systemd_unit: systemd_unit.map(ToString::to_string),
        parent_name: None,
        registered_by: None,
        delegation_scope: None,
        pending_fingerprint: None,
        delegated_login_epoch: None,
        registration_mode: REG_MODE_AUTO.into(),
        content_changed: false,
        delegation_drop_reason: None,
        activity: Vec::new(),
        credential_ids: Vec::new(),
        last_seen_at: Some(now()),
        pending_mint: None,
    };
    record.record("auto_registered", json!({"fingerprint": fingerprint}));
    write_record(store, &agent_id, &record).await?;
    Ok(DetectedScriptResolution::AutoRegistered {
        agent_id,
        name: record.name,
    })
}

/// Return `true` when `unit` identifies an owner user service/timer eligible for automatic
/// unit+fingerprint registration (excluding core daemon/gateway/hub infrastructure).
pub(crate) fn is_auto_registrable_owner_service_unit(unit: &str) -> bool {
    let u = unit.trim();
    if u.is_empty() {
        return false;
    }
    !matches!(
        u,
        "nexus-daemon.service" | "nexus-gateway.service" | "nexus-mcp-hub.service"
    ) && (u.ends_with(".service") || u.ends_with(".timer"))
}

/// Compact read-only service identity listing for health / `local.auth.identity_audit`.
pub(crate) async fn list_service_health_entries(store: &Store) -> Result<Vec<Value>, NexusError> {
    let mints = SessionMints::new(store);
    let mut out = Vec::new();
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            let has_signed_mint = mints.get_head(&row.agent_id).await?.is_some();
            out.push(json!({
                "agentId": row.agent_id,
                "name": record.name,
                "systemdUnit": record.systemd_unit,
                "registrationMode": record.registration_mode,
                "state": record.state,
                "contentChanged": record.content_changed,
                "scriptPath": record.fingerprint.path,
                "hasSignedMint": has_signed_mint,
            }));
        }
    }
    Ok(out)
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

async fn show(store: &Store, key: &str, raw_name: &str) -> Result<Value, NexusError> {
    let (row, record) = find_owned_or_path(store, key, raw_name).await?;
    let mut value = summary(store, &row, &record).await?;
    value["activity"] = Value::Array(record.activity);
    Ok(value)
}

async fn revoke(store: &Store, key: &str, raw_name: &str) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let (row, mut record) = find_owned_or_path(store, key, raw_name).await?;
    let credentials = AgentCredentials::new(store);
    let active = credentials.find_active(&row.agent_id).await?;
    record.last_seen_at = active
        .iter()
        .filter_map(|credential| credential.last_used_at)
        .chain(record.last_seen_at)
        .max();
    for credential in &active {
        credentials.revoke(&credential.credential_id).await?;
    }
    // A live registered session keeps no authority: clear client keys, release unique names, and
    // retire all active mints immediately.
    let sessions = Sessions::new(store);
    for session in sessions.list_all().await? {
        if session.agent_id.as_deref() == Some(row.agent_id.as_str()) {
            forget_system_session_client_key(&session.session_id.0);
            if session.client_key.is_some() {
                sessions
                    .clear_client_key(&SessionId(session.session_id.0.clone()))
                    .await?;
            }
            if session.name.is_some() {
                sessions
                    .clear_name(&SessionId(session.session_id.0.clone()))
                    .await?;
            }
        }
    }
    let retired_mints = SessionMints::new(store)
        .retire_active_for_agent(&row.agent_id, now(), "system_identity_revoked")
        .await?;
    // Revoking a parent ends authority of every registered child immediately.
    let mut cascade_child_ids = Vec::new();
    for candidate in Agents::new(store).list(None, true).await? {
        if let Some(mut child_rec) = owned_record(&candidate)? {
            if child_rec.parent_name.as_deref() == Some(record.name.as_str()) {
                for cred in credentials.find_active(&candidate.agent_id).await? {
                    credentials.revoke(&cred.credential_id).await?;
                }
                cascade_child_ids.push(candidate.agent_id.clone());
                if child_rec.delegated_login_epoch.take().is_some() {
                    child_rec.record(
                        "parent_revoked",
                        json!({"parent": record.name}),
                    );
                    write_record(store, &candidate.agent_id, &child_rec).await?;
                }
            }
        }
    }
    let mut cascade_retired_mints = 0u64;
    if !cascade_child_ids.is_empty() {
        for session in sessions.list_all().await? {
            if session
                .agent_id
                .as_deref()
                .is_some_and(|aid| cascade_child_ids.iter().any(|id| id == aid))
            {
                forget_system_session_client_key(&session.session_id.0);
                if session.client_key.is_some() {
                    sessions
                        .clear_client_key(&SessionId(session.session_id.0.clone()))
                        .await?;
                }
                if session.name.is_some() {
                    sessions
                        .clear_name(&SessionId(session.session_id.0.clone()))
                        .await?;
                }
            }
        }
        cascade_retired_mints = SessionMints::new(store)
            .retire_active_for_agents(&cascade_child_ids, now(), "parent_system_identity_revoked")
            .await?;
    }
    record.delegated_login_epoch = None;
    if !record.revoked() || !active.is_empty() || retired_mints > 0 || cascade_retired_mints > 0 {
        record.state = STATE_REVOKED.into();
        record.record(
            "revoked",
            json!({
                "revokedCredentials": active.len(),
                "retiredMints": retired_mints,
                "cascadeRetiredChildMints": cascade_retired_mints,
            }),
        );
        write_record(store, &row.agent_id, &record).await?;
    }
    Ok(json!({
        "agentId": row.agent_id,
        "name": record.name,
        "state": record.state,
        "revokedCredentials": active.len(),
        "retiredMints": retired_mints,
        "cascadeRetiredChildMints": cascade_retired_mints,
    }))
}

async fn restore(store: &Store, key: &str, raw_name: &str) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let (row, mut record) = find_owned_or_path(store, key, raw_name).await?;
    if record.revoked() {
        record.state = STATE_ACTIVE.into();
        record.record("restored", json!({}));
        write_record(store, &row.agent_id, &record).await?;
    }
    Ok(json!({"agentId": row.agent_id, "name": record.name, "state": record.state}))
}

async fn refresh_fingerprint(
    store: &Store,
    key: &str,
    params: RefreshParams,
    required_parent: Option<&str>,
) -> Result<Value, NexusError> {
    let _guard = registry_lock().lock().await;
    let (row, mut record) = find_owned_or_path(store, key, &params.name).await?;
    if let Some(parent) = required_parent {
        if record.parent_name.as_deref() != Some(parent) {
            return Err(NexusError::Forbidden(format!(
                "system identity {:?} is not a child of {:?}",
                record.name, parent
            )));
        }
    }
    if record.revoked() {
        return Err(NexusError::Forbidden(format!(
            "system identity {:?} is revoked; restore it first",
            record.name
        )));
    }
    if params.fingerprint.is_none() && params.pending_fingerprint.is_none() {
        return Err(NexusError::Invalid(
            "local.system.refresh requires fingerprint or pendingFingerprint".into(),
        ));
    }
    if params.clear_delegation && params.fingerprint.is_none() {
        return Err(NexusError::Invalid(
            "local.system.refresh with clearDelegation requires fingerprint".into(),
        ));
    }
    if let Some(fp) = params.fingerprint {
        validate_fingerprint(&fp).map_err(|e| NexusError::Invalid(e.message))?;
        let prev = std::mem::replace(&mut record.fingerprint, fp.clone());
        record.pending_fingerprint = None;
        record.content_changed = false;
        if params.clear_delegation {
            record.delegation_scope = None;
            record.delegation_drop_reason = Some("edited_by_parent".into());
            record.record(
                "fingerprint_edited_delegation_cleared",
                json!({"from": prev, "to": fp, "reason": "edited_by_parent"}),
            );
        } else {
            record.delegation_drop_reason = None;
            record.registration_mode = REG_MODE_MANUAL.into();
            if record.delegation_scope.is_none() {
                record.delegation_scope = Some(DELEGATION_SCOPE_FULL_OPERATOR.into());
            }
            record.record("fingerprint_refreshed", json!({"from": prev, "to": fp}));
        }
    }
    if let Some(pending) = params.pending_fingerprint {
        validate_fingerprint(&pending).map_err(|e| NexusError::Invalid(e.message))?;
        let ttl_ms = params
            .ttl_ms
            .unwrap_or(DEFAULT_PENDING_FINGERPRINT_TTL_MS)
            .clamp(10_000, MAX_PENDING_FINGERPRINT_TTL_MS);
        let expires_at_ms = now().saturating_add(ttl_ms);
        record.pending_fingerprint = Some(PendingFingerprint {
            path: pending.path.clone(),
            sha256: pending.sha256.clone(),
            expires_at_ms,
        });
        record.record(
            "pending_fingerprint_staged",
            json!({"fingerprint": pending, "expiresAtMs": expires_at_ms}),
        );
    }
    write_record(store, &row.agent_id, &record).await?;
    summary(store, &row, &record).await
}

/// Check that `path` is a regular file owned by `daemon_uid` (or root) and not world-writable.
fn verify_file_ownership_and_mode(path: &Path, daemon_uid: Option<u32>) -> Result<(), ContractError> {
    let meta = std::fs::metadata(path).map_err(|_| ContractError {
        code: codes::FORBIDDEN,
        message: format!("program entrypoint {} is unreadable", path.display()),
    })?;
    if !meta.is_file() {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!("program entrypoint {} is not a regular file", path.display()),
        });
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let mode = meta.mode();
        if mode & 0o002 != 0 {
            return Err(ContractError {
                code: codes::FORBIDDEN,
                message: format!(
                    "refusing world-writable program entrypoint {}",
                    path.display()
                ),
            });
        }
        if let Some(uid) = daemon_uid {
            let owner_uid = meta.uid();
            if owner_uid != uid && owner_uid != 0 {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!(
                        "program entrypoint {} is not owned by daemon user or root",
                        path.display()
                    ),
                });
            }
        }
    }
    Ok(())
}

/// Verify a Python `-m <module>` invocation against `expected_canon` (e.g.
/// `python -m lens.electron_bridge` matching `/path/to/lens/electron_bridge.py` or
/// `/path/to/lens/electron_bridge/__main__.py`), rejecting `PYTHONPATH` shadowing.
fn matches_python_module_entrypoint(
    pid: u32,
    snap: &crate::operator_provenance::ProcessSnapshot,
    expected_canon: &Path,
    probe: &dyn ProcessProvenanceProbe,
    unit_matched: bool,
) -> bool {
    let Some(module) = extract_python_module_from_process(snap) else {
        return false;
    };
    let segments: Vec<&str> = module.split('.').collect();
    if segments.is_empty()
        || segments.iter().any(|seg| {
            seg.is_empty()
                || *seg == "."
                || *seg == ".."
                || seg.contains('/')
                || seg.contains('\\')
                || seg.chars().any(char::is_control)
        })
    {
        return false;
    }
    let rel_dir = segments.join("/");
    let rel_py = PathBuf::from(format!("{rel_dir}.py"));
    let rel_main = PathBuf::from(format!("{rel_dir}/__main__.py"));

    // Determine expected module search root by stripping the matched relative suffix.
    let expected_root = if expected_canon.ends_with(&rel_py) {
        let mut root = expected_canon.to_path_buf();
        for _ in 0..segments.len() {
            if !root.pop() {
                return false;
            }
        }
        root
    } else if expected_canon.ends_with(&rel_main) {
        let mut root = expected_canon.to_path_buf();
        for _ in 0..=segments.len() {
            if !root.pop() {
                return false;
            }
        }
        root
    } else {
        return false;
    };

    // Anti-hijack: if the process is NOT running in Python `-I` isolated mode and `/proc/<pid>/environ`
    // is readable on Linux, ensure no earlier `PYTHONPATH` entry shadows this module with a different file!
    let is_isolated = snap.cmdline.iter().skip(1).take_while(|a| *a != "-m").any(|a| {
        a == "-I" || (a.starts_with('-') && !a.starts_with("--") && a[1..].contains('I'))
    });
    let mut pythonpath_dirs: Vec<PathBuf> = Vec::new();
    #[cfg(target_os = "linux")]
    if !is_isolated {
        if let Ok(raw_env) = std::fs::read(format!("/proc/{pid}/environ")) {
            for entry in raw_env.split(|b| *b == 0) {
                if let Ok(s) = std::str::from_utf8(entry) {
                    if let Some(val) = s.strip_prefix("PYTHONPATH=") {
                        for dir in val.split(':').filter(|d| !d.is_empty()) {
                            pythonpath_dirs.push(PathBuf::from(dir));
                        }
                    }
                }
            }
        }
    }
    for dir in &pythonpath_dirs {
        let dir_canon = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone());
        if dir_canon == expected_root {
            return true;
        }
        if dir_canon.join(&rel_py).is_file() || dir_canon.join(&rel_main).is_file() {
            // An earlier PYTHONPATH entry shadows the registered module file!
            return false;
        }
    }

    // Check process cwd if it resolves directly to expected_root (and isn't isolated), or reject
    // if cwd shadows the registered module with a different file!
    if !is_isolated {
        if let Some(cwd) = probe.process_cwd(pid) {
            let cwd_canon = std::fs::canonicalize(&cwd).unwrap_or(cwd);
            if cwd_canon == expected_root {
                return true;
            }
            if cwd_canon.join(&rel_py).is_file() || cwd_canon.join(&rel_main).is_file() {
                return false;
            }
        }
    }

    // Check whether expected_root lies inside the peer interpreter's venv/site-packages or is
    // referenced by an editable `.pth` file under that interpreter's site-packages.
    if let Some(exe) = probe.process_exe(pid) {
        if let Some(bin_dir) = exe.parent() {
            if let Some(prefix) = bin_dir.parent() {
                if expected_canon.starts_with(prefix) {
                    return true;
                }
                let lib_dir = prefix.join("lib");
                if let Ok(entries) = std::fs::read_dir(&lib_dir) {
                    for ent in entries.flatten() {
                        let sp = ent.path().join("site-packages");
                        if let Ok(sp_canon) = std::fs::canonicalize(&sp) {
                            if sp_canon == expected_root {
                                return true;
                            }
                        }
                        if let Ok(sp_entries) = std::fs::read_dir(&sp) {
                            for sp_ent in sp_entries.flatten() {
                                let p = sp_ent.path();
                                if p.extension().and_then(|e| e.to_str()) == Some("pth") {
                                    if let Ok(text) = std::fs::read_to_string(&p) {
                                        for line in text.lines() {
                                            let trimmed = line.trim();
                                            if trimmed.is_empty()
                                                || trimmed.starts_with('#')
                                                || trimmed.starts_with("import ")
                                            {
                                                continue;
                                            }
                                            if std::fs::canonicalize(trimmed).ok().as_ref()
                                                == Some(&expected_root)
                                            {
                                                return true;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // If `expected_canon` matches the exact module path, is not shadowed by PYTHONPATH or cwd,
    // AND was explicitly registered under a systemd unit that matched `peer.systemd_unit`, allow
    // editable installs whose venv symlink resolves to the system interpreter (`/usr/bin/python3`).
    unit_matched
}

/// Strictly match the program actually being executed by `peer`: its own `exe`, its interpreter's
/// script argument (`peer.script_path`), a verified Python `-m <module>` entrypoint, OR — ONLY
/// when `record` is bound to `systemd_unit` and `peer` runs inside that exact unit — an ancestor
/// inside that same unit whose `exe` or interpreter script argument equals the registered
/// entrypoint (never matching arbitrary positional args).
fn resolve_peer_entrypoint_for_record(
    record: &SystemRecord,
    peer: &PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
) -> Option<PathBuf> {
    let mut targets: Vec<&str> = vec![record.fingerprint.path.as_str()];
    if let Some(pending) = record.pending_fingerprint.as_ref() {
        if now() <= pending.expires_at_ms && pending.path != record.fingerprint.path {
            targets.push(pending.path.as_str());
        }
    }
    for expected in targets {
        let Ok(expected_canon) = std::fs::canonicalize(expected) else {
            continue;
        };
        if let Some(exe) = peer.exe.as_deref() {
            if std::fs::canonicalize(exe).ok().as_ref() == Some(&expected_canon) {
                return Some(expected_canon);
            }
        }
        if let Some(sp) = peer.script_path.as_deref() {
            if std::fs::canonicalize(sp).ok().as_ref() == Some(&expected_canon) {
                return Some(expected_canon);
            }
        }
        let unit_matched = record
            .systemd_unit
            .as_deref()
            .is_some_and(|u| peer.systemd_unit.as_deref() == Some(u));
        if let Some(pid) = peer.pid {
            if let Ok(snap) = probe.inspect_process(pid) {
                if matches_python_module_entrypoint(pid, &snap, &expected_canon, probe, unit_matched)
                {
                    return Some(expected_canon);
                }
            }
        }
        if let Some(expected_unit) = record.systemd_unit.as_deref() {
            if peer.systemd_unit.as_deref() == Some(expected_unit) {
                for &anc_pid in &peer.ancestry_pids {
                    let Ok(snap) = probe.inspect_process(anc_pid) else {
                        continue;
                    };
                    let anc_unit = snap
                        .cgroup_text
                        .as_deref()
                        .and_then(classify_systemd_unit_from_cgroup);
                    if anc_unit.as_deref() != Some(expected_unit) {
                        continue;
                    }
                    let anc_exe = probe.process_exe(anc_pid);
                    if let Some(ref exe_path) = anc_exe {
                        if std::fs::canonicalize(exe_path).ok().as_ref() == Some(&expected_canon) {
                            return Some(expected_canon);
                        }
                    }
                    let anc_cwd = probe.process_cwd(anc_pid);
                    if let Some(anc_script) = extract_script_path_from_process(
                        &snap,
                        anc_cwd.as_deref(),
                        anc_exe.as_deref(),
                    ) {
                        if std::fs::canonicalize(&anc_script).ok().as_ref() == Some(&expected_canon)
                        {
                            return Some(expected_canon);
                        }
                    }
                    if matches_python_module_entrypoint(anc_pid, &snap, &expected_canon, probe, true)
                    {
                        return Some(expected_canon);
                    }
                }
            }
        }
    }
    None
}

/// OS-verified first-contact program mint & reuse (`local.system.mint`).
pub(crate) async fn handle_mint(
    state: &AppState,
    params: Value,
    peer: &PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
    daemon_boot_id: &str,
) -> Result<Value, ContractError> {
    let req: MintProgramParams = if params.is_null() {
        MintProgramParams::default()
    } else {
        parse(params)?
    };
    if peer.pid.is_none() {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "local.system.mint requires OS peer credentials".into(),
        });
    }
    let daemon_uid = probe.current_euid();
    if let (Some(p_uid), Some(d_uid)) = (peer.uid, daemon_uid) {
        if p_uid != d_uid {
            return Err(ContractError {
                code: codes::FORBIDDEN,
                message: "peer UID does not match daemon UID".into(),
            });
        }
    }

    let project = req
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&state.project)
        .to_string();
    let requested_name = req
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let requested_child = req
        .child
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let _guard = registry_lock().lock().await;
    let store = &state.store;

    // 1. Resolve parent (or standalone) program record.
    let matched_parent: Option<(AgentRow, SystemRecord)> = if let Some(ref name) = requested_name {
        let key = storage_name(name)?;
        match find_owned(store, &key).await {
            Ok(found) => Some(found),
            Err(_) => {
                if requested_child.is_some() {
                    return Err(ContractError {
                        code: codes::FORBIDDEN,
                        message: format!("parent program {name:?} is not registered"),
                    });
                }
                None
            }
        }
    } else if let Some(unit) = peer.systemd_unit.as_deref() {
        find_owned_by_unit_and_path(store, unit, peer.script_path.as_deref())
            .await
            .map_err(|e| e.to_contract_error())?
    } else if let Some(path) = peer.script_path.as_deref().or(peer.exe.as_deref()) {
        find_owned_by_script_path(store, path)
            .await
            .map_err(|e| e.to_contract_error())?
    } else {
        None
    };

    // 2. If a manually registered record matched, verify peer unit + entrypoint + file safety + SHA-256.
    let (target_row, mut target_record) = if let Some((parent_row, mut parent_rec)) = matched_parent
    {
        if parent_rec.revoked() {
            return Err(ContractError {
                code: codes::FORBIDDEN,
                message: format!("revoked: system identity {:?} is revoked", parent_rec.name),
            });
        }
        if parent_rec.registration_mode == REG_MODE_MANUAL {
            if let Some(expected_unit) = parent_rec.systemd_unit.as_deref() {
                if peer.systemd_unit.as_deref() != Some(expected_unit) {
                    return Err(ContractError {
                        code: codes::FORBIDDEN,
                        message: format!(
                            "peer systemd unit does not match registered unit {expected_unit:?}"
                        ),
                    });
                }
            }
            let Some(matched_file) = resolve_peer_entrypoint_for_record(&parent_rec, peer, probe)
            else {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!(
                        "peer process does not match registered entrypoint for {:?}",
                        parent_rec.name
                    ),
                });
            };
            verify_file_ownership_and_mode(&matched_file, daemon_uid)?;
            let observed_sha = compute_file_sha256(&matched_file).ok_or_else(|| ContractError {
                code: codes::FORBIDDEN,
                message: format!("failed to hash program entrypoint {}", matched_file.display()),
            })?;
            let matched_path_str = matched_file.to_string_lossy().into_owned();
            let ts = now();
            let pending_matches = parent_rec.pending_fingerprint.as_ref().is_some_and(|p| {
                ts <= p.expires_at_ms && p.path == matched_path_str && p.sha256 == observed_sha
            });
            if pending_matches {
                let prev = parent_rec.fingerprint.clone();
                parent_rec.fingerprint = Fingerprint {
                    path: matched_path_str.clone(),
                    sha256: observed_sha.clone(),
                };
                parent_rec.pending_fingerprint = None;
                parent_rec.content_changed = false;
                parent_rec.delegation_drop_reason = None;
                parent_rec.record(
                    "fingerprint_refreshed_by_install",
                    json!({"from": prev, "to": parent_rec.fingerprint}),
                );
                write_record(store, &parent_row.agent_id, &parent_rec)
                    .await
                    .map_err(|e| e.to_contract_error())?;
            } else if parent_rec.fingerprint.sha256 != SYNTHETIC_NO_FILE_SHA256
                && parent_rec.fingerprint.sha256 != observed_sha
            {
                let first_detection = !parent_rec.content_changed;
                parent_rec.content_changed = true;
                parent_rec.delegation_drop_reason = Some("content_changed".into());
                if first_detection {
                    parent_rec.record(
                        "content_changed_detected",
                        json!({
                            "registeredSha256": parent_rec.fingerprint.sha256,
                            "observedSha256": observed_sha,
                            "path": matched_path_str,
                        }),
                    );
                    write_record(store, &parent_row.agent_id, &parent_rec)
                        .await
                        .map_err(|e| e.to_contract_error())?;
                    emit_program_integrity_alert(
                        state,
                        &parent_row.agent_id,
                        &parent_rec.name,
                        &matched_path_str,
                        &parent_rec.fingerprint.sha256,
                        &observed_sha,
                    )
                    .await;
                }
            } else if parent_rec.pending_fingerprint.as_ref().is_some_and(|p| ts > p.expires_at_ms)
            {
                parent_rec.pending_fingerprint = None;
                write_record(store, &parent_row.agent_id, &parent_rec)
                    .await
                    .map_err(|e| e.to_contract_error())?;
            }
        }

        // If a hosted child identity was requested, verify explicit child registration bound to this parent & unit.
        if let Some(child_name) = requested_child {
            if parent_rec.parent_name.is_some() {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: "a child system identity cannot select hosted sub-children".into(),
                });
            }
            if parent_rec.registration_mode != REG_MODE_MANUAL {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: "child identity selection requires a manually registered parent".into(),
                });
            }
            let child_key = storage_name(&child_name)?;
            let (child_row, mut child_rec) = find_owned(store, &child_key).await.map_err(|_| {
                ContractError {
                    code: codes::FORBIDDEN,
                    message: format!("child system identity {child_name:?} is not registered"),
                }
            })?;
            if child_rec.revoked() {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!("revoked: child system identity {child_name:?} is revoked"),
                });
            }
            if child_rec.parent_name.as_deref() != Some(parent_rec.name.as_str())
                || child_rec.systemd_unit != parent_rec.systemd_unit
            {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!(
                        "child system identity {child_name:?} is not bound to parent {:?}",
                        parent_rec.name
                    ),
                });
            }
            // Propagate parent content_changed state so tampered host cannot mint delegated child.
            if parent_rec.content_changed {
                child_rec.content_changed = true;
            }
            (child_row, child_rec)
        } else {
            (parent_row, parent_rec)
        }
    } else {
        // Open-broker auto-registration for unregistered scripts/programs (never refused, zero delegation).
        let (derived_name, script_path) = derive_script_identity(peer).ok_or_else(|| {
            ContractError {
                code: codes::UNAUTHORIZED,
                message: "cannot derive script identity from peer process".into(),
            }
        })?;
        let display_name = requested_name.unwrap_or(derived_name);
        let resolved = resolve_detected_script_identity_locked(
            store,
            &project,
            &display_name,
            &script_path,
            peer.script_sha256.as_deref(),
            peer.systemd_unit.as_deref(),
            false,
        )
        .await
        .map_err(|e| e.to_contract_error())?;
        let agent_id = match resolved {
            DetectedScriptResolution::Revoked { name, .. } => {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!("revoked: system identity {name:?} is revoked"),
                });
            }
            DetectedScriptResolution::Registered { agent_id, .. }
            | DetectedScriptResolution::AutoRegistered { agent_id, .. } => agent_id,
            DetectedScriptResolution::Unregistered { .. } => {
                return Err(ContractError {
                    code: codes::INTERNAL_ERROR,
                    message: "unexpected dry-run result during local.system.mint".into(),
                });
            }
        };
        let row = Agents::new(store)
            .find_by_id(&agent_id)
            .await
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| ContractError {
                code: codes::INTERNAL_ERROR,
                message: "auto-registered system identity disappeared".into(),
            })?;
        let record = owned_record(&row)
            .map_err(|e| e.to_contract_error())?
            .ok_or_else(|| ContractError {
                code: codes::INTERNAL_ERROR,
                message: "auto-registered system identity record missing".into(),
            })?;
        (row, record)
    };

    // 3. Enforce parent authority chain & compute effective delegation against the live operator login session.
    let parent_status = parent_authority_status(store, &target_record)
        .await
        .map_err(|e| e.to_contract_error())?;
    if let ParentAuthorityStatus::Revoked(parent_name) = parent_status {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!("revoked: parent system identity {parent_name:?} is revoked"),
        });
    }
    let operator_session_unlocked = false;
    let operator_login_epoch: Option<String> = None;
    let enforce_login_proof = false;
    let effective_delegation = if target_record.registration_mode == REG_MODE_MANUAL
        && !target_record.content_changed
        && parent_status == ParentAuthorityStatus::Active
    {
        target_record.delegation_scope.clone()
    } else {
        None
    };
    let delegation_chain =
        delegation_chain_for_record(&target_record, effective_delegation.is_some());
    let chain_suffix = if delegation_chain.is_empty() {
        "none".to_string()
    } else {
        delegation_chain.join("->")
    };

    // 4. Reuse active session + non-retired SessionMint for (agent_id, boot, login_epoch)
    // ONLY when we hold the plaintext client_key in memory (never return SQLite's hashed client_key).
    let sessions = Sessions::new(store);
    let mints = SessionMints::new(store);
    let mut reused: Option<(String, String, String, String)> = None;
    let passthrough_after_signer_stop = !enforce_login_proof && operator_login_epoch.is_none();
    if target_record.delegated_login_epoch == operator_login_epoch || passthrough_after_signer_stop {
        if let Ok(Some(active_mint)) = mints.find_latest_active_for_agent(&target_row.agent_id).await
        {
            let expected_point = format!(
                "{daemon_boot_id}:{}:{chain_suffix}",
                operator_login_epoch.as_deref().unwrap_or("locked")
            );
            let point_matches = active_mint.continuity_point.as_deref()
                == Some(expected_point.as_str())
                || (passthrough_after_signer_stop
                    && active_mint.continuity_point.as_deref().is_some_and(|pt| {
                        pt.starts_with(&format!("{daemon_boot_id}:"))
                            && pt.ends_with(&format!(":{chain_suffix}"))
                    }));
            if point_matches {
                if let Some(plaintext_ck) =
                    plaintext_client_key_for_system_session(&active_mint.session_id)
                {
                    if let Ok(Some(sess)) = sessions
                        .find_by_session_id(&SessionId(active_mint.session_id.clone()))
                        .await
                    {
                        if sess.client_key.is_some() {
                            reused = Some((
                                sess.session_id.0,
                                active_mint.mint_id,
                                active_mint.mint_hash,
                                plaintext_ck,
                            ));
                        }
                    }
                }
            }
        }
    }

    let (session_id, mint_id, mint_hash, client_key) = if let Some(found) = reused {
        found
    } else {
        // Retire stale mints and clear prior sessions' client_key + unique display name before
        // creating the successor session (prevents UNIQUE constraint failed: sessions.name on
        // login rotation, daemon restart, or re-mint).
        let _ = mints
            .retire_active_for_agent(&target_row.agent_id, now(), "program_mint_rotated")
            .await;
        if let Ok(existing_sessions) = sessions.list_all().await {
            for old in existing_sessions {
                let owns_agent = old.agent_id.as_deref() == Some(target_row.agent_id.as_str());
                let collides_name = old.name.as_deref() == Some(target_record.name.as_str())
                    && (owns_agent || old.tier == Tier::System.token());
                if owns_agent || collides_name {
                    forget_system_session_client_key(&old.session_id.0);
                    if old.client_key.is_some() {
                        let _ = sessions
                            .clear_client_key(&SessionId(old.session_id.0.clone()))
                            .await;
                    }
                    if old.name.is_some() {
                        let _ = sessions
                            .clear_name(&SessionId(old.session_id.0.clone()))
                            .await;
                    }
                }
            }
        }
        let new_session_id = format!("sys_s_{}", Uuid::new_v4().simple());
        let new_client_key = format!("nx_ck_{}", Uuid::new_v4().simple());
        let continuity_point = format!(
            "{daemon_boot_id}:{}:{chain_suffix}",
            operator_login_epoch.as_deref().unwrap_or("locked")
        );
        sessions
            .create(NewSession {
                session_id: SessionId(new_session_id.clone()),
                name: Some(target_record.name.clone()),
                agent: Some("system".into()),
                kind: "local.system".into(),
                role: Some(AGENT_SYSTEM_ROLE.into()),
                tier: Tier::System.token().into(),
                harness_session_id: None,
                client_key: Some(new_client_key.clone()),
                cwd: None,
                project: project.clone(),
                transport: None,
            })
            .await
            .map_err(|e| e.to_contract_error())?;
        sessions
            .set_agent_id(&SessionId(new_session_id.clone()), &target_row.agent_id)
            .await
            .map_err(|e| e.to_contract_error())?;
        cache_system_session_client_key(&new_session_id, &new_client_key);
        let mint_row = state
            .session_mints
            .mint_session(
                store,
                MintSessionInput {
                    session_id: new_session_id.clone(),
                    agent_id: target_row.agent_id.clone(),
                    harness: "system".into(),
                    reason: MintReason::Launch,
                    continuity_kind: MintContinuityKind::None,
                    continuity_point: Some(continuity_point),
                    prev_mint_hash: None,
                    forked_from_agent_id: None,
                    forked_from_session_id: None,
                    forked_at_point: None,
                    client_key: Some(new_client_key.clone()),
                    minted_at_ms: Some(now()),
                },
                true,
            )
            .await
            .map_err(|e| e.to_contract_error())?;
        target_record.delegated_login_epoch = operator_login_epoch.clone();
        target_record.last_seen_at = Some(now());
        target_record.record(
            "session_minted",
            json!({
                "sessionId": new_session_id,
                "mintId": mint_row.mint_id,
                "delegationScope": effective_delegation,
                "operatorLoginEpoch": operator_login_epoch,
            }),
        );
        write_record(store, &target_row.agent_id, &target_record)
            .await
            .map_err(|e| e.to_contract_error())?;
        (
            new_session_id,
            mint_row.mint_id,
            mint_row.mint_hash,
            new_client_key,
        )
    };

    let delegated_from = effective_delegation
        .as_ref()
        .map(|_| LOCAL_OPERATOR_SESSION_ID);
    let drop_reason: Option<&str> = if target_record.content_changed {
        Some(
            target_record
                .delegation_drop_reason
                .as_deref()
                .unwrap_or("content_changed"),
        )
    } else if matches!(parent_status, ParentAuthorityStatus::Degraded) {
        Some("parent_content_changed")
    } else if target_record.delegation_drop_reason.is_some() {
        target_record.delegation_drop_reason.as_deref()
    } else if target_record.registration_mode != REG_MODE_MANUAL {
        Some("unregistered")
    } else if target_record.delegation_scope.is_none() {
        Some("no_delegation_scope")
    } else if !operator_session_unlocked {
        Some("operator_session_locked")
    } else {
        None
    };

    Ok(json!({
        "agentId": target_row.agent_id,
        "name": target_record.name,
        "kind": "system",
        "tier": "system",
        "sessionId": session_id,
        "mintId": mint_id,
        "mintHash": mint_hash,
        "clientKey": client_key,
        "delegationScope": effective_delegation,
        "delegatedFrom": delegated_from,
        "delegationChain": delegation_chain,
        "parentName": target_record.parent_name,
        "registeredBy": target_record.registered_by,
        "delegationDropReason": drop_reason,
        "status": if effective_delegation.is_some() { "registered" } else { "plain" },
        "daemonBootId": daemon_boot_id,
        "operatorSessionUnlocked": operator_session_unlocked,
        "operatorLoginEpoch": operator_login_epoch,
        "enforceOperatorLoginProof": enforce_login_proof,
        "contentChanged": target_record.content_changed,
        "registrationMode": target_record.registration_mode,
    }))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SystemGatewayTokenClaims {
    v: u32,
    aid: String,
    name: String,
    sid: String,
    mid: String,
    boot: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    epoch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin: Option<String>,
    exp: i64,
}

type HmacSha256 = Hmac<Sha256>;

fn sign_gateway_token_payload(secret: &str, payload_b64: &str) -> Result<String, ContractError> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).map_err(|_| ContractError {
        code: codes::INTERNAL_ERROR,
        message: "invalid HMAC key".into(),
    })?;
    mac.update(SYSTEM_GATEWAY_TOKEN_DOMAIN);
    mac.update(payload_b64.as_bytes());
    Ok(URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))
}

fn verify_gateway_token_mac(secret: &str, payload_b64: &str, sig_b64: &str) -> bool {
    let Ok(sig_bytes) = URL_SAFE_NO_PAD.decode(sig_b64) else {
        return false;
    };
    let Ok(mut mac) = HmacSha256::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(SYSTEM_GATEWAY_TOKEN_DOMAIN);
    mac.update(payload_b64.as_bytes());
    mac.verify_slice(&sig_bytes).is_ok()
}

fn normalize_local_origin(raw: Option<String>) -> Result<Option<String>, ContractError> {
    let Some(val) = raw.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let cleaned = val.trim_end_matches('/');
    if !(cleaned.starts_with("http://") || cleaned.starts_with("https://"))
        || cleaned.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(invalid("origin must be a valid http(s) origin"));
    }
    Ok(Some(cleaned.to_string()))
}

/// Mint a short-lived Gateway program bootstrap bearer (`local.system.gatewayToken`).
pub(crate) async fn handle_gateway_token(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    params: Value,
    daemon_boot_id: &str,
    operator_secret: &str,
) -> Result<Value, ContractError> {
    let req: GatewayTokenParams = if params.is_null() {
        GatewayTokenParams::default()
    } else {
        parse(params)?
    };
    let origin = normalize_local_origin(req.origin)?;
    let ttl_ms = req
        .ttl_ms
        .unwrap_or(DEFAULT_GATEWAY_TOKEN_TTL_MS)
        .clamp(30_000, MAX_GATEWAY_TOKEN_TTL_MS);

    let row = Agents::new(&state.store)
        .find_by_id(agent_id)
        .await
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| ContractError {
            code: codes::FORBIDDEN,
            message: "unknown system identity".into(),
        })?;
    let record = owned_record(&row)
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| ContractError {
            code: codes::FORBIDDEN,
            message: "caller is not a registered system identity".into(),
        })?;
    if record.revoked() {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!("revoked: system identity {:?} is revoked", record.name),
        });
    }
    let parent_status = parent_authority_status(&state.store, &record)
        .await
        .map_err(|e| e.to_contract_error())?;
    if let ParentAuthorityStatus::Revoked(parent_name) = parent_status {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!("revoked: parent system identity {parent_name:?} is revoked"),
        });
    }
    let mint = SessionMints::new(&state.store)
        .find_by_session_id(session_id)
        .await
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| ContractError {
            code: codes::UNAUTHORIZED,
            message: "session has no active system mint".into(),
        })?;
    if mint.retired_at_ms.is_some() || mint.agent_id != agent_id {
        return Err(ContractError {
            code: codes::UNAUTHORIZED,
            message: "system session mint is retired".into(),
        });
    }

    let active_epoch: Option<String> = None;
    let effective_delegation = if record.registration_mode == REG_MODE_MANUAL
        && !record.content_changed
        && parent_status == ParentAuthorityStatus::Active
    {
        record.delegation_scope.clone()
    } else {
        None
    };

    let expires_at = now().saturating_add(ttl_ms);
    let claims = SystemGatewayTokenClaims {
        v: 1,
        aid: agent_id.to_string(),
        name: record.name.clone(),
        sid: session_id.to_string(),
        mid: mint.mint_id.clone(),
        boot: daemon_boot_id.to_string(),
        epoch: active_epoch.clone(),
        origin: origin.clone(),
        exp: expires_at,
    };
    let payload_json = serde_json::to_vec(&claims).map_err(|e| ContractError {
        code: codes::INTERNAL_ERROR,
        message: format!("encode gateway token claims: {e}"),
    })?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_json);
    let mac_b64 = sign_gateway_token_payload(operator_secret, &payload_b64)?;
    let token = format!("{SYSTEM_GATEWAY_TOKEN_PREFIX}{payload_b64}.{mac_b64}");

    Ok(json!({
        "token": token,
        "tokenType": "system_gateway_bootstrap",
        "agentId": agent_id,
        "name": record.name,
        "kind": "system",
        "tier": "system",
        "sessionId": session_id,
        "delegationScope": effective_delegation,
        "daemonBootId": daemon_boot_id,
        "operatorSessionUnlocked": false,
        "operatorLoginEpoch": active_epoch,
        "enforceOperatorLoginProof": false,
        "contentChanged": record.content_changed,
        "origin": origin,
        "expiresAt": expires_at,
    }))
}

/// Verify a `nx_sys_...` Gateway program bootstrap token (`local.system.verifyGatewayToken`).
/// Always checks live revocation, live SessionMint retirement, live `content_changed`, and live
/// desktop login epoch so revocations & rotations take effect immediately.
pub(crate) async fn handle_verify_gateway_token(
    state: &AppState,
    params: Value,
    daemon_boot_id: &str,
    operator_secret: &str,
) -> Result<Value, ContractError> {
    let req: VerifyGatewayTokenParams = parse(params)?;
    let raw = req.token.trim();
    let Some(body) = raw.strip_prefix(SYSTEM_GATEWAY_TOKEN_PREFIX) else {
        return Ok(json!({"valid": false, "reason": "invalid_prefix"}));
    };
    let Some((payload_b64, sig_b64)) = body.split_once('.') else {
        return Ok(json!({"valid": false, "reason": "malformed_token"}));
    };
    if !verify_gateway_token_mac(operator_secret, payload_b64, sig_b64) {
        return Ok(json!({"valid": false, "reason": "invalid_signature"}));
    }
    let Ok(payload_bytes) = URL_SAFE_NO_PAD.decode(payload_b64) else {
        return Ok(json!({"valid": false, "reason": "invalid_encoding"}));
    };
    let Ok(claims) = serde_json::from_slice::<SystemGatewayTokenClaims>(&payload_bytes) else {
        return Ok(json!({"valid": false, "reason": "invalid_claims"}));
    };
    if claims.v != 1 || claims.boot != daemon_boot_id {
        return Ok(json!({"valid": false, "reason": "wrong_boot"}));
    }
    if now() >= claims.exp {
        return Ok(json!({"valid": false, "reason": "expired"}));
    }
    if let (Some(bound), Some(presented)) = (
        claims.origin.as_deref(),
        normalize_local_origin(req.origin)?.as_deref(),
    ) {
        if bound != presented {
            return Ok(json!({"valid": false, "reason": "origin_mismatch"}));
        }
    }

    let Some(row) = Agents::new(&state.store)
        .find_by_id(&claims.aid)
        .await
        .map_err(|e| e.to_contract_error())?
    else {
        return Ok(json!({"valid": false, "reason": "unknown_identity"}));
    };
    let Some(record) = owned_record(&row).map_err(|e| e.to_contract_error())? else {
        return Ok(json!({"valid": false, "reason": "unknown_identity"}));
    };
    if record.revoked() {
        return Ok(json!({"valid": false, "reason": "revoked"}));
    }
    let parent_status = parent_authority_status(&state.store, &record)
        .await
        .map_err(|e| e.to_contract_error())?;
    if matches!(parent_status, ParentAuthorityStatus::Revoked(_)) {
        return Ok(json!({"valid": false, "reason": "parent_revoked"}));
    }
    let Some(mint) = SessionMints::new(&state.store)
        .find_by_session_id(&claims.sid)
        .await
        .map_err(|e| e.to_contract_error())?
    else {
        return Ok(json!({"valid": false, "reason": "missing_mint"}));
    };
    if mint.retired_at_ms.is_some() || mint.mint_id != claims.mid || mint.agent_id != claims.aid {
        return Ok(json!({"valid": false, "reason": "mint_retired"}));
    }

    let active_login: Option<()> = None;
    let active_epoch: Option<String> = None;
    let enforce_login_proof = false;
    let effective_delegation = if record.registration_mode == REG_MODE_MANUAL
        && !record.content_changed
        && parent_status == ParentAuthorityStatus::Active
    {
        record.delegation_scope.clone()
    } else {
        None
    };
    let child_names = registered_child_names_for_parent(&state.store, &record.name)
        .await
        .unwrap_or_default();

    Ok(json!({
        "valid": true,
        "agentId": claims.aid,
        "name": record.name,
        "kind": "system",
        "tier": "system",
        "sessionId": claims.sid,
        "mintId": claims.mid,
        "delegationScope": effective_delegation,
        "delegationChain": delegation_chain_for_record(&record, effective_delegation.is_some()),
        "parentName": record.parent_name,
        "registeredBy": record.registered_by,
        "daemonBootId": daemon_boot_id,
        "operatorSessionUnlocked": false,
        "operatorLoginEpoch": active_epoch,
        "enforceOperatorLoginProof": false,
        "contentChanged": record.content_changed,
        "registrationMode": record.registration_mode,
        "origin": claims.origin,
        "expiresAt": claims.exp,
        "childNames": child_names,
    }))
}

async fn active_manual_program_record(
    state: &AppState,
    agent_id: &str,
    session_id: Option<&str>,
) -> Option<SystemRecord> {
    let row = Agents::new(&state.store).find_by_id(agent_id).await.ok().flatten()?;
    let record = owned_record(&row).ok().flatten()?;
    if record.revoked() || record.registration_mode != REG_MODE_MANUAL || record.content_changed {
        return None;
    }
    if !matches!(
        parent_authority_status(&state.store, &record).await.ok(),
        Some(ParentAuthorityStatus::Active)
    ) {
        return None;
    }
    if let Some(sid) = session_id {
        match SessionMints::new(&state.store)
            .find_by_session_id(sid)
            .await
        {
            Ok(Some(mint)) => {
                if mint.retired_at_ms.is_some() || mint.agent_id != agent_id {
                    return None;
                }
            }
            Ok(None) => {}
            Err(_) => return None,
        }
    }
    Some(record)
}

/// Live server-side check whether an authenticated system caller belongs to an active manually
/// registered local program (never auto-registered scripts, revoked entries, or modified files).
pub(crate) async fn is_active_manual_local_program(
    state: &AppState,
    agent_id: &str,
    session_id: Option<&str>,
) -> bool {
    active_manual_program_record(state, agent_id, session_id)
        .await
        .is_some()
}

/// Live server-side delegation scope check for an authenticated system caller.
pub(crate) async fn active_delegation_scope_for_agent(
    state: &AppState,
    agent_id: &str,
    session_id: Option<&str>,
) -> Option<String> {
    active_manual_program_record(state, agent_id, session_id)
        .await
        .and_then(|record| record.delegation_scope)
}

/// Check whether `agent_id` has an active non-revoked system identity record and (when `session_id`
/// has a mint) that the mint is not retired.
pub(crate) async fn system_identity_session_is_active(
    store: &Store,
    agent_id: &str,
    session_id: &str,
) -> bool {
    let Ok(Some(row)) = Agents::new(store).find_by_id(agent_id).await else {
        return false;
    };
    let Ok(Some(record)) = owned_record(&row) else {
        return false;
    };
    if record.revoked() {
        return false;
    }
    if !matches!(
        parent_authority_status(store, &record).await,
        Ok(ParentAuthorityStatus::Active)
    ) {
        return false;
    }
    match SessionMints::new(store)
        .find_by_session_id(session_id)
        .await
    {
        Ok(Some(mint)) => {
            if mint.retired_at_ms.is_some() || mint.agent_id != agent_id {
                return false;
            }
        }
        Ok(None) => {}
        Err(_) => return false,
    }
    true
}

const EMPTY_BODY_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn canonical_json_sha256(value: &Value) -> String {
    fn write_canonical(val: &Value, out: &mut String) {
        match val {
            Value::Null => out.push_str("null"),
            Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Number(n) => out.push_str(&n.to_string()),
            Value::String(s) => {
                if let Ok(encoded) = serde_json::to_string(s) {
                    out.push_str(&encoded);
                }
            }
            Value::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_canonical(item, out);
                }
                out.push(']');
            }
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                out.push('{');
                for (i, key) in keys.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    if let Ok(encoded_key) = serde_json::to_string(key) {
                        out.push_str(&encoded_key);
                    }
                    out.push(':');
                    write_canonical(&map[*key], out);
                }
                out.push('}');
            }
        }
    }
    let mut encoded = String::new();
    write_canonical(value, &mut encoded);
    let digest = Sha256::digest(encoded.as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn is_valid_lens_loop_unit(unit: &str) -> bool {
    let Some(rest) = unit.strip_prefix("lens-nexus-loop-") else {
        return false;
    };
    let Some(hex) = rest.strip_suffix(".service") else {
        return false;
    };
    hex.len() == 32 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn validate_delegated_child_constraints(
    parent_name: &str,
    child_name: &str,
    systemd_unit: Option<&str>,
) -> Result<(), ContractError> {
    let prefix = format!("{parent_name}.loop.");
    let Some(suffix) = child_name.strip_prefix(&prefix) else {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!(
                "delegated parent {parent_name:?} may only register loop names starting with {prefix:?}"
            ),
        });
    };
    if suffix.trim().is_empty() || suffix.chars().any(|c| c.is_whitespace() || c == '/') {
        return Err(invalid("loop child name suffix must be non-empty without whitespace or '/'"));
    }
    if parent_name == "lens" {
        let Some(unit) = systemd_unit else {
            return Err(ContractError {
                code: codes::FORBIDDEN,
                message: "lens loop registration requires systemdUnit matching lens-nexus-loop-<32 hex>.service".into(),
            });
        };
        if !is_valid_lens_loop_unit(unit) {
            return Err(ContractError {
                code: codes::FORBIDDEN,
                message: format!(
                    "lens loop systemdUnit {unit:?} must match lens-nexus-loop-<32 hex>.service"
                ),
            });
        }
    }
    Ok(())
}

/// Handle `local.system.register`, `local.system.refresh`, or `local.system.revoke` called by a
/// verified active delegated top-level parent program (such as `lens`) acting on its own loop
/// child. Requires a login-key `operatorProof` for registration, refresh-with-delegation, and
/// revocation (never delegated authority alone). Dropping delegation on a parent-initiated file
/// edit (`refresh` with `clearDelegation: true`) lowers privilege only and needs no operator proof.
pub(crate) async fn handle_as_delegated_parent(
    state: &AppState,
    parent_agent_id: &str,
    parent_session_id: &str,
    method: &str,
    params: Value,
    project: &str,
    daemon_boot_id: &str,
) -> Result<Value, ContractError> {
    if parent_agent_id.trim().is_empty() || parent_session_id.trim().is_empty() {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!("{method} requires a verified registered parent program"),
        });
    }
    let parent_row = Agents::new(&state.store)
        .find_by_id(parent_agent_id)
        .await
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| ContractError {
            code: codes::FORBIDDEN,
            message: "unknown parent system identity".into(),
        })?;
    let parent_rec = owned_record(&parent_row)
        .map_err(|e| e.to_contract_error())?
        .ok_or_else(|| ContractError {
            code: codes::FORBIDDEN,
            message: "caller is not a registered system identity".into(),
        })?;
    if parent_rec.parent_name.is_some() {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: "a child system identity cannot register or manage sub-children".into(),
        });
    }
    let scope = active_delegation_scope_for_agent(
        state,
        parent_agent_id,
        Some(parent_session_id),
    )
    .await;
    if scope.as_deref() != Some(DELEGATION_SCOPE_FULL_OPERATOR) {
        return Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!(
                "{method} requires active full_operator delegation on parent {:?}",
                parent_rec.name
            ),
        });
    }

    match method {
        "local.system.register" => {
            let req: RegisterParams = parse(params)?;
            validate_fingerprint(&req.fingerprint)?;
            let display_name = req
                .name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| invalid("delegated child registration requires explicit name"))?
                .to_string();
            let key = storage_name(&display_name)?;
            if let Some(ref p) = req.parent_name {
                if p.trim() != parent_rec.name {
                    return Err(ContractError {
                        code: codes::FORBIDDEN,
                        message: "delegated parent may only register children under its own name"
                            .into(),
                    });
                }
            }
            validate_delegated_child_constraints(
                &parent_rec.name,
                &display_name,
                req.systemd_unit.as_deref(),
            )?;
            let _validated_scope = validate_delegation_scope(req.delegation_scope.clone())
                .map_err(|e| e.to_contract_error())?;
            let _ = (&req.operator_proof, parent_agent_id, parent_session_id, daemon_boot_id);
            register_manual(
                &state.store,
                display_name,
                key,
                req.fingerprint,
                req.systemd_unit,
                Some(parent_rec.name.clone()),
                req.delegation_scope,
                Some(parent_rec.name),
                project,
            )
            .await
            .map_err(|e| e.to_contract_error())
        }
        "local.system.refresh" => {
            let req: RefreshParams = parse(params)?;
            let key = storage_name(&req.name)?;
            let prefix = format!("{}.loop.", parent_rec.name);
            if !req.name.starts_with(&prefix) {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!(
                        "delegated parent {:?} may only refresh its own {prefix}* children",
                        parent_rec.name
                    ),
                });
            }
            let _ = (&req.operator_proof, parent_agent_id, parent_session_id, daemon_boot_id);
            refresh_fingerprint(&state.store, &key, req, Some(&parent_rec.name))
                .await
                .map_err(|e| e.to_contract_error())
        }
        "local.system.revoke" => {
            let req: NameParams = parse(params)?;
            let key = storage_name(&req.name)?;
            let (_, target_rec) = find_owned(&state.store, &key)
                .await
                .map_err(|e| e.to_contract_error())?;
            if target_rec.parent_name.as_deref() != Some(parent_rec.name.as_str()) {
                return Err(ContractError {
                    code: codes::FORBIDDEN,
                    message: format!(
                        "system identity {:?} is not a child of {:?}",
                        target_rec.name, parent_rec.name
                    ),
                });
            }
            let _ = (&req.operator_proof, parent_agent_id, parent_session_id, daemon_boot_id);
            revoke(&state.store, &key, &req.name)
                .await
                .map_err(|e| e.to_contract_error())
        }
        _ => Err(ContractError {
            code: codes::FORBIDDEN,
            message: format!("{method} requires local operator authority"),
        }),
    }
}

/// Return active manually-registered carrier descriptors for the desktop login signer service.
pub(crate) async fn list_active_carrier_descriptors(store: &Store) -> Result<Vec<Value>, NexusError> {
    let mut out = Vec::new();
    let ts = now();
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            if record.revoked()
                || record.registration_mode != REG_MODE_MANUAL
                || record.content_changed
                || record.parent_name.is_some()
            {
                continue;
            }
            let pending = record
                .pending_fingerprint
                .as_ref()
                .filter(|p| ts <= p.expires_at_ms);
            out.push(json!({
                "agentId": row.agent_id,
                "name": record.name,
                "systemdUnit": record.systemd_unit,
                "path": record.fingerprint.path,
                "sha256": record.fingerprint.sha256,
                "pendingPath": pending.map(|p| p.path.as_str()),
                "pendingSha256": pending.map(|p| p.sha256.as_str()),
            }));
        }
    }
    Ok(out)
}

/// Return names of all active registered child identities belonging to `parent_name`.
pub(crate) async fn registered_child_names_for_parent(
    store: &Store,
    parent_name: &str,
) -> Result<Vec<String>, NexusError> {
    let mut out = Vec::new();
    for row in Agents::new(store).list(None, true).await? {
        if let Some(record) = owned_record(&row)? {
            if !record.revoked() && record.parent_name.as_deref() == Some(parent_name) {
                out.push(record.name);
            }
        }
    }
    Ok(out)
}

/// Retire all active session mints and clear `client_key` / `delegated_login_epoch` for every
/// system identity (called when the desktop login operator key rotates or retires on logout).
pub(crate) async fn retire_all_system_mints(
    store: &Store,
    reason: &str,
) -> Result<u64, NexusError> {
    let _guard = registry_lock().lock().await;
    let mut agent_ids = Vec::new();
    for row in Agents::new(store).list(None, true).await? {
        if let Some(mut record) = owned_record(&row)? {
            agent_ids.push(row.agent_id.clone());
            if record.delegated_login_epoch.take().is_some() {
                record.record("delegation_epoch_retired", json!({"reason": reason}));
                write_record(store, &row.agent_id, &record).await?;
            }
        }
    }
    if agent_ids.is_empty() {
        return Ok(0);
    }
    let sessions = Sessions::new(store);
    for session in sessions.list_all().await? {
        if session
            .agent_id
            .as_deref()
            .is_some_and(|aid| agent_ids.iter().any(|id| id == aid))
        {
            forget_system_session_client_key(&session.session_id.0);
            if session.client_key.is_some() {
                let _ = sessions
                    .clear_client_key(&SessionId(session.session_id.0.clone()))
                    .await;
            }
            if session.name.is_some() {
                let _ = sessions
                    .clear_name(&SessionId(session.session_id.0.clone()))
                    .await;
            }
        }
    }
    SessionMints::new(store)
        .retire_active_for_agents(&agent_ids, now(), reason)
        .await
}

/// Live session status check for Gateway-minted scoped bearers (`local.system.sessionStatus`).
pub(crate) async fn handle_session_status(
    state: &AppState,
    params: Value,
) -> Result<Value, ContractError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct SessionStatusParams {
        agent_id: String,
        session_id: String,
    }
    let req: SessionStatusParams = parse(params)?;
    let Some(row) = Agents::new(&state.store)
        .find_by_id(&req.agent_id)
        .await
        .map_err(|e| e.to_contract_error())?
    else {
        return Ok(json!({ "active": false, "reason": "unknown_identity" }));
    };
    let Some(record) = owned_record(&row).map_err(|e| e.to_contract_error())? else {
        return Ok(json!({ "active": false, "reason": "unknown_identity" }));
    };
    if record.revoked() {
        return Ok(json!({ "active": false, "reason": "revoked" }));
    }
    let parent_status = parent_authority_status(&state.store, &record)
        .await
        .map_err(|e| e.to_contract_error())?;
    if matches!(parent_status, ParentAuthorityStatus::Revoked(_)) {
        return Ok(json!({ "active": false, "reason": "parent_revoked" }));
    }
    if let Some(mint) = SessionMints::new(&state.store)
        .find_by_session_id(&req.session_id)
        .await
        .map_err(|e| e.to_contract_error())?
    {
        if mint.retired_at_ms.is_some() || mint.agent_id != req.agent_id {
            return Ok(json!({ "active": false, "reason": "mint_retired" }));
        }
    } else {
        return Ok(json!({ "active": false, "reason": "missing_mint" }));
    }

    let effective_delegation = if record.registration_mode == REG_MODE_MANUAL
        && !record.content_changed
        && parent_status == ParentAuthorityStatus::Active
    {
        record.delegation_scope.clone()
    } else {
        None
    };
    let child_names = registered_child_names_for_parent(&state.store, &record.name)
        .await
        .unwrap_or_default();

    Ok(json!({
        "active": true,
        "agentId": req.agent_id,
        "name": record.name,
        "sessionId": req.session_id,
        "delegationScope": effective_delegation,
        "operatorSessionUnlocked": false,
        "operatorLoginEpoch": Value::Null,
        "enforceOperatorLoginProof": false,
        "contentChanged": record.content_changed,
        "registrationMode": record.registration_mode,
        "childNames": child_names,
    }))
}

/// Verify peer executable/script/Python-module matches a registered system identity using the
/// exact same strict single-source matcher as `local.system.mint` (no arbitrary positional args).
pub(crate) async fn verify_peer_for_registered_system_agent(
    store: &Store,
    agent_id: &str,
    peer: &PeerCredentialsSummary,
    probe: &dyn ProcessProvenanceProbe,
    persist_on_mismatch: bool,
) -> Result<Option<SystemFingerprintVerification>, NexusError> {
    let meta_row = match Metadata::new(store)
        .get("", MetadataEntity::Agent, agent_id)
        .await
    {
        Ok(row) => row,
        Err(NexusError::NotFound(_)) => return Ok(None),
        Err(err) => return Err(err),
    };
    if meta_row.agent_id.as_deref() != Some(agent_id) {
        return Ok(None);
    }
    if meta_row
        .metadata
        .get(AGENT_ROLE_METADATA_KEY)
        .and_then(Value::as_str)
        != Some(AGENT_SYSTEM_ROLE)
    {
        return Ok(None);
    }
    let Some(raw_record) = meta_row.metadata.get(AGENT_SYSTEM_IDENTITY_METADATA_KEY) else {
        return Ok(None);
    };
    if !raw_record.is_object() {
        return Ok(None);
    }
    let record: SystemRecord = serde_json::from_value(raw_record.clone())
        .map_err(|error| NexusError::Store(format!("corrupt system identity record: {error}")))?;
    if record.owner != LOCAL_OPERATOR_SESSION_ID || record.revoked() {
        return Ok(None);
    }
    let expected_revision = meta_row.revision;
    if let Some(expected_unit) = record.systemd_unit.as_deref() {
        if peer.systemd_unit.as_deref() != Some(expected_unit) {
            return Ok(Some(SystemFingerprintVerification::Mismatch {
                reason: "peer_systemd_unit_mismatch",
            }));
        }
    }
    let Some(matched_file) = resolve_peer_entrypoint_for_record(&record, peer, probe) else {
        return Ok(Some(SystemFingerprintVerification::Mismatch {
            reason: "peer_path_mismatch",
        }));
    };
    let Some(observed_sha) = compute_file_sha256(&matched_file) else {
        if persist_on_mismatch && !record.content_changed {
            let mut updated = record;
            updated.content_changed = true;
            updated.delegation_drop_reason = Some("content_changed".into());
            updated.record(
                "content_changed_detected",
                json!({
                    "registeredSha256": updated.fingerprint.sha256,
                    "observedSha256": Value::Null,
                    "path": matched_file.to_string_lossy(),
                    "reason": "peer_file_unreadable",
                }),
            );
            write_record_at_revision(store, agent_id, &updated, expected_revision).await?;
        }
        return Ok(Some(SystemFingerprintVerification::Mismatch {
            reason: "peer_file_unreadable",
        }));
    };
    if let Some(pending) = record.pending_fingerprint.as_ref() {
        if now() <= pending.expires_at_ms
            && std::fs::canonicalize(&pending.path).ok().as_ref() == Some(&matched_file)
            && observed_sha == pending.sha256
        {
            return Ok(Some(SystemFingerprintVerification::Matched));
        }
    }
    if record.content_changed {
        return Ok(Some(SystemFingerprintVerification::Mismatch {
            reason: "content_changed",
        }));
    }
    if record.fingerprint.sha256 == SYNTHETIC_NO_FILE_SHA256
        || observed_sha == record.fingerprint.sha256
    {
        Ok(Some(SystemFingerprintVerification::Matched))
    } else {
        if persist_on_mismatch {
            let mut updated = record;
            updated.content_changed = true;
            updated.delegation_drop_reason = Some("content_changed".into());
            updated.record(
                "content_changed_detected",
                json!({
                    "registeredSha256": updated.fingerprint.sha256,
                    "observedSha256": observed_sha,
                    "path": matched_file.to_string_lossy(),
                }),
            );
            write_record_at_revision(store, agent_id, &updated, expected_revision).await?;
        }
        Ok(Some(SystemFingerprintVerification::Mismatch {
            reason: "peer_sha256_mismatch",
        }))
    }
}

/// Look up an active manually registered system identity matching `(systemd_unit, entrypoint)` or
/// `script_path` so raw IPC callers can be resolved before operator-TTY refusal.
pub(crate) async fn has_registered_program_for_peer(
    store: &Store,
    peer: &PeerCredentialsSummary,
) -> bool {
    if let Some(unit) = peer.systemd_unit.as_deref() {
        if let Ok(Some((_, rec))) =
            find_owned_by_unit_and_path(store, unit, peer.script_path.as_deref()).await
        {
            if !rec.revoked() && rec.registration_mode == REG_MODE_MANUAL {
                return true;
            }
        }
    }
    if let Some(path) = peer.script_path.as_deref().or(peer.exe.as_deref()) {
        if let Ok(Some((_, rec))) = find_owned_by_script_path(store, path).await {
            if !rec.revoked() && rec.registration_mode == REG_MODE_MANUAL {
                return true;
            }
        }
    }
    false
}

async fn emit_program_integrity_alert(
    state: &AppState,
    agent_id: &str,
    program_name: &str,
    path: &str,
    registered_sha: &str,
    observed_sha: &str,
) {
    tracing::warn!(
        target: "nexus::auth",
        event = "program.integrity.changed",
        outcome = "fail",
        needs_attention = true,
        agent_id = %agent_id,
        program = %program_name,
        path = %path,
        registered_sha256 = %registered_sha,
        observed_sha256 = %observed_sha,
        "registered program content hash changed outside managed install; delegated authority dropped"
    );
    let _ = state
        .ws
        .emit(WsEvent::AgentUpdate {
            session_id: SessionId(format!("sys:{agent_id}")),
            kind: AgentUpdateKind::DeliveryStatus,
            data: json!({
                "kind": "program_integrity_changed",
                "agentId": agent_id,
                "program": program_name,
                "path": path,
                "dedupeKey": format!("program_integrity_changed:{program_name}"),
                "reason": format!(
                    "Executable hash changed for {program_name}; delegated operator authority dropped until refreshed"
                ),
                "ts": now(),
            }),
        })
        .await;
}
